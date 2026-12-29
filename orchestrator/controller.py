"""Resumable phase execution with explicit persistence and human handoffs.

The controller runs only roles assigned to the current phase. It never advances
workflow phases, grants approvals, executes generated code, or performs Git I/O.
"""
from __future__ import annotations

from dataclasses import dataclass
import sqlite3
import hashlib
import json
import time
from datetime import datetime
from pathlib import Path
from typing import Callable

from .approvals import ApprovalError, ApprovalStage, SQLiteApprovalLedger, scope_fingerprint
from .storage_interfaces import ApprovalStore, FencedExecutionStore, RunStore, TaskQueueStore
from .agents import Phase
from .dispatcher import TaskRun, current_assignments, artifacts_for_role
from .engine import AgentExecution, execute_current_role
from .providers import ProviderGateway
from .storage import SQLiteRunStore, RunStoreError
from .task_queue import LeaseClaim, LeaseHeartbeat, QueueError, QueueStatus, SQLiteTaskQueue
from .learning import SQLiteLearningLedger
from .learning_regression import build_approved_lesson_dataset
from .learning_evaluator import evaluate_declared_lesson_use, report_to_json
from .handoff_journal import SQLiteHandoffJournal, HandoffJournalError, verify_handoff_journal
from .handoff_anchor import SignedHandoffAnchor
from .handoff_anchor_runtime import verify_and_advance_handoff_anchor


class ControllerError(RuntimeError):
    """Raised when a persisted run cannot safely be resumed."""


def _require_journal_for_existing_artifacts(store) -> None:
    """Do not silently bless legacy artifacts when their handoff journal is absent."""
    if not isinstance(store, SQLiteRunStore):
        return
    path = Path(store.db_path).expanduser().resolve()
    if not path.is_file():
        return
    connection = None
    try:
        connection = sqlite3.connect(path.as_uri() + "?mode=ro", uri=True, timeout=5)
        connection.execute("PRAGMA query_only=ON")
        tables = {
            row[0] for row in connection.execute(
                "SELECT name FROM sqlite_master WHERE type='table'"
            )
        }
        if "artifacts" not in tables:
            return
        artifact_count = connection.execute(
            "SELECT COUNT(*) FROM artifacts"
        ).fetchone()[0]
        if artifact_count and "agent_handoff_events" not in tables:
            raise ControllerError(
                "Saved artifacts have no handoff journal; refusing to trust or resume them."
            )
    except ControllerError:
        raise
    except sqlite3.Error as exc:
        raise ControllerError(
            "Could not verify the handoff journal before resuming saved artifacts."
        ) from exc
    finally:
        if connection is not None:
            connection.close()


def _verify_artifact_execution_lineage(run: TaskRun, execution_id: str | None) -> None:
    """Reject partially provenanced or cross-execution artifacts before resume."""
    by_role_phase: dict[tuple[object, object], tuple[object, ...]] = {}
    for artifact in run.artifacts:
        fields = (
            artifact.execution_id, artifact.request_revision,
            artifact.provider_id, artifact.model_id,
        )
        if all(value is None for value in fields) and artifact.attempt_id is None:
            # Historical artifacts remain explicitly unprovenanced.
            continue
        if any(not isinstance(value, str) or not value.strip() for value in fields):
            raise ControllerError("Saved artifact provider provenance is incomplete; refusing resume.")
        if (len(artifact.request_revision) != 64
                or any(ch not in "0123456789abcdef" for ch in artifact.request_revision)):
            raise ControllerError("Saved artifact request revision is invalid; refusing resume.")
        if artifact.execution_id != execution_id:
            raise ControllerError("Saved artifact belongs to a different or unknown execution; refusing resume.")
        if artifact.attempt_id is not None and (
            not isinstance(artifact.attempt_id, str)
            or not artifact.attempt_id.strip() or len(artifact.attempt_id) > 128
        ):
            raise ControllerError("Saved artifact provider attempt identity is invalid; refusing resume.")
        lineage = (
            artifact.execution_id, artifact.request_revision, artifact.attempt_id,
            artifact.provider_id, artifact.model_id,
        )
        role_phase = (artifact.phase, artifact.role)
        previous = by_role_phase.setdefault(role_phase, lineage)
        if previous != lineage:
            raise ControllerError("Saved artifacts for one role span multiple provider attempts or revisions; refusing resume.")


def _ensure_role_handoff(journal: SQLiteHandoffJournal, run: TaskRun, role) -> None:
    """Reconcile a durable role artifact with its idempotent journal event."""
    artifacts = artifacts_for_role(run, role)
    if not artifacts:
        raise ControllerError("A role handoff cannot be journaled without saved artifacts.")
    if len(artifacts) > 40:
        raise ControllerError("A role handoff exceeds the journal artifact limit.")
    digests = tuple(
        hashlib.sha256(json.dumps({
            "artifact_id": item.artifact_id,
            "task_id": item.task_id,
            "role": item.role.value,
            "kind": item.kind,
            "phase": item.phase.value,
            "execution_id": item.execution_id,
            "request_revision": item.request_revision,
            "attempt_id": item.attempt_id,
            "provider_id": item.provider_id,
            "model_id": item.model_id,
            "content": item.content,
        }, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")).hexdigest()
        for item in artifacts
    )
    phase = artifacts[0].phase
    if any(item.phase != phase for item in artifacts):
        raise ControllerError("Saved role artifacts span multiple workflow phases.")
    key = f"role:{run.task_id}:{phase.value}:{role.value}"
    existing = next(
        (item for item in journal.events(run.task_id)
         if item["idempotency_key"] == key),
        None,
    )
    if existing is not None:
        if (existing["from_agent"] != "orchestrator"
                or existing["to_agent"] != role.value
                or existing["phase"] != phase.value
                or tuple(existing["artifact_digests"]) != digests):
            raise ControllerError("Saved role handoff conflicts with its durable journal entry.")
        return
    try:
        journal.record_handoff(
            task_id=run.task_id,
            from_agent="orchestrator",
            to_agent=role.value,
            phase=phase.value,
            artifact_digests=digests,
            idempotency_key=key,
            occurred_at=int(time.time()),
        )
    except HandoffJournalError as exc:
        raise ControllerError("Could not durably record the completed agent handoff.") from exc


@dataclass(frozen=True)
class PhaseExecution:
    run: TaskRun
    completed_roles: tuple[str, ...]
    skipped_roles: tuple[str, ...]


def execute_current_phase(
    run: TaskRun,
    gateway: ProviderGateway,
    store: RunStore,
    approval_ledger: ApprovalStore | None = None,
    learning_ledger: SQLiteLearningLedger | None = None,
    learning_scope: str | None = None,
    *,
    lease_guard: Callable[[], None] | None = None,
    lease_owner: tuple[str, str] | None = None,
    lease_claim=None,
    fenced_persist: Callable[[TaskRun], None] | None = None,
    handoff_anchor: SignedHandoffAnchor | None = None,
    anchor_journal_id: str | None = None,
) -> PhaseExecution:
    """Execute missing role outputs in this phase and persist after every role.

    Existing role artifacts are treated as completed work. If a provider call
    fails, all earlier role outputs remain durable and the exception propagates;
    call this function again with the loaded run to resume safely.
    """
    if lease_owner is not None and (
        not isinstance(lease_owner, tuple) or len(lease_owner) != 2
        or any(not isinstance(item, str) or not item.strip() for item in lease_owner)
    ):
        raise ControllerError("lease_owner must contain the queue database path and worker ID.")
    if (handoff_anchor is None) != (anchor_journal_id is None):
        raise ControllerError("handoff_anchor and anchor_journal_id must be supplied together.")
    if handoff_anchor is not None:
        if not isinstance(handoff_anchor, SignedHandoffAnchor):
            raise ControllerError("An explicit SignedHandoffAnchor is required.")
        if not isinstance(store, SQLiteRunStore):
            raise ControllerError("External handoff anchoring currently requires SQLiteRunStore.")
        if not isinstance(anchor_journal_id, str) or not anchor_journal_id.strip():
            raise ControllerError("A non-empty external anchor journal ID is required.")
    if approval_ledger is not None:
        required_stage = {
            Phase.INTAKE: ApprovalStage.INTAKE,
            Phase.SPECIALIST_WORK: ApprovalStage.PLAN,
            Phase.QA: ApprovalStage.IMPLEMENTATION,
        }.get(run.workflow.phase)
        if required_stage is not None:
            try:
                approval_ledger.require_approved(
                    run.task_id, required_stage, scope_fingerprint(run.spec)
                )
            except ApprovalError as exc:
                raise ControllerError("Current human approval for this exact task scope is required before this phase can call a provider.") from exc

    if learning_ledger is not None and not isinstance(learning_ledger, SQLiteLearningLedger):
        raise ControllerError("learning_ledger must be an SQLiteLearningLedger when supplied.")
    if learning_ledger is not None and (not isinstance(learning_scope, str) or not learning_scope.strip()):
        raise ControllerError("An explicit learning_scope is required when a learning ledger is supplied.")
    approved_lessons = (
        learning_ledger.approved_lessons(learning_scope)
        if learning_ledger is not None else ()
    )

    current = run
    completed: list[str] = []
    skipped: list[str] = []

    if fenced_persist is not None and not callable(fenced_persist):
        raise ControllerError("fenced_persist must be callable when supplied.")

    def persist_current() -> None:
        if fenced_persist is not None:
            fenced_persist(current)
        elif lease_owner is None:
            store.save(current)
        elif lease_claim is not None:
            try:
                store.save_if_claim_owned(current, lease_owner[0], lease_claim)
            except RunStoreError as exc:
                raise ControllerError(
                    "The queue lease could not be atomically verified with run persistence."
                ) from exc
        else:
            try:
                store.save_if_lease_owned(current, lease_owner[0], lease_owner[1])
            except RunStoreError as exc:
                raise ControllerError(
                    "The legacy queue lease could not be atomically verified with run persistence."
                ) from exc

    # A missing journal is acceptable only for a genuinely empty run store.
    # Otherwise creating it here would silently bless legacy/unanchored artifacts.
    _require_journal_for_existing_artifacts(store)

    # SQLite-backed runs always get a journal in the same durable database.
    # A crash after artifact persistence but before journal append is repaired
    # on resume by reconciling the already-saved role artifact below.
    journal = SQLiteHandoffJournal(store.db_path) if isinstance(store, SQLiteRunStore) else None
    try:
        # Verify local integrity and, when configured, reconcile the external
        # checkpoint before any provider call or workflow-state write.
        if journal is not None:
            try:
                if handoff_anchor is not None:
                    verify_and_advance_handoff_anchor(
                        handoff_anchor, store.db_path, anchor_journal_id,
                    )
                else:
                    verification = verify_handoff_journal(store.db_path)
                    if not verification.get("ok", False):
                        raise ControllerError("The durable handoff journal failed integrity verification.")
            except Exception as exc:
                raise ControllerError(
                    "The durable handoff journal or external checkpoint could not be verified; refusing provider work."
                ) from exc

        # Validate existing artifact lineage before writing workflow state. A
        # fresh run has no execution identity until its first durable save.
        if lease_guard is not None:
            lease_guard()
        execution_id = None
        identity_reader = getattr(store, "get_execution_id", None)
        if current.artifacts and callable(identity_reader):
            try:
                execution_id = identity_reader(current.task_id)
            except Exception as exc:
                raise ControllerError("Persisted execution identity could not be read; refusing provider work.") from exc
        _verify_artifact_execution_lineage(current, execution_id)
        # New SQLite runs receive their immutable execution identity atomically
        # with this initial save; existing artifacts were checked beforehand.
        persist_current()
        if execution_id is None and callable(identity_reader):
            try:
                execution_id = identity_reader(current.task_id)
            except Exception as exc:
                raise ControllerError("Persisted execution identity could not be read; refusing provider work.") from exc
        _verify_artifact_execution_lineage(current, execution_id)
        # Reconcile every persisted role, including earlier phases, before
        # any new provider call. A crash may have committed artifacts while
        # leaving their handoff event absent; phase advancement must not hide it.
        if journal is not None:
            for assignment in current.assignments:
                if not artifacts_for_role(current, assignment.role):
                    continue
                _ensure_role_handoff(journal, current, assignment.role)
                if handoff_anchor is not None:
                    try:
                        verify_and_advance_handoff_anchor(
                            handoff_anchor, store.db_path, anchor_journal_id,
                        )
                    except Exception as exc:
                        raise ControllerError(
                            "The external handoff checkpoint could not be advanced; refusing further provider work."
                        ) from exc

        for role in current_assignments(current):
            if artifacts_for_role(current, role):
                skipped.append(role.value)
                continue
            if lease_guard is not None:
                lease_guard()
            execution: AgentExecution = execute_current_role(
                current, role, gateway, approved_lessons,
                lease_claim=lease_claim, execution_id=execution_id,
                lease_guard=lease_guard,
            )
            current = execution.run
            # A provider may return after this worker's lease has expired or been
            # reclaimed. Never persist that response without rechecking ownership.
            if lease_guard is not None:
                lease_guard()
            persist_current()
            # Persist first, journal second: a crash in between is repaired by
            # the skipped-artifact reconciliation path on the next resume.
            if journal is not None:
                _ensure_role_handoff(journal, current, role)
                if handoff_anchor is not None:
                    try:
                        verify_and_advance_handoff_anchor(
                            handoff_anchor, store.db_path, anchor_journal_id,
                        )
                    except Exception as exc:
                        raise ControllerError(
                            "The external handoff checkpoint could not be advanced; refusing further provider work."
                        ) from exc
            completed.append(role.value)

        return PhaseExecution(current, tuple(completed), tuple(skipped))
    finally:
        if journal is not None:
            journal.close()


def resume_task(
    task_id: str, gateway: ProviderGateway, store: RunStore,
    approval_ledger: ApprovalStore | None = None,
    learning_ledger: SQLiteLearningLedger | None = None,
    learning_scope: str | None = None,
    *,
    handoff_anchor: SignedHandoffAnchor | None = None,
    anchor_journal_id: str | None = None,
) -> PhaseExecution:
    """Reload a previously saved task and continue only missing current-phase work."""
    if not isinstance(task_id, str) or not task_id.strip():
        raise ControllerError("A non-empty task ID is required.")
    run = store.load(task_id)
    if run is None:
        raise ControllerError(f"No saved task exists with ID {task_id}.")
    return execute_current_phase(
        run, gateway, store, approval_ledger, learning_ledger, learning_scope,
        handoff_anchor=handoff_anchor, anchor_journal_id=anchor_journal_id,
    )




class _FencedRunStoreView:
    """Read-only run-store view; writes must use the exact execution claim."""

    def __init__(self, execution_store: FencedExecutionStore):
        self._execution_store = execution_store

    def load(self, task_id: str):
        return self._execution_store.load_run(task_id)

    def save(self, run: TaskRun) -> None:
        raise ControllerError("Fenced execution runs must be persisted with persist_run and the active claim.")

    def get_execution_id(self, task_id: str):
        reader = getattr(self._execution_store, "get_execution_id", None)
        return reader(task_id) if callable(reader) else None


def resume_claimed_execution(
    task_id: str,
    worker_id: str,
    gateway: ProviderGateway,
    execution_store: FencedExecutionStore,
    approval_ledger: ApprovalStore,
    learning_ledger: SQLiteLearningLedger | None = None,
    learning_scope: str | None = None,
    *,
    lease_seconds: int = 900,
    now: datetime | None = None,
    lease_claim=None,
) -> PhaseExecution:
    """Resume through one transactional queue/run boundary, independent of SQLite.

    The backend owns claim renewal, heartbeat, claim checks, and fenced run writes.
    Provider recovery inspection remains a separate worker-level safety gate.
    """
    if not isinstance(execution_store, FencedExecutionStore):
        raise ControllerError("A complete FencedExecutionStore implementation is required.")
    if not isinstance(approval_ledger, ApprovalStore):
        raise ControllerError("A durable approval store is required before queued provider work.")
    if not isinstance(task_id, str) or not task_id.strip():
        raise ControllerError("A non-empty task ID is required.")
    if not isinstance(worker_id, str) or not worker_id.strip():
        raise ControllerError("A non-empty worker ID is required.")
    queued = execution_store.get(task_id)
    if queued is None:
        raise ControllerError("No queued task exists with this ID.")
    status = getattr(getattr(queued, "status", None), "value", getattr(queued, "status", None))
    if status != "claimed" or getattr(queued, "worker_id", None) != worker_id:
        raise ControllerError("The task must be claimed by this worker before resuming.")
    saved = execution_store.load_run(task_id)
    if saved is None:
        raise ControllerError("No saved workflow exists for this queued task; refusing to create or replay provider work.")
    if saved.spec != queued.spec:
        raise ControllerError("Queued task scope does not match the saved workflow specification.")
    try:
        approval_ledger.require_approved(
            task_id, ApprovalStage.INTAKE, scope_fingerprint(saved.spec)
        )
    except ApprovalError as exc:
        raise ControllerError(
            "Current human intake approval for this exact task scope is required before provider work."
        ) from exc
    claim_task = getattr(lease_claim, "task_id", None)
    claim_worker = getattr(lease_claim, "worker_id", None)
    generation = getattr(lease_claim, "lease_generation", None)
    if (claim_task != task_id or claim_worker != worker_id
            or not isinstance(generation, int) or isinstance(generation, bool)
            or generation < 1):
        raise ControllerError("The original generation-bearing lease claim is required.")
    try:
        claim = execution_store.renew_claim(
            lease_claim, lease_seconds=lease_seconds, now=now,
        )
        heartbeat_context = execution_store.heartbeat(
            claim, lease_seconds=lease_seconds,
        )
    except Exception as exc:
        raise ControllerError("The exact execution claim could not be renewed; provider work was not started.") from exc
    if not callable(getattr(heartbeat_context, "__enter__", None)) or not callable(
        getattr(heartbeat_context, "__exit__", None)
    ):
        raise ControllerError("Execution-store heartbeat must provide a context manager.")
    with heartbeat_context as heartbeat:
        if not callable(getattr(heartbeat, "require_live", None)):
            raise ControllerError("Execution-store heartbeat must expose require_live().")

        def require_live_claim() -> None:
            try:
                heartbeat.require_live()
                execution_store.assert_claim(claim)
            except Exception as exc:
                raise ControllerError(
                    "The execution claim was lost or expired; refusing to persist provider output."
                ) from exc

        return execute_current_phase(
            saved, gateway, _FencedRunStoreView(execution_store),
            approval_ledger, learning_ledger, learning_scope,
            lease_guard=require_live_claim,
            lease_claim=claim,
            fenced_persist=lambda current: execution_store.persist_run(current, claim),
        )


def resume_claimed_task(
    task_id: str,
    worker_id: str,
    gateway: ProviderGateway,
    queue: SQLiteTaskQueue,
    store: SQLiteRunStore,
    approval_ledger: SQLiteApprovalLedger | None = None,
    learning_ledger: SQLiteLearningLedger | None = None,
    learning_scope: str | None = None,
    *,
    lease_seconds: int = 900,
    now: datetime | None = None,
    lease_claim: LeaseClaim | None = None,
    worker_presence_guard: Callable[[], None] | None = None,
    worker_registration=None,
    worker_stale_after_seconds: int | None = None,
    handoff_anchor: SignedHandoffAnchor | None = None,
    anchor_journal_id: str | None = None,
) -> PhaseExecution:
    """Resume a saved workflow only with the original generation-bearing claim.

    The queue payload and persisted run specification must match exactly, and
    durable human intake approval is mandatory before the first provider call.
    This function renews the lease before provider work, runs an independent
    heartbeat during provider calls, and checks ownership before persistence.
    Fenced run writes require the queue and run store to share one SQLite file;
    each save then verifies claim ownership and persists under one IMMEDIATE
    transaction. Provider calls are not exactly-once and the queue item is not
    auto-completed.
    """
    if not isinstance(queue, SQLiteTaskQueue):
        raise ControllerError("An explicit SQLiteTaskQueue is required.")
    if not isinstance(store, SQLiteRunStore):
        raise ControllerError("An explicit SQLiteRunStore is required.")
    queued = queue.get(task_id)
    if queued is None:
        raise ControllerError("No queued task exists with this ID.")
    if queued.status is not QueueStatus.CLAIMED or queued.worker_id != worker_id:
        raise ControllerError("The task must be claimed by this worker before resuming.")
    saved = store.load(task_id)
    if saved is None:
        raise ControllerError("No saved workflow exists for this queued task; refusing to create or replay provider work.")
    if saved.spec != queued.spec:
        raise ControllerError("Queued task scope does not match the saved workflow specification.")
    if Path(queue.db_path).expanduser().resolve() != Path(store.db_path).expanduser().resolve():
        raise ControllerError("Queued execution requires the queue and run store to share one SQLite database for atomic lease fencing.")
    if not isinstance(approval_ledger, SQLiteApprovalLedger):
        raise ControllerError("A durable SQLiteApprovalLedger with explicit intake approval is required before queued provider work.")
    try:
        approval_ledger.require_approved(
            task_id, ApprovalStage.INTAKE, scope_fingerprint(saved.spec)
        )
    except ApprovalError as exc:
        raise ControllerError(
            "Current human intake approval for this exact task scope is required before provider work."
        ) from exc
    if (not isinstance(lease_claim, LeaseClaim)
            or lease_claim.task_id != task_id
            or lease_claim.worker_id != worker_id):
        raise ControllerError("The original generation-bearing LeaseClaim is required; a claim cannot be reconstructed from the current queue row.")
    try:
        claim = queue.renew_claim(
            lease_claim, lease_seconds=lease_seconds, now=now,
            worker_registration=worker_registration,
            worker_stale_after_seconds=worker_stale_after_seconds,
        )
    except (QueueError, ValueError) as exc:
        raise ControllerError("The exact queue claim could not be renewed; provider work was not started.") from exc

    if worker_presence_guard is not None and not callable(worker_presence_guard):
        raise ControllerError("worker_presence_guard must be callable when supplied.")

    def require_live_claim() -> None:
        try:
            if worker_presence_guard is not None:
                worker_presence_guard()
            heartbeat.require_live()
            queue.assert_claim(claim)
        except QueueError as exc:
            raise ControllerError(
                "The queue claim was lost or expired; refusing to persist provider output."
            ) from exc

    def persist_fenced_run(current) -> None:
        try:
            store.save_if_claim_owned(
                current, queue.db_path, claim,
                worker_registration=worker_registration,
                worker_stale_after_seconds=worker_stale_after_seconds,
            )
        except RunStoreError as exc:
            raise ControllerError(
                "The queue lease and Worker Fleet registration could not be atomically verified with run persistence."
            ) from exc

    with LeaseHeartbeat(
        queue.db_path, claim, lease_seconds=lease_seconds,
        worker_registration=worker_registration,
        worker_stale_after_seconds=worker_stale_after_seconds,
    ) as heartbeat:
        return execute_current_phase(
            saved, gateway, store, approval_ledger, learning_ledger, learning_scope,
            lease_guard=require_live_claim,
            lease_owner=(queue.db_path, worker_id), lease_claim=claim,
            fenced_persist=persist_fenced_run,
            handoff_anchor=handoff_anchor, anchor_journal_id=anchor_journal_id,
        )


def build_run_report(run: TaskRun) -> str:
    """Return a deterministic plain-text progress report without model calls."""
    lines = [
        f"Task: {run.task_id}",
        f"Project: {run.spec.project}",
        f"Phase: {run.workflow.phase.value}",
        f"History: {' -> '.join(run.workflow.history)}",
        f"Artifacts: {len(run.artifacts)}",
        "Role outputs:",
    ]
    for role in current_assignments(run):
        count = len(artifacts_for_role(run, role))
        lines.append(f"- {role.value}: {'saved' if count else 'pending'} ({count} artifacts)")
    lines.extend([
        "Approvals:",
        f"- Plan approved: {run.workflow.human_plan_approved}",
        f"- Implementation approved: {run.workflow.human_implementation_approved}",
        f"- QA passed: {run.workflow.qa_passed}",
        f"- Independent review passed: {run.workflow.independent_review_passed}",
        f"- Final human acceptance: {run.workflow.human_final_accepted}",
    ])
    return "\n".join(lines)



def build_learning_report(
    run: TaskRun, learning_ledger: SQLiteLearningLedger, scope: str,
) -> str:
    """Evaluate persisted role artifacts against the approved lesson dataset.

    The report measures digest citations only; it is not semantic or behavioral
    proof and never changes lesson decisions or task workflow state.
    """
    if not isinstance(learning_ledger, SQLiteLearningLedger):
        raise ControllerError("An explicit SQLiteLearningLedger is required.")
    if not isinstance(scope, str) or not scope.strip():
        raise ControllerError("An explicit non-empty learning scope is required.")
    dataset = build_approved_lesson_dataset(learning_ledger, scope)
    artifact_text = "\n".join(
        f"role={item.role.value} kind={item.kind}\n{item.content}"
        for item in run.artifacts
    )
    report = evaluate_declared_lesson_use(dataset, artifact_text)
    return report_to_json(report)
