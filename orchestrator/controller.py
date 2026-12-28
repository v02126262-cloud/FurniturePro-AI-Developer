"""Resumable phase execution with explicit persistence and human handoffs.

The controller runs only roles assigned to the current phase. It never advances
workflow phases, grants approvals, executes generated code, or performs Git I/O.
"""
from __future__ import annotations

from dataclasses import dataclass
import hashlib
import json
import time
from datetime import datetime
from pathlib import Path
from typing import Callable

from .approvals import ApprovalError, ApprovalStage, SQLiteApprovalLedger, scope_fingerprint
from .storage_interfaces import ApprovalStore, FencedExecutionStore, FencedRunStore, FencedTaskQueueStore, ProviderUsageStore, RequestQuotaStore, RunStore, TaskQueueStore
from .agents import Phase
from .dispatcher import TaskRun, current_assignments, artifacts_for_role, validate_run_snapshot
from .engine import AgentExecution, execute_current_role
from .providers import ProviderGateway
from .storage import SQLiteRunStore, RunStoreError
from .task_queue import LeaseClaim, QueueError, QueueStatus, SQLiteTaskQueue
from .fenced_lease_heartbeat import FencedLeaseHeartbeat
from .parent_owned_task_lease import ParentOwnedTaskLease
from .fenced_run_store import SQLiteFencedRunStoreAdapter
from .learning import SQLiteLearningLedger
from .learning_regression import build_approved_lesson_dataset
from .learning_evaluator import evaluate_declared_lesson_use, report_to_json
from .handoff_journal import SQLiteHandoffJournal, HandoffJournalError, verify_handoff_journal
from .handoff_anchor import SignedHandoffAnchor
from .handoff_anchor_runtime import verify_and_advance_handoff_anchor


class ControllerError(RuntimeError):
    """Raised when a persisted run cannot safely be resumed."""


class LeaseLostError(ControllerError):
    """Raised when a worker loses its exact queue lease during execution."""


def _require_queued_gateway_controls(gateway: ProviderGateway, run: TaskRun) -> None:
    """Require one explicit durable accounting owner before queued provider work."""
    pending_roles = [role for role in current_assignments(run) if not artifacts_for_role(run, role)]
    if not pending_roles:
        return
    if getattr(gateway, "accounting_mode", None) == "parent_owned":
        if not callable(getattr(gateway, "generate", None)):
            raise ControllerError(
                "A callable provider gateway generate method is required before queued provider work."
            )
        if callable(getattr(getattr(gateway, "invocation_service", None), "invoke", None)):
            return
    if not isinstance(getattr(gateway, "usage_ledger", None), RequestQuotaStore):
        raise ControllerError(
            "A shared daily request-quota store is required before queued provider work."
        )
    if not isinstance(getattr(gateway, "telemetry_ledger", None), ProviderUsageStore):
        raise ControllerError(
            "A durable provider request journal is required before queued provider work."
        )


def role_artifact_digests(run: TaskRun, role, *, phase=None) -> tuple[str, ...]:
    """Return stable content digests for one role/phase artifact group."""
    selected = tuple(
        item for item in run.artifacts
        if item.role == role and (phase is None or item.phase == phase)
    )
    if not selected or len(selected) > 40:
        raise ControllerError("A role handoff requires between 1 and 40 saved artifacts.")
    return tuple(
        hashlib.sha256(json.dumps({
            "artifact_id": item.artifact_id,
            "task_id": item.task_id,
            "role": item.role.value,
            "kind": item.kind,
            "phase": item.phase.value,
            "content": item.content,
        }, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")).hexdigest()
        for item in selected
    )


def verify_task_handoff_coverage(
    run: TaskRun, journal, *, allow_current_phase_missing: bool = True,
) -> dict[str, object]:
    """Ensure every historical artifact group is represented by its exact handoff.

    A missing event is repairable only for the current phase: the controller
    can append it from already persisted immutable artifacts before continuing.
    Missing historical evidence or an event without matching artifacts fails closed.
    """
    expected: dict[tuple[object, object], tuple[object, ...]] = {}
    for artifact in run.artifacts:
        key = (artifact.phase, artifact.role)
        expected.setdefault(key, ())
        expected[key] = expected[key] + (artifact,)
    events = journal.events(run.task_id)
    by_key: dict[str, dict[str, object]] = {}
    issues: list[dict[str, str]] = []
    for event in events:
        event_key = event.get("idempotency_key")
        if not isinstance(event_key, str) or event_key in by_key:
            issues.append({"code": "duplicate_or_invalid_handoff_key", "detail": str(event_key)})
            continue
        by_key[event_key] = event

    expected_keys: set[str] = set()
    for (phase, role), artifacts in expected.items():
        key = f"role:{run.task_id}:{phase.value}:{role.value}"
        expected_keys.add(key)
        digests = role_artifact_digests_for_items(artifacts)
        event = by_key.get(key)
        if event is None:
            if allow_current_phase_missing and phase == run.workflow.phase:
                continue
            issues.append({"code": "missing_historical_handoff", "detail": key})
            continue
        event_digests = event.get("artifact_digests")
        if (
            event.get("from_agent") != "orchestrator"
            or event.get("to_agent") != role.value
            or event.get("phase") != phase.value
            or not isinstance(event_digests, (list, tuple))
            or tuple(event_digests) != digests
        ):
            issues.append({"code": "handoff_artifact_mismatch", "detail": key})

    for event_key in by_key:
        if event_key not in expected_keys:
            issues.append({"code": "handoff_without_saved_artifacts", "detail": event_key})
    return {"ok": not issues, "issues": issues, "checked_groups": len(expected)}


def role_artifact_digests_for_items(artifacts) -> tuple[str, ...]:
    return tuple(
        hashlib.sha256(json.dumps({
            "artifact_id": item.artifact_id,
            "task_id": item.task_id,
            "role": item.role.value,
            "kind": item.kind,
            "phase": item.phase.value,
            "content": item.content,
        }, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")).hexdigest()
        for item in artifacts
    )


def _ensure_role_handoff(journal, run: TaskRun, role) -> None:
    """Reconcile a durable role artifact with its idempotent journal event."""
    artifacts = tuple(
        item for item in run.artifacts
        if item.role == role and item.phase == run.workflow.phase
    )
    digests = role_artifact_digests_for_items(artifacts)
    key = f"role:{run.task_id}:{run.workflow.phase.value}:{role.value}"
    existing = next(
        (item for item in journal.events(run.task_id)
         if item["idempotency_key"] == key),
        None,
    )
    if existing is not None:
        if (existing["from_agent"] != "orchestrator"
                or existing["to_agent"] != role.value
                or existing["phase"] != run.workflow.phase.value
                or tuple(existing["artifact_digests"]) != digests):
            raise ControllerError("Saved role handoff conflicts with its durable journal entry.")
        return
    try:
        journal.record_handoff(
            task_id=run.task_id,
            from_agent="orchestrator",
            to_agent=role.value,
            phase=run.workflow.phase.value,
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
    cancel_event=None,
    lease_context=None,
    fenced_persist: Callable[[TaskRun], None] | None = None,
    fenced_store: FencedRunStore | None = None,
    handoff_journal=None,
    handoff_anchor: SignedHandoffAnchor | None = None,
    anchor_journal_id: str | None = None,
) -> PhaseExecution:
    """Execute missing role outputs in this phase and persist after every role.

    Existing role artifacts are treated as completed work. If a provider call
    fails, all earlier role outputs remain durable and the exception propagates;
    call this function again with the loaded run to resume safely.
    """
    if cancel_event is not None and not callable(getattr(cancel_event, "is_set", None)):
        raise ControllerError("cancel_event must expose a callable is_set method.")
    if lease_owner is not None and (
        not isinstance(lease_owner, tuple) or len(lease_owner) != 2
        or any(not isinstance(item, str) or not item.strip() for item in lease_owner)
    ):
        raise ControllerError("lease_owner must contain the queue database path and worker ID.")
    if (handoff_anchor is None) != (anchor_journal_id is None):
        raise ControllerError("handoff_anchor and anchor_journal_id must be supplied together.")
    if handoff_journal is not None and any(
        not callable(getattr(handoff_journal, name, None))
        for name in ("events", "record_handoff", "verify", "close")
    ):
        raise ControllerError("handoff_journal must implement events, record_handoff, verify, and close.")
    if handoff_anchor is not None:
        if not isinstance(handoff_anchor, SignedHandoffAnchor):
            raise ControllerError("An explicit SignedHandoffAnchor is required.")
        if not isinstance(store, SQLiteRunStore):
            raise ControllerError("External handoff anchoring currently requires SQLiteRunStore.")
        if not isinstance(anchor_journal_id, str) or not anchor_journal_id.strip():
            raise ControllerError("A non-empty external anchor journal ID is required.")
    try:
        validate_run_snapshot(run)
    except Exception as exc:
        raise ControllerError("The task run failed integrity validation; refusing to resume execution.") from exc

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
    if fenced_store is not None and (
        not isinstance(fenced_store, FencedRunStore)
        or not isinstance(lease_claim, LeaseClaim)
    ):
        raise ControllerError("Fenced persistence requires a FencedRunStore and the original LeaseClaim.")
    if fenced_persist is not None and fenced_store is not None:
        raise ControllerError("Supply either fenced_persist or fenced_store, not both.")
    def persist_current() -> None:
        if fenced_store is not None:
            try:
                fenced_store.save_if_claim_owned(current, lease_claim)
            except RunStoreError as exc:
                raise ControllerError(
                    "The exact queue claim could not be atomically verified with run persistence."
                ) from exc
        elif fenced_persist is not None:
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

    # SQLite gets its same-file journal by default. Server-backed execution
    # injects its journal adapter so handoff evidence shares the durable backend.
    # A crash after artifact persistence but before journal append is repaired
    # on resume by reconciling the already-saved role artifact below.
    owns_journal = False
    journal = handoff_journal
    if journal is None and isinstance(store, SQLiteRunStore):
        journal = SQLiteHandoffJournal(store.db_path)
        owns_journal = True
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
                    verification = journal.verify()
                    if not verification.get("ok", False):
                        raise ControllerError("The durable handoff journal failed integrity verification.")
            except Exception as exc:
                raise ControllerError(
                    "The durable handoff journal or external checkpoint could not be verified; refusing provider work."
                ) from exc

        # Save the initial run before making any model call.
        if lease_guard is not None:
            lease_guard()
        persist_current()
        for role in current_assignments(current):
            if artifacts_for_role(current, role):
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
                skipped.append(role.value)
                continue
            if lease_guard is not None:
                lease_guard()
            provider_claim = (
                lease_claim
                if (
                    getattr(gateway, "accounting_mode", None) == "parent_owned"
                    or callable(getattr(
                        getattr(gateway, "telemetry_ledger", None),
                        "begin_request_fenced", None,
                    ))
                ) else None
            )
            try:
                execution: AgentExecution = execute_current_role(
                    current, role, gateway, approved_lessons,
                    lease_claim=provider_claim, cancel_event=cancel_event,
                    lease_context=lease_context,
                )
            except Exception as exc:
                if (
                    cancel_event is not None
                    and callable(getattr(cancel_event, "is_set", None))
                    and cancel_event.is_set()
                ):
                    raise LeaseLostError(
                        "The queue claim was lost; refusing to persist provider output."
                    ) from exc
                raise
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
        if owns_journal and journal is not None:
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
    handoff_journal=None,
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
    _require_queued_gateway_controls(gateway, saved)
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
                raise LeaseLostError(
                    "The execution claim was lost or expired; refusing to persist provider output."
                ) from exc

        return execute_current_phase(
            saved, gateway, _FencedRunStoreView(execution_store),
            approval_ledger, learning_ledger, learning_scope,
            lease_guard=require_live_claim,
            fenced_persist=lambda current: execution_store.persist_run(current, claim),
            lease_claim=claim,
            cancel_event=getattr(heartbeat, "cancel_event", None),
            handoff_journal=handoff_journal,
        )


def resume_claimed_task(
    task_id: str,
    worker_id: str,
    gateway: ProviderGateway,
    queue: FencedTaskQueueStore,
    store: RunStore,
    approval_ledger: ApprovalStore | None = None,
    learning_ledger: SQLiteLearningLedger | None = None,
    learning_scope: str | None = None,
    *,
    lease_seconds: int = 900,
    now: datetime | None = None,
    lease_claim: LeaseClaim | None = None,
    parent_lease=None,
    handoff_anchor: SignedHandoffAnchor | None = None,
    anchor_journal_id: str | None = None,
    handoff_journal=None,
) -> PhaseExecution:
    """Resume a saved workflow under a portable, exact-generation queue claim.

    SQLite uses its same-file fenced adapter; server databases use their own
    transactional FencedRunStore. Both paths require exact-scope human intake
    approval and a live-claim check before writes. By default the controller
    renews and owns a heartbeat; parent_lease lets a parent runtime retain that
    ownership without creating a second heartbeat. Provider calls are not
    exactly-once and this function never completes the queue item automatically.
    """
    if not isinstance(task_id, str) or not task_id.strip():
        raise ControllerError("A non-empty task ID is required.")
    if not isinstance(worker_id, str) or not worker_id.strip():
        raise ControllerError("A non-empty worker ID is required.")
    if not isinstance(queue, FencedTaskQueueStore):
        raise ControllerError("An explicit FencedTaskQueueStore is required.")
    if not (isinstance(store, RunStore) or isinstance(store, FencedRunStore)):
        raise ControllerError("An explicit RunStore or FencedRunStore is required.")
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
    if not isinstance(approval_ledger, ApprovalStore):
        raise ControllerError("A durable approval store with explicit intake approval is required before queued provider work.")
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

    if parent_lease is None:
        try:
            claim = queue.renew_claim(
                lease_claim, lease_seconds=lease_seconds, now=now,
            )
        except (QueueError, ValueError) as exc:
            raise ControllerError("The exact queue claim could not be renewed; provider work was not started.") from exc
    else:
        if not isinstance(parent_lease, ParentOwnedTaskLease):
            raise ControllerError("parent_lease must be an active ParentOwnedTaskLease.")
        current_claim = parent_lease.current_claim
        if (
            not isinstance(current_claim, LeaseClaim)
            or current_claim.task_id != task_id
            or current_claim.worker_id != worker_id
            or current_claim.lease_generation != lease_claim.lease_generation
        ):
            raise ControllerError("An active parent-owned lease for the exact task generation is required.")
        try:
            parent_lease.require_live()
            queue.assert_claim(current_claim)
        except Exception as exc:
            raise ControllerError("The parent-owned task lease is not live; provider work was not started.") from exc
        claim = current_claim

    _require_queued_gateway_controls(gateway, saved)

    if isinstance(queue, SQLiteTaskQueue) and isinstance(store, SQLiteRunStore):
        if Path(queue.db_path).expanduser().resolve() != Path(store.db_path).expanduser().resolve():
            raise ControllerError("SQLite fenced execution requires the queue and run store to share one database file.")
        fenced_store: FencedRunStore = SQLiteFencedRunStoreAdapter(store, queue.db_path)
    elif isinstance(store, FencedRunStore):
        fenced_store = store
    else:
        raise ControllerError("The selected run store does not implement atomic claim-fenced persistence.")

    def execute_under_lease(active_lease) -> PhaseExecution:
        def require_live_claim() -> None:
            try:
                active_lease.require_live()
                queue.assert_claim(active_lease.current_claim)
            except Exception as exc:
                raise LeaseLostError(
                    "The queue claim was lost or expired; refusing to persist provider output."
                ) from exc

        return execute_current_phase(
            saved, gateway, store, approval_ledger, learning_ledger, learning_scope,
            lease_guard=require_live_claim, lease_claim=claim,
            cancel_event=getattr(active_lease, "cancel_event", None),
            lease_context=active_lease,
            fenced_store=fenced_store,
            handoff_anchor=handoff_anchor, anchor_journal_id=anchor_journal_id,
            handoff_journal=handoff_journal,
        )

    if parent_lease is not None:
        return execute_under_lease(parent_lease)

    with FencedLeaseHeartbeat(
        queue, claim, lease_seconds=lease_seconds
    ) as heartbeat:
        return execute_under_lease(heartbeat)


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
