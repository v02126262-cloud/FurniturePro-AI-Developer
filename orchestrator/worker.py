"""One-shot and bounded polling workers for the human-supervised queue.

The loop is intentionally bounded per invocation. A process supervisor may
restart it, but this module does not daemonize, install services, or auto-approve.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
import sqlite3
from urllib.parse import quote
from typing import Callable

from .approvals import SQLiteApprovalLedger
from .controller import PhaseExecution, resume_claimed_task
from .learning import SQLiteLearningLedger
from .providers import ProviderFailure, ProviderGateway
from .storage import SQLiteRunStore
from .task_queue import QueueError, QueueStatus, SQLiteTaskQueue
from .worker_capabilities import WorkerCapabilityProfile
from .handoff_journal import HandoffJournalError, verify_handoff_journal


def _handoff_recovery_check(store) -> None:
    """Verify the durable handoff chain before a worker can claim provider work."""
    path = Path(store.db_path).expanduser().resolve()
    uri = f"file:{quote(str(path), safe='/')}?mode=ro"
    try:
        connection = sqlite3.connect(uri, uri=True, timeout=5)
        connection.row_factory = sqlite3.Row
        try:
            connection.execute("PRAGMA query_only=ON")
            tables = {row["name"] for row in connection.execute(
                "SELECT name FROM sqlite_master WHERE type='table'"
            )}
            if "agent_handoff_events" not in tables:
                # A brand-new store has no role outputs to reconcile. Existing
                # artifacts without their journal are ambiguous and fail closed.
                artifact_count = (
                    connection.execute("SELECT COUNT(*) FROM artifacts").fetchone()[0]
                    if "artifacts" in tables else 0
                )
                if artifact_count:
                    raise WorkerError(
                        "Saved agent artifacts exist but the handoff journal is missing; manual recovery is required."
                    )
                return
        finally:
            connection.close()
        report = verify_handoff_journal(path)
        if not report.get("ok"):
            raise WorkerError(
                "Handoff journal integrity check failed; no task was claimed."
            )
    except WorkerError:
        raise
    except (OSError, sqlite3.Error, HandoffJournalError) as exc:
        raise WorkerError(
            "Handoff journal could not be verified; no task was claimed."
        ) from exc


def _provider_recovery_report(gateway, queue, store):
    """Inspect persisted provider attempts before any task can call a model."""
    ledger = getattr(gateway, "telemetry_ledger", None)
    adapter = getattr(gateway, "adapter", None)
    if getattr(adapter, "requires_durable_request_journal", False) and ledger is None:
        raise WorkerError(
            "Network-backed provider adapters require a durable request journal; no task was claimed."
        )
    if ledger is None:
        return None
    provider_db = getattr(ledger, "db_path", None)
    if not isinstance(provider_db, (str, Path)) or not str(provider_db).strip():
        raise WorkerError("Provider request journal has no inspectable durable database path.")
    from .task_resume_coordinator import inspect_task_resume_state
    if Path(queue.db_path).expanduser().resolve() != Path(store.db_path).expanduser().resolve():
        raise WorkerError("Queue and run store must share one SQLite database for recovery inspection.")
    invocation_journal = getattr(adapter, "journal", None)
    invocation_db = getattr(invocation_journal, "db_path", None)
    if getattr(adapter, "requires_durable_request_journal", False) and (
        not isinstance(invocation_db, (str, Path)) or not str(invocation_db).strip()
    ):
        raise WorkerError("Isolated provider invocation journal has no inspectable database path.")
    report = inspect_task_resume_state(
        queue.db_path, store.db_path, provider_db,
        invocation_db=invocation_db,
    )
    if not report.get("ok"):
        raise WorkerError("Provider recovery inspection failed closed; no task was claimed.")
    return report


def _recovery_item(report, task_id):
    if report is None:
        return None
    return next((item for item in report.get("items", ()) if item.get("task_id") == task_id), None)


class WorkerError(RuntimeError):
    """Raised when a worker iteration or loop configuration is unsafe."""


@dataclass(frozen=True)
class WorkerIteration:
    task_id: str | None
    worker_id: str
    outcome: str
    phase_execution: PhaseExecution | None = None
    reason_code: str | None = None


@dataclass(frozen=True)
class WorkerLoopReport:
    worker_id: str
    iterations: int
    executed: int
    idle: int
    blocked: int
    stop_reason: str
    retry_scheduled: int = 0


def run_one_iteration(
    worker_id: str,
    gateway: ProviderGateway,
    queue: SQLiteTaskQueue,
    store: SQLiteRunStore,
    approvals: SQLiteApprovalLedger,
    *,
    learning_ledger: SQLiteLearningLedger | None = None,
    learning_scope: str | None = None,
    lease_seconds: int = 900,
    now: datetime | None = None,
    capability_profile: WorkerCapabilityProfile | None = None,
    worker_presence_guard: Callable[[], None] | None = None,
    worker_registration=None,
    worker_stale_after_seconds: int | None = None,
) -> WorkerIteration:
    """Claim and execute at most one eligible task phase; never auto-approve."""
    if not isinstance(worker_id, str) or not worker_id.strip() or len(worker_id) > 100:
        raise WorkerError("worker_id must be non-empty text within 100 characters.")
    if not isinstance(queue, SQLiteTaskQueue):
        raise WorkerError("An explicit SQLiteTaskQueue is required.")
    if not isinstance(store, SQLiteRunStore):
        raise WorkerError("An explicit SQLiteRunStore is required.")
    if not isinstance(approvals, SQLiteApprovalLedger):
        raise WorkerError("An explicit SQLiteApprovalLedger is required.")
    if worker_presence_guard is not None:
        if not callable(worker_presence_guard):
            raise WorkerError("worker_presence_guard must be callable when supplied.")
        worker_presence_guard()
    _handoff_recovery_check(store)
    recovery_report = _provider_recovery_report(gateway, queue, store)
    try:
        if capability_profile is not None and (not isinstance(capability_profile, WorkerCapabilityProfile) or capability_profile.worker_id != worker_id):
            raise WorkerError("capability_profile must belong to this worker.")
        if worker_presence_guard is not None:
            worker_presence_guard()
        claim = queue.claim_next_fenced(
            worker_id, lease_seconds=lease_seconds, now=now,
            capabilities=capability_profile.capabilities if capability_profile else (),
            roles=capability_profile.roles if capability_profile else (),
            worker_registration=worker_registration,
            worker_stale_after_seconds=worker_stale_after_seconds,
        )
    except QueueError as exc:
        raise WorkerError("Could not claim the next task.") from exc
    if claim is None:
        return WorkerIteration(None, worker_id, "IDLE")

    # Re-read after the atomic claim to close the pre-claim inspection race.
    try:
        if worker_presence_guard is not None:
            worker_presence_guard()
        _handoff_recovery_check(store)
    except WorkerError:
        try:
            queue.block_claim(claim, reason="Handoff journal verification failed after claim.", worker_registration=worker_registration, worker_stale_after_seconds=worker_stale_after_seconds)
        except QueueError:
            pass
        return WorkerIteration(
            claim.task_id, worker_id, "BLOCKED",
            reason_code="HandoffJournalIntegrityFailure",
        )
    if recovery_report is not None:
        # The pre-claim inspection can become stale while another worker is
        # active. Recheck after acquiring the exact claim, and release this
        # task into an audited blocked state if the second inspection fails.
        try:
            _handoff_recovery_check(store)
            recovery_report = _provider_recovery_report(gateway, queue, store)
        except WorkerError:
            try:
                queue.block_claim(
                    claim,
                    reason="Post-claim recovery inspection failed; manual inspection is required.",
                    worker_registration=worker_registration,
                    worker_stale_after_seconds=worker_stale_after_seconds,
                )
            except QueueError:
                pass
            return WorkerIteration(
                claim.task_id, worker_id, "BLOCKED",
                reason_code="RecoveryInspectionFailure",
            )
        item = _recovery_item(recovery_report, claim.task_id)
        if item is None:
            try:
                queue.block_claim(claim, reason="Recovery inspection did not find the claimed task.", worker_registration=worker_registration, worker_stale_after_seconds=worker_stale_after_seconds)
            except QueueError:
                pass
            return WorkerIteration(
                claim.task_id, worker_id, "BLOCKED",
                reason_code="RecoveryTaskMissing",
            )
        if item.get("provider_safety") == "manual_reconciliation_required":
            try:
                queue.block_claim(
                    claim,
                    reason="Provider request outcome requires manual reconciliation; no duplicate request was sent.",
                    worker_registration=worker_registration,
                    worker_stale_after_seconds=worker_stale_after_seconds,
                )
            except QueueError:
                pass
            return WorkerIteration(
                claim.task_id, worker_id, "BLOCKED",
                reason_code="ProviderReconciliationRequired",
            )

    try:
        execution = resume_claimed_task(
            claim.task_id, worker_id, gateway, queue, store, approvals,
            learning_ledger, learning_scope, lease_seconds=lease_seconds,
            now=now, lease_claim=claim,
            worker_presence_guard=worker_presence_guard,
            worker_registration=worker_registration,
            worker_stale_after_seconds=worker_stale_after_seconds,
        )
        return WorkerIteration(
            claim.task_id, worker_id, "PHASE_EXECUTED", phase_execution=execution
        )
    except ProviderFailure as exc:
        if worker_presence_guard is not None:
            try:
                worker_presence_guard()
            except Exception:
                return WorkerIteration(
                    claim.task_id, worker_id, "BLOCKED",
                    reason_code="WorkerPresenceLost",
                )
        # Only a typed, confirmed provider rejection can enter bounded retry.
        try:
            decision = queue.schedule_provider_failure(
                claim, exc, worker_registration=worker_registration,
                worker_stale_after_seconds=worker_stale_after_seconds,
            )
        except QueueError:
            try:
                queue.block_claim(claim, reason="Provider failure scheduling failed.", worker_registration=worker_registration, worker_stale_after_seconds=worker_stale_after_seconds)
            except QueueError:
                pass
            return WorkerIteration(
                claim.task_id, worker_id, "BLOCKED",
                reason_code="ProviderFailureSchedulingError",
            )
        if decision.action == "retry_recommended":
            return WorkerIteration(
                claim.task_id, worker_id, "RETRY_SCHEDULED",
                reason_code=decision.reason,
            )
        return WorkerIteration(
            claim.task_id, worker_id, "BLOCKED",
            reason_code=decision.reason,
        )
    except Exception as exc:
        if worker_presence_guard is not None:
            try:
                worker_presence_guard()
            except Exception:
                return WorkerIteration(
                    claim.task_id, worker_id, "BLOCKED",
                    reason_code="WorkerPresenceLost",
                )
        # Exact claim fencing prevents a stale worker from blocking a reclaimed task.
        try:
            queue.block_claim(claim, reason="Worker iteration failed: " + type(exc).__name__, worker_registration=worker_registration, worker_stale_after_seconds=worker_stale_after_seconds)
        except QueueError:
            pass
        return WorkerIteration(
            claim.task_id, worker_id, "BLOCKED", reason_code=type(exc).__name__
        )


def run_worker_loop(
    worker_id: str,
    gateway: ProviderGateway,
    queue: SQLiteTaskQueue,
    store: SQLiteRunStore,
    approvals: SQLiteApprovalLedger,
    *,
    max_iterations: int,
    should_stop: Callable[[], bool] | None = None,
    idle_sleep_seconds: float = 2.0,
    max_idle_sleep_seconds: float = 30.0,
    idle_jitter_ratio: float = 0.1,
    jitter_source: Callable[[], float] | None = None,
    sleeper: Callable[[float], None] | None = None,
    iteration_runner: Callable[..., WorkerIteration] = run_one_iteration,
    learning_ledger: SQLiteLearningLedger | None = None,
    learning_scope: str | None = None,
    lease_seconds: int = 900,
    capability_profile: WorkerCapabilityProfile | None = None,
    worker_presence_guard: Callable[[], None] | None = None,
    worker_registration=None,
    worker_stale_after_seconds: int | None = None,
) -> WorkerLoopReport:
    """Poll a shared SQLite queue for a bounded number of iterations.

    Idle polling uses capped exponential backoff. Stop is checked between
    iterations; an in-flight provider call is governed by its lease heartbeat.
    The loop never advances phases, completes tasks, or changes approvals.
    """
    import time

    if not isinstance(max_iterations, int) or isinstance(max_iterations, bool) or not 1 <= max_iterations <= 100_000:
        raise WorkerError("max_iterations must be an integer between 1 and 100000.")
    if (not isinstance(idle_sleep_seconds, (int, float)) or isinstance(idle_sleep_seconds, bool)
            or idle_sleep_seconds <= 0 or idle_sleep_seconds > 300):
        raise WorkerError("idle_sleep_seconds must be greater than zero and at most 300.")
    if (not isinstance(max_idle_sleep_seconds, (int, float)) or isinstance(max_idle_sleep_seconds, bool)
            or max_idle_sleep_seconds < idle_sleep_seconds or max_idle_sleep_seconds > 900):
        raise WorkerError("max_idle_sleep_seconds must be >= idle_sleep_seconds and <= 900.")
    if (not isinstance(idle_jitter_ratio, (int, float)) or isinstance(idle_jitter_ratio, bool)
            or not 0 <= idle_jitter_ratio <= 0.5):
        raise WorkerError("idle_jitter_ratio must be between 0 and 0.5.")
    if should_stop is not None and not callable(should_stop):
        raise WorkerError("should_stop must be callable.")
    if sleeper is None:
        sleeper = time.sleep
    if jitter_source is None:
        import random
        jitter_source = random.random
    if not callable(sleeper) or not callable(iteration_runner) or not callable(jitter_source):
        raise WorkerError("sleeper and iteration_runner must be callable.")

    executed = idle = blocked = iterations = retry_scheduled = 0
    delay = float(idle_sleep_seconds)
    stop_reason = "iteration_limit"
    for _ in range(max_iterations):
        if should_stop is not None and should_stop():
            stop_reason = "stop_requested"
            break
        iteration_kwargs = {"learning_ledger": learning_ledger, "learning_scope": learning_scope, "lease_seconds": lease_seconds}
        if capability_profile is not None:
            iteration_kwargs["capability_profile"] = capability_profile
        if worker_presence_guard is not None:
            iteration_kwargs["worker_presence_guard"] = worker_presence_guard
        if worker_registration is not None:
            iteration_kwargs["worker_registration"] = worker_registration
            iteration_kwargs["worker_stale_after_seconds"] = worker_stale_after_seconds
        result = iteration_runner(worker_id, gateway, queue, store, approvals, **iteration_kwargs)
        iterations += 1
        if result.outcome == "IDLE":
            idle += 1
            sample = jitter_source()
            if (not isinstance(sample, (int, float)) or isinstance(sample, bool)
                    or not 0 <= sample <= 1):
                raise WorkerError("jitter_source must return a number between 0 and 1.")
            multiplier = 1 + ((float(sample) * 2) - 1) * float(idle_jitter_ratio)
            sleeper(delay * multiplier)
            delay = min(float(max_idle_sleep_seconds), delay * 2)
        elif result.outcome == "PHASE_EXECUTED":
            executed += 1
            delay = float(idle_sleep_seconds)
        elif result.outcome == "BLOCKED":
            blocked += 1
            delay = float(idle_sleep_seconds)
        elif result.outcome == "RETRY_SCHEDULED":
            retry_scheduled += 1
            delay = float(idle_sleep_seconds)
        else:
            raise WorkerError("Iteration runner returned an unknown outcome.")
    return WorkerLoopReport(
        worker_id, iterations, executed, idle, blocked, stop_reason,
        retry_scheduled,
    )


def run_registered_worker_loop(
    worker_id: str,
    gateway: ProviderGateway,
    queue: SQLiteTaskQueue,
    store: SQLiteRunStore,
    approvals: SQLiteApprovalLedger,
    fleet,
    *,
    max_iterations: int,
    heartbeat_interval_seconds: float = 10.0,
    should_stop: Callable[[], bool] | None = None,
    idle_sleep_seconds: float = 2.0,
    max_idle_sleep_seconds: float = 30.0,
    sleeper: Callable[[float], None] | None = None,
    iteration_runner: Callable[..., WorkerIteration] = run_one_iteration,
    learning_ledger: SQLiteLearningLedger | None = None,
    learning_scope: str | None = None,
    lease_seconds: int = 900,
    max_active_workers: int | None = None,
    capability_profile: WorkerCapabilityProfile | None = None,
) -> WorkerLoopReport:
    """Run a bounded worker loop with durable process presence heartbeats.

    The heartbeat uses a separate SQLite connection/thread so long provider
    calls do not make a healthy process appear stale. Queue leases remain
    independent and authoritative for task ownership.
    """
    from .worker_fleet import (
        SQLiteWorkerFleet, WorkerFleetError, _FleetHeartbeatThread,
    )

    if not isinstance(queue, SQLiteTaskQueue):
        raise WorkerError("An explicit SQLiteTaskQueue is required.")
    if not isinstance(store, SQLiteRunStore):
        raise WorkerError("An explicit SQLiteRunStore is required.")
    if not isinstance(approvals, SQLiteApprovalLedger):
        raise WorkerError("An explicit SQLiteApprovalLedger is required.")
    if not isinstance(fleet, SQLiteWorkerFleet):
        raise WorkerError("An explicit SQLiteWorkerFleet is required.")

    # All worker coordination state must share one durable, file-backed SQLite database.
    # SQLite's ":memory:" and empty-filename modes create a separate database
    # per connection, even when their Path.resolve() values compare equal.
    raw_database_paths = {
        "queue": str(queue.db_path).strip(),
        "run store": str(store.db_path).strip(),
        "approval ledger": str(approvals.db_path).strip(),
        "worker fleet": str(fleet.db_path).strip(),
    }
    if any(not value or value == ":memory:" for value in raw_database_paths.values()):
        raise WorkerError(
            "Queue, run store, approval ledger, and worker fleet require one "
            "durable file-backed SQLite database; empty and :memory: paths are unsupported."
        )
    # Compare resolved paths before registering presence or starting heartbeat.
    database_paths = {
        name: Path(value).expanduser().resolve()
        for name, value in raw_database_paths.items()
    }
    if len(set(database_paths.values())) != 1:
        details = ", ".join(f"{name}={path}" for name, path in database_paths.items())
        raise WorkerError(
            "Queue, run store, approval ledger, and worker fleet must share one "
            f"SQLite database for worker coordination ({details})."
        )
    registration = None
    heartbeat = None
    try:
        registration = fleet.register(worker_id, max_active_workers=max_active_workers)
        heartbeat = _FleetHeartbeatThread(
            fleet.db_path, registration, fleet.stale_after_seconds,
            heartbeat_interval_seconds,
        )
        heartbeat.start()
        def combined_should_stop() -> bool:
            heartbeat.require_live()
            return bool(should_stop()) if should_stop is not None else False

        report = run_worker_loop(
            worker_id, gateway, queue, store, approvals,
            max_iterations=max_iterations, should_stop=combined_should_stop,
            idle_sleep_seconds=idle_sleep_seconds,
            max_idle_sleep_seconds=max_idle_sleep_seconds,
            sleeper=sleeper, iteration_runner=iteration_runner,
            learning_ledger=learning_ledger, learning_scope=learning_scope,
            lease_seconds=lease_seconds, capability_profile=capability_profile,
            worker_presence_guard=heartbeat.require_live,
            worker_registration=registration,
            worker_stale_after_seconds=fleet.stale_after_seconds,
        )
        return report
    except WorkerFleetError as exc:
        raise WorkerError("Worker fleet registration or heartbeat failed.") from exc
    finally:
        import sys
        primary_error_active = sys.exc_info()[0] is not None
        cleanup_error = None
        if heartbeat is not None:
            try:
                heartbeat.stop()
            except WorkerFleetError as exc:
                cleanup_error = exc
        if registration is not None:
            try:
                fleet.stop(registration)
            except WorkerFleetError as exc:
                # A newer process may already own this worker ID. Never let
                # an old generation stop or overwrite that replacement.
                try:
                    current = next((item for item in fleet.list_workers()
                                    if item.worker_id == registration.worker_id), None)
                except WorkerFleetError:
                    cleanup_error = cleanup_error or exc
                else:
                    if current is None or current.generation == registration.generation:
                        cleanup_error = cleanup_error or exc
        # Cleanup must not hide the exception that caused the worker to exit.
        # If the loop itself succeeded, surface an otherwise-hidden cleanup fault.
        if cleanup_error is not None and not primary_error_active:
            raise WorkerError("Worker fleet heartbeat or registration cleanup failed.") from cleanup_error
