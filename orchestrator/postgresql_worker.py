"""Bounded PostgreSQL worker iteration with fail-closed recovery gates."""
from __future__ import annotations

from functools import partial
from datetime import datetime
from typing import Any, Callable

from .controller import PhaseExecution, resume_claimed_task, verify_task_handoff_coverage
from .handoff_journal import HandoffJournalError
from .postgresql_approvals import PostgreSQLApprovalLedger
from .postgresql_fenced_run_store import PostgreSQLFencedRunStore
from .postgresql_handoff_journal import PostgreSQLHandoffJournal
from .postgresql_task_queue import PostgreSQLTaskQueue
from .postgresql_task_resume import inspect_postgresql_task_resume_state
from .parent_owned_provider_gateway import ParentOwnedProviderGateway
from .parent_owned_provider_invocation import ParentOwnedProviderInvocationService
from .parent_owned_task_lease import ParentOwnedLeaseError, ParentOwnedTaskLease
from .providers import ProviderFailure, ProviderGateway
from .storage_interfaces import FreeTierRegistry, ProviderUsageStore, RequestQuotaStore, TokenBudgetStore
from .task_queue import QueueError
from .worker import WorkerError, WorkerIteration, WorkerLoopReport, run_worker_loop
from .worker_capabilities import WorkerCapabilityProfile


def run_one_postgresql_iteration(
    worker_id: str,
    gateway: ProviderGateway,
    queue: PostgreSQLTaskQueue,
    store: PostgreSQLFencedRunStore,
    approvals: PostgreSQLApprovalLedger,
    *,
    connection_factory: Callable[[], Any],
    learning_ledger=None,
    learning_scope: str | None = None,
    lease_seconds: int = 900,
    now: datetime | None = None,
    capability_profile: WorkerCapabilityProfile | None = None,
) -> WorkerIteration:
    """Claim and execute at most one PostgreSQL-backed task phase.

    The provider journal and handoff journal are inspected before claiming and
    again after claiming. A task with uncertain provider outcome is blocked
    without making another provider call. This function never auto-approves,
    advances phases, or completes a task.
    """
    if not isinstance(worker_id, str) or not worker_id.strip() or len(worker_id) > 100:
        raise WorkerError("worker_id must be non-empty text within 100 characters.")
    if not isinstance(queue, PostgreSQLTaskQueue):
        raise WorkerError("An explicit PostgreSQLTaskQueue is required.")
    if not isinstance(store, PostgreSQLFencedRunStore):
        raise WorkerError("An explicit PostgreSQLFencedRunStore is required.")
    if not isinstance(approvals, PostgreSQLApprovalLedger):
        raise WorkerError("An explicit PostgreSQLApprovalLedger is required.")
    if not callable(connection_factory):
        raise WorkerError("An explicit PostgreSQL connection factory is required.")
    if (getattr(queue, "_connection_factory", None) is not connection_factory
            or getattr(store, "_connection_factory", None) is not connection_factory
            or getattr(approvals, "_connection_factory", None) is not connection_factory):
        raise WorkerError("Queue, run store, approvals, and recovery inspection must use the same connection factory.")
    if learning_ledger is not None or learning_scope is not None:
        raise WorkerError("The PostgreSQL worker does not accept the SQLite-only learning ledger.")
    if capability_profile is not None and (
        not isinstance(capability_profile, WorkerCapabilityProfile)
        or capability_profile.worker_id != worker_id
    ):
        raise WorkerError("capability_profile must belong to this worker.")
    if not isinstance(getattr(gateway, "usage_ledger", None), RequestQuotaStore):
        raise WorkerError("A shared PostgreSQL daily request-quota store is required before task claim.")
    if not isinstance(getattr(gateway, "telemetry_ledger", None), ProviderUsageStore):
        raise WorkerError("A durable PostgreSQL provider request journal is required before task claim.")

    required_ledgers = (
        gateway.usage_ledger, gateway.telemetry_ledger,
    )
    if any(
        getattr(ledger, "_connection_factory", None) is not connection_factory
        for ledger in required_ledgers
    ):
        raise WorkerError("Provider quota and telemetry must share the worker PostgreSQL database.")
    if gateway.config.max_tokens_per_day is not None:
        token_ledger = getattr(gateway, "token_usage_ledger", None)
        if (not isinstance(token_ledger, TokenBudgetStore)
                or getattr(token_ledger, "_connection_factory", None) is not connection_factory):
            raise WorkerError("Configured token budgets require the same PostgreSQL database as the worker.")
    free_tier_registry = getattr(gateway, "free_tier_registry", None)
    if free_tier_registry is not None and (
        not isinstance(free_tier_registry, FreeTierRegistry)
        or getattr(free_tier_registry, "_connection_factory", None) is not connection_factory
    ):
        raise WorkerError("Free-tier verification must use the same PostgreSQL database as the worker.")

    journal = PostgreSQLHandoffJournal(connection_factory)
    try:
        handoff_report = journal.verify()
        if not handoff_report.get("ok"):
            raise WorkerError("PostgreSQL handoff journal integrity check failed; no task was claimed.")
        provider_report = inspect_postgresql_task_resume_state(connection_factory)
        if not provider_report.get("ok"):
            raise WorkerError(
                "PostgreSQL provider recovery inspection failed closed: "
                + repr(provider_report.get("issues", ()))
                + "; no task was claimed."
            )

        try:
            claim = queue.claim_next_fenced(
                worker_id, lease_seconds=lease_seconds, now=now,
                capabilities=capability_profile.capabilities if capability_profile else (),
                roles=capability_profile.roles if capability_profile else (),
            )
        except QueueError as exc:
            raise WorkerError("Could not claim the next PostgreSQL task.") from exc
        if claim is None:
            return WorkerIteration(None, worker_id, "IDLE")

        # Re-read both append-only journals after the atomic claim to close
        # the inspection/claim race before any provider call.
        try:
            handoff_report = journal.verify()
            provider_report = inspect_postgresql_task_resume_state(connection_factory)
        except Exception:
            handoff_report = {"ok": False}
            provider_report = {"ok": False}
        if not handoff_report.get("ok") or not provider_report.get("ok"):
            try:
                queue.block_claim(claim, reason="PostgreSQL recovery journal verification failed.")
            except QueueError:
                pass
            return WorkerIteration(
                claim.task_id, worker_id, "BLOCKED",
                reason_code="PostgreSQLRecoveryIntegrityFailure",
            )

        try:
            saved = store.load(claim.task_id)
        except Exception:
            try:
                queue.block_claim(claim, reason="Saved workflow could not be inspected safely.")
            except QueueError:
                pass
            return WorkerIteration(
                claim.task_id, worker_id, "BLOCKED",
                reason_code="SavedWorkflowInspectionFailure",
            )
        if saved is None:
            try:
                queue.block_claim(claim, reason="No saved workflow exists for the queued task.")
            except QueueError:
                pass
            return WorkerIteration(
                claim.task_id, worker_id, "BLOCKED",
                reason_code="SavedWorkflowMissing",
            )
        handoff_coverage = verify_task_handoff_coverage(saved, journal)
        if not handoff_coverage.get("ok"):
            try:
                queue.block_claim(
                    claim,
                    reason="Historical saved artifacts do not have matching durable handoff evidence.",
                )
            except QueueError:
                pass
            return WorkerIteration(
                claim.task_id, worker_id, "BLOCKED",
                reason_code="HandoffJournalCoverageFailure",
            )

        task_report = inspect_postgresql_task_resume_state(
            connection_factory, task_id=claim.task_id, run=saved,
        )
        if (not task_report.get("ok")
                or task_report.get("provider_safety") == "manual_reconciliation_required"):
            try:
                queue.block_claim(
                    claim,
                    reason="Provider outcome requires manual reconciliation; no duplicate request was sent.",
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
                lease_seconds=lease_seconds, now=now, lease_claim=claim,
                handoff_journal=journal,
            )
            return WorkerIteration(
                claim.task_id, worker_id, "PHASE_EXECUTED",
                phase_execution=execution,
            )
        except ProviderFailure as exc:
            try:
                decision = queue.schedule_provider_failure(claim, exc)
            except QueueError:
                try:
                    queue.block_claim(claim, reason="Provider failure scheduling failed.")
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
            try:
                queue.block_claim(
                    claim, reason="PostgreSQL worker iteration failed: " + type(exc).__name__,
                )
            except QueueError:
                pass
            return WorkerIteration(
                claim.task_id, worker_id, "BLOCKED",
                reason_code=type(exc).__name__,
            )
    except HandoffJournalError as exc:
        raise WorkerError("PostgreSQL handoff journal could not be verified.") from exc
    finally:
        journal.close()



def run_one_parent_owned_postgresql_iteration(
    worker_id: str,
    gateway: ParentOwnedProviderGateway,
    queue: PostgreSQLTaskQueue,
    store: PostgreSQLFencedRunStore,
    approvals: PostgreSQLApprovalLedger,
    *,
    connection_factory: Callable[[], Any],
    lease_seconds: int = 900,
    capability_profile: WorkerCapabilityProfile | None = None,
) -> WorkerIteration:
    """Claim and execute one PostgreSQL phase while the parent owns the task lease.

    Unlike the existing child-owned PostgreSQL iteration, this path has no
    legacy provider usage/telemetry ledgers and never delegates queue ownership
    to a worker child. The parent owns recovery inspection, claim, heartbeat,
    controller execution, fenced persistence, and provider-failure classification.
    The gateway's one-shot provider child receives only the bounded invocation.
    """
    if not isinstance(worker_id, str) or not worker_id.strip() or len(worker_id) > 100:
        raise WorkerError("worker_id must be non-empty text within 100 characters.")
    if not isinstance(queue, PostgreSQLTaskQueue):
        raise WorkerError("An explicit PostgreSQLTaskQueue is required.")
    if not isinstance(store, PostgreSQLFencedRunStore):
        raise WorkerError("An explicit PostgreSQLFencedRunStore is required.")
    if not isinstance(approvals, PostgreSQLApprovalLedger):
        raise WorkerError("An explicit PostgreSQLApprovalLedger is required.")
    if not callable(connection_factory):
        raise WorkerError("An explicit PostgreSQL connection factory is required.")
    if any(
        getattr(item, "_connection_factory", None) is not connection_factory
        for item in (queue, store, approvals)
    ):
        raise WorkerError(
            "Queue, run store, approvals, and recovery inspection must share one PostgreSQL connection factory."
        )
    if not isinstance(gateway, ParentOwnedProviderGateway):
        raise WorkerError("An explicit ParentOwnedProviderGateway is required.")
    service = gateway.invocation_service
    if not isinstance(service, ParentOwnedProviderInvocationService):
        raise WorkerError("A trusted parent-owned provider invocation service is required.")
    coordinator = service.coordinator
    if getattr(coordinator, "_connection_factory", None) is not connection_factory:
        raise WorkerError(
            "Provider-attempt accounting must use the same PostgreSQL connection factory as the task queue."
        )
    if not callable(getattr(gateway, "generate", None)):
        raise WorkerError("The parent-owned provider gateway must expose generate().")
    if capability_profile is not None and (
        not isinstance(capability_profile, WorkerCapabilityProfile)
        or capability_profile.worker_id != worker_id
    ):
        raise WorkerError("capability_profile must belong to this worker.")

    journal = PostgreSQLHandoffJournal(connection_factory)
    lease: ParentOwnedTaskLease | None = None
    task_id: str | None = None

    def blocked(reason_code: str, reason: str) -> WorkerIteration:
        assert lease is not None
        try:
            lease.block(reason=reason)
        except ParentOwnedLeaseError:
            return WorkerIteration(
                task_id, worker_id, "BLOCKED",
                reason_code="ParentOwnedLeaseLost",
            )
        return WorkerIteration(
            task_id, worker_id, "BLOCKED", reason_code=reason_code,
        )

    try:
        # Read-only recovery gates run before the parent claims any task.
        try:
            handoff_report = journal.verify()
            if not handoff_report.get("ok"):
                raise WorkerError(
                    "PostgreSQL handoff journal integrity check failed; no task was claimed."
                )
            provider_report = inspect_postgresql_task_resume_state(connection_factory)
            if not provider_report.get("ok"):
                raise WorkerError(
                    "PostgreSQL provider recovery inspection failed closed: "
                    + repr(provider_report.get("issues", ()))
                    + "; no task was claimed."
                )
        except HandoffJournalError as exc:
            raise WorkerError(
                "PostgreSQL handoff journal could not be verified; no task was claimed."
            ) from exc

        lease = ParentOwnedTaskLease(
            queue,
            worker_id,
            lease_seconds=lease_seconds,
            capabilities=capability_profile.capabilities if capability_profile else (),
            roles=capability_profile.roles if capability_profile else (),
        )
        try:
            claim = lease.acquire()
        except ParentOwnedLeaseError as exc:
            raise WorkerError(
                "The parent could not establish a live PostgreSQL task lease; provider work was not started."
            ) from exc
        if claim is None:
            return WorkerIteration(None, worker_id, "IDLE")
        task_id = claim.task_id

        # Close the inspection/claim race while the parent heartbeat is live.
        try:
            handoff_report = journal.verify()
            provider_report = inspect_postgresql_task_resume_state(connection_factory)
        except Exception:
            handoff_report = {"ok": False}
            provider_report = {"ok": False}
        if not handoff_report.get("ok") or not provider_report.get("ok"):
            return blocked(
                "PostgreSQLRecoveryIntegrityFailure",
                "PostgreSQL recovery journal verification failed after parent claim.",
            )

        try:
            saved = store.load(task_id)
        except Exception:
            return blocked(
                "SavedWorkflowInspectionFailure",
                "Saved workflow could not be inspected safely.",
            )
        if saved is None:
            return blocked(
                "SavedWorkflowMissing",
                "No saved workflow exists for the queued task.",
            )
        handoff_coverage = verify_task_handoff_coverage(saved, journal)
        if not handoff_coverage.get("ok"):
            return blocked(
                "HandoffJournalCoverageFailure",
                "Historical saved artifacts lack matching durable handoff evidence.",
            )

        task_report = inspect_postgresql_task_resume_state(
            connection_factory, task_id=task_id, run=saved,
        )
        if (
            not task_report.get("ok")
            or task_report.get("provider_safety") == "manual_reconciliation_required"
        ):
            return blocked(
                "ProviderReconciliationRequired",
                "Provider outcome requires manual reconciliation; no duplicate request was sent.",
            )

        try:
            execution = resume_claimed_task(
                task_id, worker_id, gateway, queue, store, approvals,
                lease_seconds=lease_seconds,
                lease_claim=lease.current_claim,
                parent_lease=lease,
                handoff_journal=journal,
            )
        except ProviderFailure as exc:
            # Stop and verify the parent heartbeat before any retry/block
            # decision. Ambiguous outcomes are classified as blocked by the
            # queue policy; they are never automatically retried.
            try:
                latest_claim = lease.stop()
            except ParentOwnedLeaseError:
                return WorkerIteration(
                    task_id, worker_id, "BLOCKED",
                    reason_code="ParentOwnedLeaseLost",
                )
            try:
                decision = queue.schedule_provider_failure(latest_claim, exc)
            except QueueError:
                try:
                    queue.block_claim(
                        latest_claim,
                        reason="Parent-owned provider failure could not be classified safely.",
                    )
                except QueueError:
                    pass
                return WorkerIteration(
                    task_id, worker_id, "BLOCKED",
                    reason_code="ProviderFailureSchedulingError",
                )
            if decision.action == "retry_recommended":
                return WorkerIteration(
                    task_id, worker_id, "RETRY_SCHEDULED",
                    reason_code=decision.reason,
                )
            return WorkerIteration(
                task_id, worker_id, "BLOCKED",
                reason_code=decision.reason,
            )
        except Exception as exc:
            return blocked(
                type(exc).__name__,
                "Parent-owned PostgreSQL worker iteration failed: " + type(exc).__name__,
            )

        # A phase is not a terminal task decision. Stop the heartbeat and
        # leave the generation-fenced claim for the approval/phase workflow.
        try:
            lease.close()
        except ParentOwnedLeaseError:
            return WorkerIteration(
                task_id, worker_id, "BLOCKED",
                reason_code="ParentOwnedLeaseShutdownFailure",
            )
        return WorkerIteration(
            task_id, worker_id, "PHASE_EXECUTED",
            phase_execution=execution,
        )
    finally:
        if lease is not None:
            try:
                lease.close()
            except ParentOwnedLeaseError:
                # The claim is left to expire; no unfenced queue mutation is safe.
                pass
        journal.close()


def run_parent_owned_postgresql_worker_loop(
    worker_id: str,
    gateway: ParentOwnedProviderGateway,
    queue: PostgreSQLTaskQueue,
    store: PostgreSQLFencedRunStore,
    approvals: PostgreSQLApprovalLedger,
    *,
    connection_factory: Callable[[], Any],
    max_iterations: int,
    should_stop: Callable[[], bool] | None = None,
    idle_sleep_seconds: float = 1.0,
    max_idle_sleep_seconds: float = 8.0,
    idle_jitter_ratio: float = 0.1,
    jitter_source: Callable[[], float] | None = None,
    sleeper: Callable[[float], None] | None = None,
    lease_seconds: int = 900,
    capability_profile: WorkerCapabilityProfile | None = None,
) -> WorkerLoopReport:
    """Run bounded PostgreSQL iterations in the parent process.

    Unlike run_postgresql_worker_loop, this loop calls the parent-owned
    iteration directly. The parent owns each queue lease and heartbeat; the
    gateway launches only the one-shot provider invocation child. This API is
    intentionally separate from the legacy whole-worker child runtime.
    """
    import random
    import time

    if (not isinstance(max_iterations, int) or isinstance(max_iterations, bool)
            or not 1 <= max_iterations <= 100_000):
        raise WorkerError("max_iterations must be an integer between 1 and 100000.")
    if (not isinstance(idle_sleep_seconds, (int, float)) or isinstance(idle_sleep_seconds, bool)
            or not 0 < idle_sleep_seconds <= 300):
        raise WorkerError("idle_sleep_seconds must be greater than zero and at most 300.")
    if (not isinstance(max_idle_sleep_seconds, (int, float))
            or isinstance(max_idle_sleep_seconds, bool)
            or not idle_sleep_seconds <= max_idle_sleep_seconds <= 900):
        raise WorkerError("max_idle_sleep_seconds must be >= idle_sleep_seconds and <= 900.")
    if (not isinstance(idle_jitter_ratio, (int, float))
            or isinstance(idle_jitter_ratio, bool)
            or not 0 <= idle_jitter_ratio <= 0.5):
        raise WorkerError("idle_jitter_ratio must be between 0 and 0.5.")
    if should_stop is not None and not callable(should_stop):
        raise WorkerError("should_stop must be callable.")
    if sleeper is None:
        sleeper = time.sleep
    if jitter_source is None:
        jitter_source = random.random
    if not callable(sleeper) or not callable(jitter_source):
        raise WorkerError("sleeper and jitter_source must be callable.")

    executed = idle = blocked = iterations = retry_scheduled = 0
    delay = float(idle_sleep_seconds)
    stop_reason = "iteration_limit"
    for _ in range(max_iterations):
        if should_stop is not None:
            requested = should_stop()
            if not isinstance(requested, bool):
                raise WorkerError("should_stop must return a boolean.")
            if requested:
                stop_reason = "stop_requested"
                break

        result = run_one_parent_owned_postgresql_iteration(
            worker_id, gateway, queue, store, approvals,
            connection_factory=connection_factory,
            lease_seconds=lease_seconds,
            capability_profile=capability_profile,
        )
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
            raise WorkerError("Parent-owned iteration returned an unknown outcome.")

    return WorkerLoopReport(
        worker_id, iterations, executed, idle, blocked, stop_reason,
        retry_scheduled,
    )

def run_postgresql_worker_loop(
    worker_id: str,
    gateway: ProviderGateway,
    queue: PostgreSQLTaskQueue,
    store: PostgreSQLFencedRunStore,
    approvals: PostgreSQLApprovalLedger,
    *,
    connection_factory: Callable[[], Any],
    **kwargs,
) -> WorkerLoopReport:
    """Run the existing bounded polling policy with the PostgreSQL iteration."""
    runner = partial(
        run_one_postgresql_iteration,
        connection_factory=connection_factory,
    )
    return run_worker_loop(
        worker_id, gateway, queue, store, approvals,
        iteration_runner=runner, **kwargs,
    )
