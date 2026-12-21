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
