"""One-shot durable worker entrypoint for the human-supervised task queue.

This module claims at most one task, resumes its persisted workflow under a
generation-fenced lease, and deliberately does not advance workflow phases or
mark tasks complete. Human approval and acceptance remain separate gates.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime

from .approvals import SQLiteApprovalLedger
from .controller import ControllerError, PhaseExecution, resume_claimed_task
from .learning import SQLiteLearningLedger
from .providers import ProviderGateway
from .storage import SQLiteRunStore
from .task_queue import LeaseClaim, QueueError, QueueStatus, SQLiteTaskQueue


class WorkerError(RuntimeError):
    """Raised when a single worker iteration cannot safely proceed."""


@dataclass(frozen=True)
class WorkerIteration:
    task_id: str | None
    worker_id: str
    outcome: str
    phase_execution: PhaseExecution | None = None
    reason_code: str | None = None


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
) -> WorkerIteration:
    """Claim and execute at most one task phase; never auto-approve or complete.

    A task must already have a durable run and an exact-scope intake approval.
    A failed attempt is moved to BLOCKED with a type-only reason; a human must
    inspect and explicitly requeue it. No task text or provider response is
    copied into queue event reasons.
    """
    if not isinstance(worker_id, str) or not worker_id.strip() or len(worker_id) > 100:
        raise WorkerError("worker_id must be non-empty text within 100 characters.")
    if not isinstance(queue, SQLiteTaskQueue):
        raise WorkerError("An explicit SQLiteTaskQueue is required.")
    if not isinstance(store, SQLiteRunStore):
        raise WorkerError("An explicit SQLiteRunStore is required.")
    if not isinstance(approvals, SQLiteApprovalLedger):
        raise WorkerError("An explicit SQLiteApprovalLedger is required.")
    try:
        claim = queue.claim_next_fenced(worker_id, lease_seconds=lease_seconds, now=now)
    except QueueError as exc:
        raise WorkerError("Could not claim the next task.") from exc
    if claim is None:
        return WorkerIteration(None, worker_id, "IDLE")

    try:
        execution = resume_claimed_task(
            claim.task_id, worker_id, gateway, queue, store, approvals,
            learning_ledger, learning_scope, lease_seconds=lease_seconds,
            now=now, lease_claim=claim,
        )
        return WorkerIteration(
            claim.task_id, worker_id, "PHASE_EXECUTED", phase_execution=execution
        )
    except Exception as exc:
        # Fail closed. The exact claim prevents a stale worker from blocking a
        # task that has already been reclaimed by another worker.
        try:
            queue.block_claim(
                claim,
                reason="Worker iteration failed: " + type(exc).__name__,
            )
        except QueueError:
            # Lease may have expired/reclaimed; never overwrite the new owner's state.
            pass
        return WorkerIteration(
            claim.task_id, worker_id, "BLOCKED",
            reason_code=type(exc).__name__,
        )
