"""Parent-owned coordinator for one generation-fenced task lease.

This primitive deliberately does not dispatch a child or execute task work.
It gives the parent a small, testable ownership boundary to build those stages
around. Process-slot reservations remain a separate resource lease.
"""
from __future__ import annotations

from typing import Any, Callable

from .fenced_lease_heartbeat import FencedLeaseHeartbeat
from .task_queue import LeaseClaim, QueueError


class ParentOwnedLeaseError(RuntimeError):
    """Raised when the parent cannot prove continuous ownership of a task."""


def _same_claim_identity(left: LeaseClaim, right: LeaseClaim) -> bool:
    return (
        isinstance(left, LeaseClaim)
        and isinstance(right, LeaseClaim)
        and left.task_id == right.task_id
        and left.worker_id == right.worker_id
        and left.lease_generation == right.lease_generation
    )


class ParentOwnedTaskLease:
    """Claim, heartbeat, verify, and finish one task from the parent process.

    The initial synchronous renewal is intentional: a child must not be launched
    merely because a claim was returned. The heartbeat then retains the same
    generation. Terminal transitions happen only after heartbeat shutdown has
    been confirmed and the latest claim has been checked again.
    """

    def __init__(
        self,
        queue: Any,
        worker_id: str,
        *,
        lease_seconds: int = 900,
        heartbeat_interval_seconds: float | None = None,
        capabilities=(),
        roles=(),
        heartbeat_factory: Callable[..., Any] = FencedLeaseHeartbeat,
    ) -> None:
        if not isinstance(worker_id, str) or not worker_id.strip():
            raise ParentOwnedLeaseError("A non-empty parent worker ID is required.")
        if (isinstance(lease_seconds, bool) or not isinstance(lease_seconds, int)
                or not 30 <= lease_seconds <= 86_400):
            raise ParentOwnedLeaseError("lease_seconds must be between 30 and 86400.")
        if not callable(getattr(queue, "claim_next_fenced", None)):
            raise ParentOwnedLeaseError("Queue must implement claim_next_fenced().")
        if not callable(getattr(queue, "renew_claim", None)):
            raise ParentOwnedLeaseError("Queue must implement renew_claim().")
        if not callable(getattr(queue, "assert_claim", None)):
            raise ParentOwnedLeaseError("Queue must implement assert_claim().")
        if not callable(getattr(queue, "complete_claim", None)):
            raise ParentOwnedLeaseError("Queue must implement complete_claim().")
        if not callable(getattr(queue, "block_claim", None)):
            raise ParentOwnedLeaseError("Queue must implement block_claim().")
        if not callable(heartbeat_factory):
            raise ParentOwnedLeaseError("A trusted heartbeat factory is required.")
        self.queue = queue
        self.worker_id = worker_id
        self.lease_seconds = lease_seconds
        self.heartbeat_interval_seconds = heartbeat_interval_seconds
        self.capabilities = capabilities
        self.roles = roles
        self.heartbeat_factory = heartbeat_factory
        self._claim: LeaseClaim | None = None
        self._heartbeat = None
        self._acquire_attempted = False
        self._terminal = False

    @property
    def current_claim(self) -> LeaseClaim:
        if self._claim is None:
            raise ParentOwnedLeaseError("No task lease has been acquired.")
        if self._heartbeat is not None:
            return self._heartbeat.current_claim
        return self._claim

    @property
    def acquired(self) -> bool:
        return self._claim is not None

    @property
    def cancel_event(self):
        """Expose cooperative cancellation from the parent-owned heartbeat."""
        if self._heartbeat is None:
            return None
        return getattr(self._heartbeat, "cancel_event", None)

    def acquire(self) -> LeaseClaim | None:
        """Claim at most one task and establish a live parent heartbeat."""
        if self._acquire_attempted:
            raise ParentOwnedLeaseError("A parent lease coordinator is single-use.")
        self._acquire_attempted = True
        try:
            claim = self.queue.claim_next_fenced(
                self.worker_id,
                lease_seconds=self.lease_seconds,
                capabilities=self.capabilities,
                roles=self.roles,
            )
            if claim is None:
                return None
            if not isinstance(claim, LeaseClaim):
                raise ParentOwnedLeaseError("Queue returned an invalid generation-bearing claim.")
            if claim.worker_id != self.worker_id:
                raise ParentOwnedLeaseError(
                    "Queue returned a task claim owned by a different worker."
                )
            self._claim = claim

            # Establish a fresh, confirmed lease before any child dispatch.
            renewed = self.queue.renew_claim(
                claim, lease_seconds=self.lease_seconds,
            )
            if not _same_claim_identity(claim, renewed):
                raise ParentOwnedLeaseError("Initial renewal changed the claim identity.")
            self._claim = renewed

            heartbeat = self.heartbeat_factory(
                self.queue,
                renewed,
                lease_seconds=self.lease_seconds,
                interval_seconds=self.heartbeat_interval_seconds,
            )
            # Retain the handle before start(): if initialization fails after
            # the thread is created, the failure path must still attempt join.
            self._heartbeat = heartbeat
            heartbeat.start()
            self.require_live()
            return self.current_claim
        except Exception as exc:
            self._stop_after_acquire_failure()
            if isinstance(exc, ParentOwnedLeaseError):
                raise
            raise ParentOwnedLeaseError(
                "Parent could not establish a live fenced task lease."
            ) from exc

    def _stop_after_acquire_failure(self) -> None:
        heartbeat = self._heartbeat
        self._heartbeat = None
        if heartbeat is None:
            return
        try:
            heartbeat.stop()
        except Exception:
            # The task claim is deliberately left to expire; no terminal queue
            # mutation is safe when heartbeat shutdown is uncertain.
            pass

    def require_live(self) -> LeaseClaim:
        """Check heartbeat health and authoritative queue ownership."""
        if self._terminal or self._heartbeat is None:
            raise ParentOwnedLeaseError("Parent task lease is not active.")
        try:
            self._heartbeat.require_live()
            claim = self._heartbeat.current_claim
            if not isinstance(claim, LeaseClaim) or not _same_claim_identity(
                self._claim, claim
            ):
                raise QueueError("Heartbeat claim identity changed.")
            self.queue.assert_claim(claim)
            self._claim = claim
            return claim
        except Exception as exc:
            raise ParentOwnedLeaseError(
                "Parent no longer has a verified live task lease."
            ) from exc

    def stop(self) -> LeaseClaim:
        """Stop and join the heartbeat, then recheck the still-live claim."""
        if self._terminal or self._heartbeat is None:
            raise ParentOwnedLeaseError("Parent task lease heartbeat is not active.")
        heartbeat = self._heartbeat
        try:
            heartbeat.stop()
            claim = heartbeat.current_claim
            if not isinstance(claim, LeaseClaim) or not _same_claim_identity(
                self._claim, claim
            ):
                raise QueueError("Heartbeat claim identity changed during shutdown.")
            self.queue.assert_claim(claim)
        except Exception as exc:
            self._terminal = True
            self._heartbeat = None
            raise ParentOwnedLeaseError(
                "Heartbeat shutdown or final lease verification failed; no queue transition was made."
            ) from exc
        self._claim = claim
        self._heartbeat = None
        self._terminal = True
        return claim

    def complete(self):
        """Stop heartbeat and complete only the exact latest live claim."""
        claim = self.stop()
        try:
            return self.queue.complete_claim(claim)
        except Exception as exc:
            raise ParentOwnedLeaseError(
                "The parent could not complete the exact fenced task claim."
            ) from exc

    def block(self, *, reason: str):
        """Stop heartbeat and block only the exact latest live claim."""
        if not isinstance(reason, str) or not reason.strip() or len(reason) > 1000:
            raise ParentOwnedLeaseError("A non-empty bounded block reason is required.")
        claim = self.stop()
        try:
            return self.queue.block_claim(claim, reason=reason)
        except Exception as exc:
            raise ParentOwnedLeaseError(
                "The parent could not block the exact fenced task claim."
            ) from exc

    def close(self) -> None:
        """Stop heartbeat without changing task status; the lease will expire."""
        if self._heartbeat is None:
            return
        heartbeat = self._heartbeat
        self._heartbeat = None
        try:
            heartbeat.stop()
        except Exception as exc:
            self._terminal = True
            raise ParentOwnedLeaseError(
                "Heartbeat shutdown failed; the task claim is left for expiry and recovery."
            ) from exc
        self._claim = heartbeat.current_claim
        self._terminal = True

    def __enter__(self) -> "ParentOwnedTaskLease":
        if self.acquire() is None:
            raise ParentOwnedLeaseError("No eligible task was available to claim.")
        return self

    def __exit__(self, exc_type, exc, traceback) -> None:
        if self._heartbeat is not None:
            try:
                self.close()
            except Exception as close_error:
                if exc is not None and hasattr(exc, "add_note"):
                    exc.add_note(
                        "Parent-owned lease heartbeat shutdown also failed: "
                        f"{type(close_error).__name__}"
                    )
                elif exc is None:
                    raise
