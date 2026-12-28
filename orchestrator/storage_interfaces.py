"""Structural persistence contracts shared by local and future remote adapters.

These protocols describe behavior shared by local SQLite and server-backed adapters.
"""
from __future__ import annotations

from datetime import datetime
from typing import Any, Protocol, runtime_checkable

from .dispatcher import TaskRun


@runtime_checkable
class RunStore(Protocol):
    """Durable run state and immutable artifact persistence."""

    def save(self, run: TaskRun) -> None: ...
    def load(self, task_id: str) -> TaskRun | None: ...


@runtime_checkable
class TaskQueueStore(Protocol):
    """Queue operations required by a worker and its independent heartbeat."""

    def get(self, task_id: str) -> Any | None: ...
    def claim_next(self, worker_id: str, **kwargs: Any) -> Any | None: ...
    def renew_lease(
        self, task_id: str, worker_id: str, *, lease_seconds: int = 900,
        now: datetime | None = None,
    ) -> Any: ...
    def assert_lease(self, task_id: str, worker_id: str, *, now: datetime | None = None) -> Any: ...
    def heartbeat(self, task_id: str, worker_id: str, *, lease_seconds: int = 900) -> Any: ...


class ClaimIdentity(Protocol):
    """Portable fencing identity; generation must increase on every new claim."""

    task_id: str
    worker_id: str
    lease_generation: int
    lease_until: str


class QueuedTaskRecord(Protocol):
    """Minimum queue record exposed to workers without backend-specific rows."""

    task_id: str
    status: Any
    worker_id: str | None
    lease_until: str | None
    attempts: int
    lease_generation: int


@runtime_checkable
class FencedTaskQueueStore(Protocol):
    """Portable queue contract for distributed workers.

    A new claim must receive a strictly increasing generation. Renewal preserves
    that generation; reclaiming after expiry must issue a greater generation.
    Every mutating operation must reject stale generations atomically.
    """

    def get(self, task_id: str) -> QueuedTaskRecord | None: ...
    def claim_next_fenced(
        self, worker_id: str, *, lease_seconds: int = 900,
        now: datetime | None = None, capabilities: Any = (),
        roles: Any = (),
    ) -> ClaimIdentity | None: ...
    def renew_claim(
        self, claim: ClaimIdentity, *, lease_seconds: int = 900,
        now: datetime | None = None,
    ) -> ClaimIdentity: ...
    def assert_claim(
        self, claim: ClaimIdentity, *, now: datetime | None = None,
    ) -> QueuedTaskRecord: ...
    def finish_claim(
        self, claim: ClaimIdentity, *, blocked: bool = False,
        reason: str | None = None, now: datetime | None = None,
    ) -> QueuedTaskRecord: ...
    def complete_claim(
        self, claim: ClaimIdentity, *, now: datetime | None = None,
    ) -> QueuedTaskRecord: ...
    def block_claim(
        self, claim: ClaimIdentity, *, reason: str | None = None,
        now: datetime | None = None,
    ) -> QueuedTaskRecord: ...


@runtime_checkable
class ApprovalStore(Protocol):
    """Append-only human decisions bound to an exact task-scope digest."""

    def require_approved(self, task_id: str, stage: Any, scope_digest: str) -> Any: ...


@runtime_checkable
class SandboxExecutionRequestStore(Protocol):
    """Revisioned request persistence; approval remains a separate human ledger."""

    def create_revision(
        self, request_id: str, revision: int, task_id: str, scope_digest: str,
        request_json: Any, actor_id: str, *, now_epoch: int,
    ) -> Any: ...
    def link_human_approval(
        self, request_id: str, revision: int, approval_event_id: int,
        actor_id: str, scope_digest: str, *, now_epoch: int,
    ) -> Any: ...
    def transition(
        self, request_id: str, revision: int, expected_state: str,
        new_state: str, actor_id: str, *, now_epoch: int,
        reason: str | None = None,
    ) -> Any: ...
    def get(self, request_id: str, revision: int | None = None) -> Any | None: ...
    def events(self, request_id: str, revision: int) -> tuple[Any, ...]: ...


@runtime_checkable
class RequestQuotaStore(Protocol):
    """Atomic provider request-count reservation."""

    def reserve(
        self, provider_id: str, daily_limit: int, now: datetime | None = None
    ) -> int: ...


@runtime_checkable
class TokenBudgetStore(Protocol):
    """Atomic token reservation and exact settlement."""

    def configure_limit(self, provider_id: str, model_id: str, daily_limit: int,
                        now: datetime | None = None) -> None: ...
    def reserve(
        self, provider_id: str, model_id: str, daily_limit: int,
        max_tokens_per_request: int, now: datetime | None = None,
        *, attempt_id: str | None = None,
    ) -> str: ...
    def settle(
        self, reservation_id: str, input_tokens: int | None,
        output_tokens: int | None, now: datetime | None = None,
    ) -> dict: ...
    def mark_dispatch_intent(self, reservation_id: str, now: datetime | None = None) -> None: ...
    def release_not_dispatched(self, reservation_id: str, now: datetime | None = None) -> bool: ...
    def recover_not_dispatched(self, older_than: datetime) -> tuple[str, ...]: ...


@runtime_checkable
class ProviderRequestJournal(Protocol):
    """Content-free append-only provider request lifecycle and reconciliation."""

    def begin_request(self, **kwargs: Any) -> Any: ...
    def finish_request(self, **kwargs: Any) -> Any: ...
    def unresolved_requests(self) -> tuple[dict, ...]: ...
    def reconcile_request(self, **kwargs: Any) -> Any: ...


@runtime_checkable
class FreeTierRegistry(Protocol):
    """Operator-verified free-tier evidence; unknown or expired status must fail closed."""

    def require_current_free(
        self, provider_id: str, model_id: str, now: datetime | None = None
    ) -> Any: ...


@runtime_checkable
class ProviderUsageStore(Protocol):
    """Content-free provider telemetry and request lifecycle journal."""

    def record_attempt(self, **kwargs: Any) -> int: ...
    def begin_request(self, **kwargs: Any) -> str: ...
    def finish_request(self, attempt_id: str, event_type: str, **kwargs: Any) -> Any: ...


@runtime_checkable
class FencedRunStore(Protocol):
    """Portable atomic run persistence bound to an exact queue claim.

    Implementations must verify the claim generation and persist workflow plus
    artifacts in the same transaction. A stale claim must write nothing.
    """

    def save_if_claim_owned(
        self, run: TaskRun, claim: ClaimIdentity,
        *, now: datetime | None = None,
    ) -> None: ...
    def load(self, task_id: str) -> TaskRun | None: ...


@runtime_checkable
class SQLiteLeaseFencedRunStore(Protocol):
    """SQLite-only atomic fence; queue and run rows must share one database file.

    This is deliberately separate from RunStore: its database-path argument is
    an implementation detail and is not a portable distributed lease contract.
    """

    def save_if_claim_owned(
        self, run: TaskRun, queue_database: str, claim: Any,
        *, now: datetime | None = None,
    ) -> None: ...

    def save_if_lease_owned(
        self, run: TaskRun, queue_database: str, worker_id: str,
        *, now: datetime | None = None,
    ) -> None: ...


@runtime_checkable
class FencedExecutionStore(Protocol):
    """One transactional boundary for fenced queue ownership and run persistence.

    A backend implementing this contract must persist a run only while the exact
    generation-bearing claim is live. Queue claim state and run/artifact writes
    must share one transaction/session in remote implementations.
    """

    def enqueue(self, task_id: str, data: dict, *, now: datetime | None = None) -> Any: ...
    def get(self, task_id: str) -> Any | None: ...
    def claim_next_fenced(self, worker_id: str, **kwargs: Any) -> Any | None: ...
    def renew_claim(self, claim: Any, **kwargs: Any) -> Any: ...
    def assert_claim(self, claim: Any, **kwargs: Any) -> Any: ...
    def heartbeat(self, claim: Any, *, lease_seconds: int = 900, interval_seconds: float | None = None) -> Any: ...
    def persist_run(self, run: TaskRun, claim: Any, *, now: datetime | None = None) -> None: ...
    def finish_claim(self, claim: Any, **kwargs: Any) -> Any: ...
    def complete_claim(self, claim: Any, **kwargs: Any) -> Any: ...
    def block_claim(self, claim: Any, **kwargs: Any) -> Any: ...
    def schedule_retry(self, claim: Any, **kwargs: Any) -> Any: ...
    def schedule_provider_failure(self, claim: Any, failure: Any, **kwargs: Any) -> Any: ...
    def load_run(self, task_id: str) -> TaskRun | None: ...
    def close(self) -> None: ...
