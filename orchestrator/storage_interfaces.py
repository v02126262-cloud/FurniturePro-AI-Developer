"""Structural persistence contracts shared by local and future remote adapters.

These protocols describe behavior, not a promise that a remote backend exists.
SQLite classes remain the only implemented adapters in this repository.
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


@runtime_checkable
class FencedTaskQueueStore(Protocol):
    """Queue operations that require an immutable generation-bearing claim."""

    def claim_next_fenced(self, worker_id: str, **kwargs: Any) -> Any | None: ...
    def renew_claim(self, claim: Any, **kwargs: Any) -> Any: ...
    def assert_claim(self, claim: Any, **kwargs: Any) -> Any: ...
    def finish_claim(self, claim: Any, **kwargs: Any) -> Any: ...
    def complete_claim(self, claim: Any, **kwargs: Any) -> Any: ...
    def block_claim(self, claim: Any, **kwargs: Any) -> Any: ...


@runtime_checkable
class ApprovalStore(Protocol):
    """Append-only human decisions bound to an exact task-scope digest."""

    def require_approved(self, task_id: str, stage: Any, scope_digest: str) -> Any: ...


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
    ) -> str: ...
    def settle(
        self, reservation_id: str, input_tokens: int | None,
        output_tokens: int | None, now: datetime | None = None,
    ) -> dict: ...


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
