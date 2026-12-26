"""Composite PostgreSQL queue/run store for one fenced execution boundary."""
from __future__ import annotations

from datetime import datetime
from typing import Any, Callable

from .fenced_lease_heartbeat import FencedLeaseHeartbeat
from .postgresql_fenced_run_store import PostgreSQLFencedRunStore
from .postgresql_task_queue import PostgreSQLTaskQueue


class PostgreSQLFencedExecutionStore:
    """Expose queue and run operations behind the portable execution protocol.

    Queue operations and run persistence use the same explicit connection
    factory. The run adapter independently locks the authoritative queue row
    and writes run/artifact state in that same PostgreSQL transaction.
    """

    def __init__(self, connection_factory: Callable[[], Any]):
        if not callable(connection_factory):
            raise TypeError("An explicit PostgreSQL connection factory is required.")
        self.queue = PostgreSQLTaskQueue(connection_factory)
        self.runs = PostgreSQLFencedRunStore(connection_factory)

    def enqueue(self, task_id: str, data: dict, *, now: datetime | None = None):
        return self.queue.enqueue(task_id, data, now=now)

    def get(self, task_id: str):
        return self.queue.get(task_id)

    def claim_next_fenced(self, worker_id: str, **kwargs):
        return self.queue.claim_next_fenced(worker_id, **kwargs)

    def renew_claim(self, claim, **kwargs):
        return self.queue.renew_claim(claim, **kwargs)

    def assert_claim(self, claim, **kwargs):
        return self.queue.assert_claim(claim, **kwargs)

    def heartbeat(
        self, claim, *, lease_seconds: int = 900,
        interval_seconds: float | None = None,
    ):
        return FencedLeaseHeartbeat(
            self.queue, claim, lease_seconds=lease_seconds,
            interval_seconds=interval_seconds,
        )

    def persist_run(self, run, claim, *, now: datetime | None = None) -> None:
        self.runs.save_if_claim_owned(run, claim, now=now)

    def finish_claim(self, claim, **kwargs):
        return self.queue.finish_claim(claim, **kwargs)

    def complete_claim(self, claim, **kwargs):
        return self.queue.complete_claim(claim, **kwargs)

    def block_claim(self, claim, **kwargs):
        return self.queue.block_claim(claim, **kwargs)

    def schedule_retry(self, claim, **kwargs):
        return self.queue.schedule_retry(claim, **kwargs)

    def schedule_provider_failure(self, claim, failure, **kwargs):
        return self.queue.schedule_provider_failure(claim, failure, **kwargs)

    def load_run(self, task_id: str):
        return self.runs.load(task_id)

    def close(self) -> None:
        """Adapters are stateless and own no persistent database connection."""
        return None
