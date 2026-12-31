"""Single-file SQLite execution backend exposing the portable fenced boundary.

This facade keeps queue claims and run/artifact persistence on the same database
file. It is a local adapter only; it does not provide multi-host coordination.
"""
from __future__ import annotations

from datetime import datetime
from pathlib import Path

from .dispatcher import TaskRun
from .storage import SQLiteRunStore
from .task_queue import LeaseClaim, QueueError, QueuedTask, SQLiteTaskQueue


class SQLiteExecutionStoreError(RuntimeError):
    """Raised when the local execution backend cannot preserve its invariants."""


class SQLiteFencedExecutionStore:
    """Compose the SQLite queue and run store behind one fenced API.

    The caller never supplies a second database path to fenced persistence:
    queue and run state are bound to the same resolved file at construction.
    """

    def __init__(self, db_path: str | Path):
        if not isinstance(db_path, (str, Path)) or not str(db_path).strip():
            raise SQLiteExecutionStoreError("An explicit database file path is required.")
        raw_path = str(db_path)
        if raw_path == ":memory:":
            raise SQLiteExecutionStoreError(
                "The execution backend requires one durable file shared by independent SQLite connections."
            )
        self.db_path = str(Path(raw_path).expanduser().resolve())
        self.queue: SQLiteTaskQueue | None = None
        self.runs: SQLiteRunStore | None = None
        try:
            self.queue = SQLiteTaskQueue(self.db_path)
            self.runs = SQLiteRunStore(self.db_path)
        except Exception as exc:
            self.close()
            raise SQLiteExecutionStoreError(
                f"Could not initialize SQLite execution backend: {type(exc).__name__}"
            ) from exc

    def _require_open(self) -> tuple[SQLiteTaskQueue, SQLiteRunStore]:
        if self.queue is None or self.runs is None:
            raise SQLiteExecutionStoreError("The execution backend is closed.")
        return self.queue, self.runs

    def enqueue(self, task_id: str, data: dict, *, now: datetime | None = None) -> QueuedTask:
        queue, _ = self._require_open()
        return queue.enqueue(task_id, data, now=now)

    def get(self, task_id: str) -> QueuedTask | None:
        queue, _ = self._require_open()
        return queue.get(task_id)

    def claim_next_fenced(
        self, worker_id: str, *, lease_seconds: int = 900,
        now: datetime | None = None, capabilities=(), roles=(),
    ) -> LeaseClaim | None:
        queue, _ = self._require_open()
        return queue.claim_next_fenced(
            worker_id, lease_seconds=lease_seconds, now=now,
            capabilities=capabilities, roles=roles,
        )

    def renew_claim(
        self, claim: LeaseClaim, *, lease_seconds: int = 900,
        now: datetime | None = None,
    ) -> LeaseClaim:
        queue, _ = self._require_open()
        return queue.renew_claim(claim, lease_seconds=lease_seconds, now=now)

    def assert_claim(self, claim: LeaseClaim, *, now: datetime | None = None) -> QueuedTask:
        queue, _ = self._require_open()
        return queue.assert_claim(claim, now=now)

    def inspect_execution_ownership(self, task_id: str, worker_id: str):
        """Expose the queue's read-only, single-SQLite-snapshot ownership view.

        This is diagnostic evidence for a prospective execution backend; it is
        not a lock held across Docker calls and must not be treated as a durable
        authorization lease.
        """
        queue, _ = self._require_open()
        return queue.inspect_execution_ownership(task_id, worker_id)

    def heartbeat(
        self, claim: LeaseClaim, *, lease_seconds: int = 900,
        interval_seconds: float | None = None,
    ):
        queue, _ = self._require_open()
        if not isinstance(claim, LeaseClaim):
            raise SQLiteExecutionStoreError("A generation-bearing lease claim is required.")
        return queue.heartbeat(
            claim.task_id, claim.worker_id, lease_seconds=lease_seconds,
            interval_seconds=interval_seconds,
        )

    def persist_run(self, run: TaskRun, claim: LeaseClaim, *, now: datetime | None = None) -> None:
        _, runs = self._require_open()
        try:
            runs.save_if_claim_owned(run, self.db_path, claim, now=now)
        except Exception as exc:
            raise SQLiteExecutionStoreError(
                f"Fenced run persistence failed: {type(exc).__name__}"
            ) from exc

    def finish_claim(
        self, claim: LeaseClaim, *, blocked: bool = False,
        reason: str | None = None, now: datetime | None = None,
    ) -> QueuedTask:
        queue, _ = self._require_open()
        return queue.finish_claim(claim, blocked=blocked, reason=reason, now=now)

    def complete_claim(self, claim: LeaseClaim, *, now: datetime | None = None) -> QueuedTask:
        queue, _ = self._require_open()
        return queue.complete_claim(claim, now=now)

    def block_claim(
        self, claim: LeaseClaim, *, reason: str | None = None,
        now: datetime | None = None,
    ) -> QueuedTask:
        queue, _ = self._require_open()
        return queue.block_claim(claim, reason=reason, now=now)

    def schedule_retry(
        self, claim: LeaseClaim, *, failure_class: str,
        policy=None, now: datetime | None = None, minimum_delay_seconds: int = 0,
    ):
        queue, _ = self._require_open()
        return queue.schedule_retry(
            claim, failure_class=failure_class, policy=policy, now=now,
            minimum_delay_seconds=minimum_delay_seconds,
        )

    def schedule_provider_failure(
        self, claim: LeaseClaim, failure, *, policy=None,
        now: datetime | None = None,
    ):
        queue, _ = self._require_open()
        return queue.schedule_provider_failure(claim, failure, policy=policy, now=now)

    def load_run(self, task_id: str) -> TaskRun | None:
        _, runs = self._require_open()
        return runs.load(task_id)

    def close(self) -> None:
        if self.runs is not None:
            self.runs.close()
            self.runs = None
        if self.queue is not None:
            self.queue.close()
            self.queue = None

    def __enter__(self) -> "SQLiteFencedExecutionStore":
        self._require_open()
        return self

    def __exit__(self, exc_type, exc, traceback) -> None:
        self.close()
