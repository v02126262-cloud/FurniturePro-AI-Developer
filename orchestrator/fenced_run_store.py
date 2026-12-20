"""Portable fenced run-store facade over the same-file SQLite transaction.

The facade intentionally does not open or own database connections. A future
PostgreSQL adapter can implement the same FencedRunStore protocol while locking
the queue row and persisting run/artifact state in one server transaction.
"""
from __future__ import annotations

from datetime import datetime
from pathlib import Path

from .dispatcher import TaskRun
from .storage_interfaces import ClaimIdentity, SQLiteLeaseFencedRunStore


class SQLiteFencedRunStoreAdapter:
    """Bind the SQLite-only queue database argument to the portable protocol."""

    def __init__(
        self,
        run_store: SQLiteLeaseFencedRunStore,
        queue_database: str | Path,
    ) -> None:
        if not isinstance(run_store, SQLiteLeaseFencedRunStore):
            raise TypeError("run_store must implement SQLiteLeaseFencedRunStore.")
        if not isinstance(queue_database, (str, Path)) or not str(queue_database).strip():
            raise ValueError("An explicit queue database path is required.")
        run_path = Path(run_store.db_path).expanduser().resolve()
        queue_path = Path(queue_database).expanduser().resolve()
        if run_path != queue_path:
            raise ValueError("SQLite fenced run persistence requires one shared database file.")
        self._run_store = run_store
        self._queue_database = str(queue_database)

    def save_if_claim_owned(
        self,
        run: TaskRun,
        claim: ClaimIdentity,
        *,
        now: datetime | None = None,
    ) -> None:
        """Atomically verify the exact SQLite claim and persist the run."""
        self._run_store.save_if_claim_owned(
            run, self._queue_database, claim, now=now,
        )

    def load(self, task_id: str) -> TaskRun | None:
        """Load a run through the underlying SQLite run-store contract."""
        return self._run_store.load(task_id)
