"""Structural conformance checks for portable persistence adapter contracts."""
from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from orchestrator.fenced_run_store import SQLiteFencedRunStoreAdapter
from orchestrator.postgresql_fenced_run_store import PostgreSQLFencedRunStore
from orchestrator.postgresql_task_queue import PostgreSQLTaskQueue
from orchestrator.storage import SQLiteRunStore
from orchestrator.storage_interfaces import (
    FencedRunStore,
    FencedTaskQueueStore,
    SQLiteLeaseFencedRunStore,
)
from orchestrator.task_queue import SQLiteTaskQueue


class PersistenceProtocolConformanceTests(unittest.TestCase):
    def test_sqlite_and_postgresql_queues_implement_the_same_fenced_contract(self):
        postgres = PostgreSQLTaskQueue(lambda: None)
        with tempfile.TemporaryDirectory() as directory:
            sqlite = SQLiteTaskQueue(Path(directory) / "queue.sqlite3")
            try:
                self.assertIsInstance(sqlite, FencedTaskQueueStore)
                self.assertIsInstance(postgres, FencedTaskQueueStore)
            finally:
                sqlite.close()

    def test_sqlite_facade_and_postgresql_store_implement_the_same_fenced_run_contract(self):
        postgres = PostgreSQLFencedRunStore(lambda: None)
        with tempfile.TemporaryDirectory() as directory:
            database = Path(directory) / "shared.sqlite3"
            sqlite_store = SQLiteRunStore(database)
            try:
                self.assertIsInstance(sqlite_store, SQLiteLeaseFencedRunStore)
                sqlite = SQLiteFencedRunStoreAdapter(sqlite_store, database)
                self.assertIsInstance(sqlite, FencedRunStore)
                self.assertIsInstance(postgres, FencedRunStore)
            finally:
                sqlite_store.close()


if __name__ == "__main__":
    unittest.main()
