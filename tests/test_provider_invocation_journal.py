"""Regression tests for the durable provider invocation identity journal."""
from __future__ import annotations

from pathlib import Path
import sqlite3
import tempfile
import unittest

from orchestrator.provider_invocation_journal import (
    ProviderInvocationJournalError,
    SQLiteProviderInvocationJournal,
)


class ProviderInvocationJournalTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.path = Path(self.temp.name) / "provider.sqlite3"
        self.journal = SQLiteProviderInvocationJournal(self.path)

    def tearDown(self):
        self.journal.close()
        self.temp.cleanup()

    def commit(self, **overrides):
        values = {
            "attempt_id": "attempt-001",
            "task_id": "task-001",
            "worker_id": "worker-a",
            "lease_generation": 7,
            "execution_id": "execution-001",
            "request_revision": "revision-3",
            "phase": "SPECIALIST_WORK",
            "provider_id": "openrouter",
            "model_id": "model-free",
            "role": "SPECIALIST_ENGINEER",
            "request_digest": "a" * 64,
        }
        values.update(overrides)
        return self.journal.commit_dispatch(**values)

    def test_dispatch_identity_is_committed_and_read_back_before_child_start(self):
        record = self.commit()
        self.assertEqual(record["attempt_id"], "attempt-001")
        self.assertEqual(record["lease_generation"], 7)
        self.assertEqual(
            [row["event_type"] for row in self.journal.list_events("attempt-001")],
            ["dispatch_committed"],
        )
        self.journal.record_event("attempt-001", "child_started")
        self.assertEqual(
            [row["event_type"] for row in self.journal.list_events("attempt-001")],
            ["dispatch_committed", "child_started"],
        )

    def test_reopening_preserves_dispatch_and_lifecycle_history(self):
        self.commit()
        self.journal.record_event("attempt-001", "child_started")
        self.journal.close()
        with SQLiteProviderInvocationJournal(self.path) as reopened:
            self.assertEqual(reopened.get_dispatch("attempt-001")["request_digest"], "a" * 64)
            self.assertEqual(len(reopened.list_events("attempt-001")), 2)

    def test_legacy_provider_usage_events_are_preserved_by_additive_initialization(self):
        connection = sqlite3.connect(self.path)
        connection.execute("""
            CREATE TABLE provider_request_events (
                event_id INTEGER PRIMARY KEY,
                attempt_id TEXT NOT NULL,
                occurred_at TEXT NOT NULL,
                provider_id TEXT NOT NULL,
                model_id TEXT NOT NULL,
                role TEXT NOT NULL,
                event_type TEXT NOT NULL
            )
        """)
        connection.execute(
            "INSERT INTO provider_request_events VALUES "
            "(1,'legacy-attempt','2026-12-01T00:00:00+00:00','offline','fixture','QA','started')"
        )
        connection.commit()
        connection.close()
        self.journal.close()
        self.journal = SQLiteProviderInvocationJournal(self.path)
        connection = sqlite3.connect(self.path)
        row = connection.execute(
            "SELECT attempt_id,event_type FROM provider_request_events WHERE event_id=1"
        ).fetchone()
        connection.close()
        self.assertEqual(row, ("legacy-attempt", "started"))
        self.assertIsNone(self.journal.get_dispatch("legacy-attempt"))

    def test_duplicate_attempt_id_with_different_identity_is_rejected(self):
        self.commit()
        with self.assertRaises(ProviderInvocationJournalError):
            self.commit(worker_id="worker-b", lease_generation=8)

    def test_invalid_identity_generation_and_digest_are_rejected_before_write(self):
        invalid = (
            {"worker_id": "../worker"},
            {"lease_generation": 0},
            {"lease_generation": True},
            {"request_digest": "not-a-digest"},
            {"request_digest": "A" * 64},
        )
        for values in invalid:
            with self.subTest(values=values):
                with self.assertRaises(ValueError):
                    self.commit(**values)
        self.assertIsNone(self.journal.get_dispatch("attempt-001"))

    def test_prompt_and_credentials_are_not_persisted(self):
        self.commit()
        with sqlite3.connect(self.path) as connection:
            rows = connection.execute(
                "SELECT name,sql FROM sqlite_master WHERE type='table'"
            ).fetchall()
            table_names = {row[0] for row in rows}
            self.assertIn("provider_invocation_dispatches", table_names)
            columns = {
                row[1] for row in connection.execute(
                    "PRAGMA table_info(provider_invocation_dispatches)"
                )
            }
        self.assertNotIn("prompt", columns)
        self.assertNotIn("api_key", columns)
        self.assertNotIn("authorization", columns)

    def test_dispatch_and_event_records_are_append_only(self):
        self.commit()
        with self.assertRaises(sqlite3.IntegrityError):
            self.journal._connection.execute(
                "UPDATE provider_invocation_dispatches SET worker_id='tampered' "
                "WHERE attempt_id='attempt-001'"
            )
        with self.assertRaises(sqlite3.IntegrityError):
            self.journal._connection.execute(
                "DELETE FROM provider_invocation_dispatches WHERE attempt_id='attempt-001'"
            )
        with self.assertRaises(sqlite3.IntegrityError):
            self.journal._connection.execute(
                "UPDATE provider_invocation_events SET event_type='child_started' "
                "WHERE attempt_id='attempt-001'"
            )
        with self.assertRaises(sqlite3.IntegrityError):
            self.journal._connection.execute(
                "DELETE FROM provider_invocation_events WHERE attempt_id='attempt-001'"
            )

    def test_only_one_terminal_event_can_be_recorded(self):
        self.commit()
        self.journal.record_event("attempt-001", "child_started")
        self.journal.record_event("attempt-001", "transport_error_unknown")
        with self.assertRaises(ValueError):
            self.journal.record_event("attempt-001", "response_received")
        self.assertEqual(
            [row["event_type"] for row in self.journal.list_events("attempt-001")],
            ["dispatch_committed", "child_started", "transport_error_unknown"],
        )

    def test_terminal_event_may_follow_commit_when_child_never_started(self):
        self.commit()
        self.journal.record_event("attempt-001", "child_exit_unknown")
        self.assertEqual(
            self.journal.list_events("attempt-001")[-1]["event_type"],
            "child_exit_unknown",
        )

    def test_child_start_is_single_assignment(self):
        self.commit()
        self.journal.record_event("attempt-001", "child_started")
        with self.assertRaises(ValueError):
            self.journal.record_event("attempt-001", "child_started")

    def test_unknown_attempt_cannot_receive_lifecycle_event(self):
        with self.assertRaises(ValueError):
            self.journal.record_event("missing-attempt", "child_started")


if __name__ == "__main__":
    unittest.main()
