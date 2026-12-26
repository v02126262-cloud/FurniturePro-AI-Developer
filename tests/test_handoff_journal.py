import sqlite3
import tempfile
import unittest
from pathlib import Path

from orchestrator.handoff_journal import (
    HandoffJournalError, SQLiteHandoffJournal, verify_handoff_journal,
)


class SQLiteHandoffJournalTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.path = Path(self.temp.name) / "handoffs.sqlite"
        self.digest_a = "a" * 64
        self.digest_b = "b" * 64

    def tearDown(self):
        self.temp.cleanup()

    def append(self, journal, *, key="handoff-1", digest=None, at=100):
        return journal.record_handoff(
            task_id="task-1", from_agent="technical_lead",
            to_agent="specialist_engineer", phase="planning",
            artifact_digests=(digest or self.digest_a,),
            idempotency_key=key, occurred_at=at,
        )

    def test_records_a_hash_chained_handoff_without_artifact_text(self):
        with SQLiteHandoffJournal(self.path) as journal:
            self.assertTrue(self.append(journal))
            self.assertTrue(self.append(journal, key="handoff-2", digest=self.digest_b, at=101))
            events = journal.events("task-1")
        self.assertEqual(len(events), 2)
        self.assertEqual(events[0]["previous_hash"], "0" * 64)
        self.assertEqual(events[1]["previous_hash"], events[0]["event_hash"])
        with sqlite3.connect(self.path) as connection:
            columns = {row[1] for row in connection.execute(
                "PRAGMA table_info(agent_handoff_events)"
            )}
            self.assertNotIn("artifact_content", columns)
        report = verify_handoff_journal(self.path)
        self.assertTrue(report["ok"], report["issues"])
        self.assertTrue(report["read_only"])

    def test_exact_replay_is_idempotent_and_does_not_append(self):
        with SQLiteHandoffJournal(self.path) as journal:
            self.assertTrue(self.append(journal))
            self.assertFalse(self.append(journal))
            self.assertEqual(len(journal.events("task-1")), 1)

    def test_idempotency_key_conflict_fails_closed(self):
        with SQLiteHandoffJournal(self.path) as journal:
            self.append(journal)
            with self.assertRaises(HandoffJournalError):
                self.append(journal, digest=self.digest_b)

    def test_journal_survives_reopen(self):
        with SQLiteHandoffJournal(self.path) as journal:
            self.append(journal)
        with SQLiteHandoffJournal(self.path) as journal:
            self.assertEqual(len(journal.events("task-1")), 1)
        self.assertTrue(verify_handoff_journal(self.path)["ok"])

    def test_database_enforces_append_only_events(self):
        with SQLiteHandoffJournal(self.path) as journal:
            self.append(journal)
        with sqlite3.connect(self.path) as connection:
            with self.assertRaises(sqlite3.IntegrityError):
                connection.execute("UPDATE agent_handoff_events SET phase='qa'")
            with self.assertRaises(sqlite3.IntegrityError):
                connection.execute("DELETE FROM agent_handoff_events")

    def test_tampered_event_is_detected_by_hash_chain_verifier(self):
        with SQLiteHandoffJournal(self.path) as journal:
            self.append(journal)
            self.append(journal, key="handoff-2", digest=self.digest_b, at=101)
        with sqlite3.connect(self.path) as connection:
            connection.execute("DROP TRIGGER agent_handoff_events_no_update")
            connection.execute("UPDATE agent_handoff_events SET phase='qa' WHERE sequence=1")
        report = verify_handoff_journal(self.path)
        self.assertFalse(report["ok"])
        self.assertIn("event_hash_mismatch", {item["code"] for item in report["issues"]})

    def test_broken_previous_hash_link_is_detected(self):
        with SQLiteHandoffJournal(self.path) as journal:
            self.append(journal)
            self.append(journal, key="handoff-2", digest=self.digest_b, at=101)
        with sqlite3.connect(self.path) as connection:
            connection.execute("DROP TRIGGER agent_handoff_events_no_update")
            connection.execute(
                "UPDATE agent_handoff_events SET previous_hash=? WHERE sequence=2",
                ("f" * 64,),
            )
        report = verify_handoff_journal(self.path)
        self.assertFalse(report["ok"])
        self.assertIn("previous_hash_mismatch", {item["code"] for item in report["issues"]})

    def test_invalid_identity_or_artifact_reference_is_rejected(self):
        with SQLiteHandoffJournal(self.path) as journal:
            with self.assertRaises(HandoffJournalError):
                journal.record_handoff(
                    task_id="../escape", from_agent="lead", to_agent="qa",
                    phase="planning", artifact_digests=(self.digest_a,),
                    idempotency_key="key-1", occurred_at=1,
                )
            with self.assertRaises(HandoffJournalError):
                journal.record_handoff(
                    task_id="task-1", from_agent="lead", to_agent="qa",
                    phase="planning", artifact_digests=("not-a-digest",),
                    idempotency_key="key-1", occurred_at=1,
                )
            with self.assertRaises(HandoffJournalError):
                journal.record_handoff(
                    task_id="task-1", from_agent="lead", to_agent="lead",
                    phase="planning", artifact_digests=(self.digest_a,),
                    idempotency_key="key-1", occurred_at=1,
                )

    def test_missing_append_only_trigger_fails_closed(self):
        with SQLiteHandoffJournal(self.path) as journal:
            self.append(journal)
        with sqlite3.connect(self.path) as connection:
            connection.execute("DROP TRIGGER agent_handoff_events_no_delete")
        report = verify_handoff_journal(self.path)
        self.assertFalse(report["ok"])
        self.assertIn(
            "missing_append_only_trigger",
            {item["code"] for item in report["issues"]},
        )

    def test_row_limit_fails_closed(self):
        with SQLiteHandoffJournal(self.path) as journal:
            self.append(journal)
            self.append(journal, key="handoff-2", digest=self.digest_b, at=101)
        report = verify_handoff_journal(self.path, max_rows=1)
        self.assertFalse(report["ok"])
        self.assertTrue(report["truncated"])
        self.assertIn("row_limit_exceeded", {item["code"] for item in report["issues"]})

    def test_invalid_clock_and_unbounded_artifact_list_are_rejected(self):
        with SQLiteHandoffJournal(self.path) as journal:
            with self.assertRaises(HandoffJournalError):
                journal.record_handoff(
                    task_id="task-1", from_agent="lead", to_agent="qa",
                    phase="qa", artifact_digests=(self.digest_a,),
                    idempotency_key="key-1", occurred_at=True,
                )
            with self.assertRaises(HandoffJournalError):
                journal.record_handoff(
                    task_id="task-1", from_agent="lead", to_agent="qa",
                    phase="qa", artifact_digests=tuple([self.digest_a] * 41),
                    idempotency_key="key-1", occurred_at=1,
                )

    def test_missing_database_and_invalid_limit_fail_closed(self):
        with self.assertRaises(FileNotFoundError):
            verify_handoff_journal(self.path)
        self.path.touch()
        with self.assertRaises(HandoffJournalError):
            verify_handoff_journal(self.path, max_rows=0)


if __name__ == "__main__":
    unittest.main()
