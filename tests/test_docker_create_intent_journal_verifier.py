import sqlite3
import tempfile
import unittest
from pathlib import Path

from orchestrator.docker_create_intent_journal import SQLiteDockerCreateIntentJournal
from orchestrator.docker_create_intent_journal_verifier import verify_docker_create_intent_journal


class DockerCreateIntentJournalVerifierTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.path = Path(self.temp.name) / "create-intent.sqlite"

    def tearDown(self):
        self.temp.cleanup()

    def test_valid_pending_ambiguous_and_bound_histories_pass(self):
        with SQLiteDockerCreateIntentJournal(self.path) as journal:
            journal.begin_create("pending", "daemon-A", 1, now_epoch=100)
            journal.begin_create("ambiguous", "daemon-A", 1, now_epoch=110)
            journal.mark_ambiguous(
                "ambiguous", "daemon-A", 1, now_epoch=111,
                reason="create response lost",
            )
            journal.begin_create("bound", "daemon-A", 1, now_epoch=120)
            journal.mark_ambiguous(
                "bound", "daemon-A", 1, now_epoch=121,
                reason="create response lost",
            )
            journal.bind_container(
                "bound", "daemon-A", 1, "a" * 64, now_epoch=122,
                evidence="daemon_label_reconciliation",
            )
        report = verify_docker_create_intent_journal(self.path)
        self.assertTrue(report["ok"], report["issues"])
        self.assertTrue(report["read_only"])
        self.assertEqual(report["intent_count"], 3)
        self.assertEqual(report["event_count"], 6)
        self.assertEqual(report["issues"], [])

    def test_verification_does_not_mutate_journal(self):
        with SQLiteDockerCreateIntentJournal(self.path) as journal:
            journal.begin_create("exec-a", "daemon-A", 1, now_epoch=100)
            before = journal.events("exec-a")
        report = verify_docker_create_intent_journal(self.path)
        self.assertTrue(report["ok"], report["issues"])
        with SQLiteDockerCreateIntentJournal(self.path) as journal:
            self.assertEqual(before, journal.events("exec-a"))

    def test_projection_state_mismatch_is_reported(self):
        with SQLiteDockerCreateIntentJournal(self.path) as journal:
            journal.begin_create("exec-a", "daemon-A", 1, now_epoch=100)
        with sqlite3.connect(self.path) as connection:
            connection.execute(
                "UPDATE docker_create_intents SET state='bound',container_id=? WHERE execution_id=?",
                ("a" * 64, "exec-a"),
            )
        report = verify_docker_create_intent_journal(self.path)
        self.assertFalse(report["ok"])
        self.assertIn("projection_state_mismatch", {item["code"] for item in report["issues"]})

    def test_malformed_event_payload_is_reported(self):
        with SQLiteDockerCreateIntentJournal(self.path) as journal:
            journal.begin_create("exec-a", "daemon-A", 1, now_epoch=100)
        with sqlite3.connect(self.path) as connection:
            connection.execute("DROP TRIGGER docker_create_intent_events_no_update")
            connection.execute(
                "UPDATE docker_create_intent_events SET payload_json='not-json'"
            )
        report = verify_docker_create_intent_journal(self.path)
        self.assertFalse(report["ok"])
        self.assertIn("invalid_payload_json", {item["code"] for item in report["issues"]})

    def test_event_key_tampering_is_reported(self):
        with SQLiteDockerCreateIntentJournal(self.path) as journal:
            journal.begin_create("exec-a", "daemon-A", 1, now_epoch=100)
        with sqlite3.connect(self.path) as connection:
            connection.execute("DROP TRIGGER docker_create_intent_events_no_update")
            connection.execute(
                "UPDATE docker_create_intent_events SET event_key=?",
                ("f" * 64,),
            )
        report = verify_docker_create_intent_journal(self.path)
        self.assertFalse(report["ok"])
        self.assertIn("event_key_mismatch", {item["code"] for item in report["issues"]})

    def test_orphan_event_is_reported(self):
        with SQLiteDockerCreateIntentJournal(self.path):
            pass
        with sqlite3.connect(self.path) as connection:
            connection.execute(
                """INSERT INTO docker_create_intent_events
                   (event_key,execution_id,daemon_id,generation,event_type,payload_json,occurred_at)
                   VALUES(?,?,?,?,?,?,?)""",
                ("b" * 64, "orphan", "daemon-A", 1, "create_intent",
                 '{"generation":1}', 100),
            )
        report = verify_docker_create_intent_journal(self.path)
        self.assertFalse(report["ok"])
        self.assertIn("orphan_event", {item["code"] for item in report["issues"]})

    def test_event_timestamp_regression_is_reported(self):
        with SQLiteDockerCreateIntentJournal(self.path) as journal:
            journal.begin_create("exec-a", "daemon-A", 1, now_epoch=100)
            journal.mark_ambiguous(
                "exec-a", "daemon-A", 1, now_epoch=110, reason="lost response",
            )
        with sqlite3.connect(self.path) as connection:
            connection.execute("DROP TRIGGER docker_create_intent_events_no_update")
            connection.execute(
                "UPDATE docker_create_intent_events SET occurred_at=90 "
                "WHERE event_type='create_ambiguous'"
            )
        report = verify_docker_create_intent_journal(self.path)
        self.assertFalse(report["ok"])
        self.assertIn("event_timestamp_regression", {item["code"] for item in report["issues"]})

    def test_unknown_ambiguity_payload_fields_are_rejected(self):
        with SQLiteDockerCreateIntentJournal(self.path) as journal:
            journal.begin_create("exec-a", "daemon-A", 1, now_epoch=100)
            journal.mark_ambiguous(
                "exec-a", "daemon-A", 1, now_epoch=110, reason="lost response",
            )
        with sqlite3.connect(self.path) as connection:
            connection.execute("DROP TRIGGER docker_create_intent_events_no_update")
            connection.execute(
                "UPDATE docker_create_intent_events SET payload_json=? "
                "WHERE event_type='create_ambiguous'",
                ('{"reason":"lost response","unreviewed":"extra"}',),
            )
        report = verify_docker_create_intent_journal(self.path)
        self.assertFalse(report["ok"])
        self.assertIn("invalid_ambiguity_payload", {item["code"] for item in report["issues"]})

    def test_row_limit_fails_closed(self):
        with SQLiteDockerCreateIntentJournal(self.path) as journal:
            journal.begin_create("exec-a", "daemon-A", 1, now_epoch=100)
        report = verify_docker_create_intent_journal(self.path, max_rows=1)
        self.assertFalse(report["ok"])
        self.assertTrue(report["truncated"])
        self.assertIn("row_limit_exceeded", {item["code"] for item in report["issues"]})

    def test_missing_file_and_invalid_limit_are_rejected(self):
        with self.assertRaises(FileNotFoundError):
            verify_docker_create_intent_journal(self.path)
        self.path.touch()
        with self.assertRaises(ValueError):
            verify_docker_create_intent_journal(self.path, max_rows=0)


if __name__ == "__main__":
    unittest.main()
