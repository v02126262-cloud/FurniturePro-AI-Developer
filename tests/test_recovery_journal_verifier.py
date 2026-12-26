import sqlite3
import tempfile
import unittest
from unittest.mock import patch
from pathlib import Path

from orchestrator.execution_recovery_journal import (
    RecoveryJournalError, SQLiteDockerRecoveryJournal,
)
from orchestrator.recovery_journal_verifier import verify_recovery_journal


class RecoveryJournalVerifierTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.path = Path(self.temp.name) / "journal.sqlite"

    def tearDown(self):
        self.temp.cleanup()

    def test_valid_active_and_terminal_history_passes(self):
        with SQLiteDockerRecoveryJournal(self.path) as journal:
            claim = journal.claim("exec-a", "a" * 64, "worker-a", now_epoch=100)
            journal.record(
                claim, "candidate_recorded", payload={"candidate": True}, now_epoch=101,
            )
            journal.finish(claim, outcome="completed", now_epoch=102)
        report = verify_recovery_journal(self.path)
        self.assertTrue(report["ok"])
        self.assertTrue(report["read_only"])
        self.assertEqual(report["execution_count"], 1)
        self.assertEqual(report["event_count"], 3)
        self.assertEqual(report["issues"], [])

    def test_integrity_and_journal_reads_share_one_snapshot(self):
        with SQLiteDockerRecoveryJournal(self.path) as journal:
            journal.claim("exec-a", "a" * 64, "worker-a", now_epoch=100)

        statements = []
        real_connect = sqlite3.connect

        def traced_connect(*args, **kwargs):
            connection = real_connect(*args, **kwargs)
            connection.set_trace_callback(
                lambda statement: statements.append(statement.strip().upper())
            )
            return connection

        with patch(
            "orchestrator.recovery_journal_verifier.sqlite3.connect",
            side_effect=traced_connect,
        ):
            report = verify_recovery_journal(self.path)

        self.assertTrue(report["ok"], report["issues"])
        begin_index = statements.index("BEGIN")
        integrity_index = statements.index("PRAGMA INTEGRITY_CHECK")
        self.assertLess(begin_index, integrity_index)
        self.assertIn(
            "SELECT COUNT(*) FROM DOCKER_RECOVERY_EXECUTIONS",
            statements[begin_index + 1:],
        )
        self.assertIn(
            "SELECT * FROM DOCKER_RECOVERY_EVENTS ORDER BY EVENT_ID",
            statements[begin_index + 1:],
        )

    def test_expired_generation_history_passes(self):
        with SQLiteDockerRecoveryJournal(self.path) as journal:
            journal.claim("exec-a", "a" * 64, "worker-a", now_epoch=100, lease_seconds=30)
            claim = journal.claim(
                "exec-a", "a" * 64, "worker-b", now_epoch=130, lease_seconds=30,
            )
            journal.finish(claim, outcome="blocked", now_epoch=131)
        report = verify_recovery_journal(self.path)
        self.assertTrue(report["ok"], report["issues"])

    def test_missing_current_reservation_is_reported(self):
        with SQLiteDockerRecoveryJournal(self.path):
            pass
        with sqlite3.connect(self.path) as connection:
            connection.execute(
                "INSERT INTO docker_recovery_executions "
                "(execution_id,container_id,status,worker_id,lease_until,generation,updated_at) "
                "VALUES(?,?,?,?,?,?,?)",
                ("exec-missing", "a" * 64, "reserved", "worker-a", 200, 1, 100),
            )
        report = verify_recovery_journal(self.path)
        self.assertFalse(report["ok"])
        self.assertIn("missing_or_duplicate_current_reservation", {x["code"] for x in report["issues"]})

    def test_malformed_payload_json_is_reported(self):
        with SQLiteDockerRecoveryJournal(self.path) as journal:
            claim = journal.claim("exec-a", "a" * 64, "worker-a", now_epoch=100)
        with sqlite3.connect(self.path) as connection:
            connection.execute("DROP TRIGGER docker_recovery_events_no_update")
            connection.execute(
                "UPDATE docker_recovery_events SET payload_json='not-json'"
            )
        report = verify_recovery_journal(self.path)
        self.assertFalse(report["ok"])
        self.assertIn("invalid_payload_json", {x["code"] for x in report["issues"]})

    def test_candidate_event_idempotency_key_is_verified(self):
        with SQLiteDockerRecoveryJournal(self.path) as journal:
            claim = journal.claim("exec-a", "a" * 64, "worker-a", now_epoch=100)
            journal.record(
                claim, "candidate_recorded", payload={"candidate": True}, now_epoch=101,
            )
        with sqlite3.connect(self.path) as connection:
            connection.execute("DROP TRIGGER docker_recovery_events_no_update")
            connection.execute(
                "UPDATE docker_recovery_events SET idempotency_key=? "
                "WHERE event_type='candidate_recorded'",
                ("f" * 64,),
            )
        report = verify_recovery_journal(self.path)
        self.assertFalse(report["ok"])
        self.assertIn("idempotency_key_mismatch", {x["code"] for x in report["issues"]})

    def test_candidate_event_generation_cannot_be_overridden(self):
        with SQLiteDockerRecoveryJournal(self.path) as journal:
            claim = journal.claim("exec-a", "a" * 64, "worker-a", now_epoch=100)
            with self.assertRaises(RecoveryJournalError):
                journal.record(
                    claim, "candidate_recorded",
                    payload={"generation": claim.generation + 1}, now_epoch=101,
                )

    def test_identity_mismatch_is_reported(self):
        with SQLiteDockerRecoveryJournal(self.path) as journal:
            journal.claim("exec-a", "a" * 64, "worker-a", now_epoch=100)
        with sqlite3.connect(self.path) as connection:
            connection.execute("DROP TRIGGER docker_recovery_events_no_update")
            connection.execute(
                "UPDATE docker_recovery_events SET container_id=?",
                ("b" * 64,),
            )
        report = verify_recovery_journal(self.path)
        self.assertFalse(report["ok"])
        self.assertIn("container_identity_mismatch", {x["code"] for x in report["issues"]})

    def test_malformed_active_worker_and_lease_are_reported(self):
        for column, value in (("worker_id", "bad/worker"), ("worker_id", sqlite3.Binary(b"17")), ("lease_until", -1)):
            with self.subTest(column=column, value=value):
                with tempfile.TemporaryDirectory() as directory:
                    path = Path(directory) / "journal.sqlite"
                    with SQLiteDockerRecoveryJournal(path) as journal:
                        journal.claim("exec-a", "a" * 64, "worker-a", now_epoch=100)
                    with sqlite3.connect(path) as connection:
                        connection.execute(
                            f"UPDATE docker_recovery_executions SET {column}=? WHERE execution_id=?",
                            (value, "exec-a"),
                        )
                    report = verify_recovery_journal(path)
                    self.assertFalse(report["ok"])
                    self.assertIn(
                        "invalid_active_lease",
                        {issue["code"] for issue in report["issues"]},
                    )

    def test_row_limit_fails_closed_without_materializing_history(self):
        with SQLiteDockerRecoveryJournal(self.path) as journal:
            claim = journal.claim("exec-a", "a" * 64, "worker-a", now_epoch=100)
            journal.finish(claim, outcome="blocked", now_epoch=101)
        report = verify_recovery_journal(self.path, max_rows=1)
        self.assertFalse(report["ok"])
        self.assertTrue(report["truncated"])
        self.assertIn("row_limit_exceeded", {x["code"] for x in report["issues"]})

    def test_extreme_generation_is_bounded_and_reported(self):
        with SQLiteDockerRecoveryJournal(self.path) as journal:
            journal.claim("exec-a", "a" * 64, "worker-a", now_epoch=100)
        with sqlite3.connect(self.path) as connection:
            connection.execute(
                "UPDATE docker_recovery_executions SET generation=? WHERE execution_id=?",
                (10**12, "exec-a"),
            )
        report = verify_recovery_journal(self.path)
        self.assertFalse(report["ok"])
        self.assertIn("generation_gap", {x["code"] for x in report["issues"]})

    def test_missing_file_and_invalid_limit_are_rejected(self):
        with self.assertRaises(FileNotFoundError):
            verify_recovery_journal(self.path)
        self.path.touch()
        with self.assertRaises(ValueError):
            verify_recovery_journal(self.path, max_rows=0)


if __name__ == "__main__":
    unittest.main()
