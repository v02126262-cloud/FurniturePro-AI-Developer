import sqlite3
import tempfile
import unittest
from unittest.mock import patch
from pathlib import Path

from orchestrator.execution_recovery_journal import SQLiteDockerRecoveryJournal
from orchestrator.recovery_coordinator import inspect_recovery_state
from orchestrator.recovery_journal_verifier import verify_recovery_journal


class RecoveryCoordinatorTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.path = Path(self.temp.name) / "journal.sqlite"

    def tearDown(self):
        self.temp.cleanup()

    def test_classifies_active_expired_and_terminal_without_mutation(self):
        with SQLiteDockerRecoveryJournal(self.path) as journal:
            journal.claim("active", "a" * 64, "worker-a", now_epoch=100, lease_seconds=60)
            journal.claim("expired", "b" * 64, "worker-b", now_epoch=100, lease_seconds=30)
            terminal = journal.claim("terminal", "c" * 64, "worker-c", now_epoch=100)
            journal.finish(terminal, outcome="blocked", now_epoch=101, reason="review")
        with SQLiteDockerRecoveryJournal(self.path) as journal:
            before = {name: journal.events(name) for name in ("active", "expired", "terminal")}
        report = inspect_recovery_state(self.path, now_epoch=140)
        self.assertTrue(report["ok"])
        self.assertTrue(report["read_only"])
        self.assertFalse(report["automatic_resume"])
        by_id = {item["execution_id"]: item for item in report["items"]}
        self.assertEqual(by_id["active"]["classification"], "active_lease")
        self.assertEqual(by_id["expired"]["classification"], "expired_lease")
        self.assertEqual(by_id["terminal"]["classification"], "terminal")
        with SQLiteDockerRecoveryJournal(self.path) as journal:
            after = {name: journal.events(name) for name in ("active", "expired", "terminal")}
        self.assertEqual(before, after)

    def test_corrupt_journal_fails_closed_with_no_recommendations(self):
        with SQLiteDockerRecoveryJournal(self.path):
            pass
        with sqlite3.connect(self.path) as connection:
            connection.execute(
                "INSERT INTO docker_recovery_executions "
                "(execution_id,container_id,status,worker_id,lease_until,generation,updated_at) "
                "VALUES(?,?,?,?,?,?,?)",
                ("broken", "d" * 64, "reserved", "worker", 500, 1, 100),
            )
        report = inspect_recovery_state(self.path, now_epoch=200)
        self.assertFalse(report["ok"])
        self.assertFalse(report["automatic_resume"])
        self.assertEqual(report["items"], [])
        self.assertEqual(report["reason"], "journal_integrity_failed")

    def test_same_count_journal_mutation_during_inspection_fails_closed(self):
        with SQLiteDockerRecoveryJournal(self.path) as journal:
            journal.claim(
                "exec-a", "a" * 64, "worker-a", now_epoch=100, lease_seconds=60,
            )

        calls = 0

        def verify_with_concurrent_mutation(path, *, max_rows=10_000):
            nonlocal calls
            calls += 1
            if calls == 2:
                with sqlite3.connect(path) as connection:
                    connection.execute(
                        "UPDATE docker_recovery_executions SET lease_until=? "
                        "WHERE execution_id=?",
                        (250, "exec-a"),
                    )
            return verify_recovery_journal(path, max_rows=max_rows)

        with patch(
            "orchestrator.recovery_coordinator.verify_recovery_journal",
            side_effect=verify_with_concurrent_mutation,
        ):
            report = inspect_recovery_state(self.path, now_epoch=120)

        self.assertFalse(report["ok"])
        self.assertFalse(report["automatic_resume"])
        self.assertEqual(report["reason"], "journal_changed_during_inspection")
        self.assertEqual(report["items"], [])

    def test_output_is_bounded_and_reports_truncation(self):
        with SQLiteDockerRecoveryJournal(self.path) as journal:
            for index in range(3):
                journal.claim(f"exec-{index}", str(index + 1) * 64, "worker", now_epoch=100)
        report = inspect_recovery_state(self.path, now_epoch=101, max_items=2)
        self.assertTrue(report["ok"])
        self.assertEqual(report["returned_count"], 2)
        self.assertTrue(report["truncated"])

    def test_invalid_limits_and_clock_are_rejected(self):
        with SQLiteDockerRecoveryJournal(self.path):
            pass
        for kwargs in ({"now_epoch": -1}, {"now_epoch": True}, {"now_epoch": 1, "max_items": 0}):
            with self.assertRaises(ValueError):
                inspect_recovery_state(self.path, **kwargs)


if __name__ == "__main__":
    unittest.main()
