import json
import sqlite3
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

from orchestrator.recovery_audit import build_recovery_audit, recovery_audit_json
from orchestrator.task_queue import SQLiteTaskQueue
from orchestrator.token_quota import DailyTokenUsageLedger
from orchestrator.provider_usage import SQLiteProviderUsageLedger


TASK = {
    "task": "Review a bounded change",
    "project": "AI Developer",
    "allowed_paths": ["orchestrator/recovery_audit.py"],
}


class RecoveryAuditTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.path = Path(self.temp.name) / "operations.sqlite"
        self.now = datetime(2026, 12, 19, 12, tzinfo=timezone.utc)

    def tearDown(self):
        self.temp.cleanup()

    def test_reports_expired_lease_and_open_token_reservation(self):
        with SQLiteTaskQueue(self.path) as queue:
            queue.enqueue("expired-task", TASK, now=self.now - timedelta(minutes=5))
            queue.claim_next(
                "worker-a", lease_seconds=180,
                now=self.now - timedelta(minutes=4),
            )
            queue.enqueue("live-task", TASK, now=self.now)
            queue.claim_next(
                "worker-b", lease_seconds=300,
                now=self.now - timedelta(minutes=3),
            )
        with DailyTokenUsageLedger(self.path) as ledger:
            reservation = ledger.reserve("provider", "model", 1000, 250, self.now)

        before = self.path.read_bytes()
        report = build_recovery_audit(self.path, now=self.now)
        after = self.path.read_bytes()

        self.assertEqual(before, after)
        self.assertTrue(report["read_only"])
        self.assertEqual(
            [item["task_id"] for item in report["queue"]["expired_or_invalid_leases"]],
            ["expired-task"],
        )
        self.assertEqual(
            report["queue"]["expired_or_invalid_leases"][0]["lease_state"], "expired"
        )
        self.assertEqual(report["queue"]["expired_or_invalid_leases"][0]["expired_seconds"], 60)
        self.assertEqual(report["token_reservations"]["open_count"], 1)
        self.assertEqual(report["token_reservations"]["reserved_tokens"], 250)
        self.assertEqual(
            report["token_reservations"]["items"][0]["reservation_id"], reservation
        )
        self.assertEqual(report["actions_taken"], [])

    def test_reports_unresolved_provider_request_without_mutating_database(self):
        with SQLiteProviderUsageLedger(self.path) as ledger:
            attempt_id = ledger.begin_request(
                provider_id="provider", model_id="model", role="SPECIALIST_ENGINEER"
            )
            resolved_id = ledger.begin_request(
                provider_id="provider", model_id="model", role="QA_ENGINEER"
            )
            ledger.finish_request(resolved_id, "response_received")

        before = self.path.read_bytes()
        report = build_recovery_audit(self.path, now=self.now)
        after = self.path.read_bytes()

        self.assertEqual(before, after)
        self.assertEqual(report["provider_requests"]["unresolved_count"], 1)
        item = report["provider_requests"]["items"][0]
        self.assertEqual(item["attempt_id"], attempt_id)
        self.assertEqual(item["provider_id"], "provider")
        self.assertEqual(item["role"], "SPECIALIST_ENGINEER")
        self.assertNotIn("prompt", str(item))
        self.assertEqual(report["actions_taken"], [])

    def test_transport_error_is_unresolved_until_explicit_provider_reconciliation(self):
        with SQLiteProviderUsageLedger(self.path) as ledger:
            attempt_id = ledger.begin_request(
                provider_id="provider", model_id="model", role="SPECIALIST_ENGINEER"
            )
            ledger.finish_request(attempt_id, "transport_error_unknown")
            reviewed = ledger.begin_request(
                provider_id="provider", model_id="model", role="QA_ENGINEER"
            )
            ledger.reconcile_request(
                reviewed, actor_id="operator-1",
                resolution="confirmed_received", evidence_ref="provider-case-99",
            )
        report = build_recovery_audit(self.path, now=self.now)
        requests = report["provider_requests"]
        self.assertEqual(requests["unresolved_count"], 1)
        self.assertEqual(requests["items"][0]["attempt_id"], attempt_id)
        self.assertEqual(requests["items"][0]["terminal_event_type"], "transport_error_unknown")
        self.assertEqual(requests["reconciled_count"], 1)
        self.assertEqual(requests["reconciled_items"][0]["resolution"], "confirmed_received")

    def test_claimed_task_without_lease_timestamp_is_reported(self):
        with SQLiteTaskQueue(self.path) as queue:
            queue.enqueue("broken-lease", TASK, now=self.now)
            queue.claim_next("worker-a", lease_seconds=300, now=self.now)
        with sqlite3.connect(self.path) as connection:
            connection.execute(
                "UPDATE queued_tasks SET lease_until=NULL WHERE task_id=?",
                ("broken-lease",),
            )
        report = build_recovery_audit(self.path, now=self.now)
        issues = report["queue"]["expired_or_invalid_leases"]
        self.assertEqual(len(issues), 1)
        self.assertEqual(issues[0]["task_id"], "broken-lease")
        self.assertEqual(issues[0]["lease_state"], "missing_timestamp")

    def test_legacy_provider_request_journal_without_reconciliation_table_remains_auditable(self):
        with sqlite3.connect(self.path) as connection:
            connection.execute("""
                CREATE TABLE provider_request_events (
                    event_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    attempt_id TEXT NOT NULL, occurred_at TEXT NOT NULL,
                    provider_id TEXT NOT NULL, model_id TEXT NOT NULL,
                    role TEXT NOT NULL,
                    event_type TEXT NOT NULL CHECK(event_type IN
                        ('started','response_received','transport_error_unknown'))
                )
            """)
            connection.executemany(
                """INSERT INTO provider_request_events
                (attempt_id,occurred_at,provider_id,model_id,role,event_type)
                VALUES('legacy-attempt',?,'provider','model','QA',?)""",
                [
                    (self.now.isoformat(), "started"),
                    (self.now.isoformat(), "transport_error_unknown"),
                ],
            )
        report = build_recovery_audit(self.path, now=self.now)
        self.assertTrue(report["provider_requests"]["available"])
        self.assertFalse(report["provider_requests"]["reconciliation_available"])
        self.assertEqual(report["provider_requests"]["unresolved_count"], 1)
        self.assertEqual(
            report["provider_requests"]["items"][0]["terminal_event_type"],
            "transport_error_unknown",
        )

    def test_missing_components_are_reported_as_unavailable(self):
        with sqlite3.connect(self.path):
            pass
        report = build_recovery_audit(self.path, now=self.now)
        self.assertFalse(report["queue"]["available"])
        self.assertFalse(report["token_reservations"]["available"])
        self.assertFalse(report["provider_requests"]["available"])

    def test_json_output_is_deterministic(self):
        with SQLiteTaskQueue(self.path):
            pass
        first = recovery_audit_json(self.path, now=self.now)
        second = recovery_audit_json(self.path, now=self.now)
        self.assertEqual(first, second)
        self.assertEqual(json.loads(first)["read_only"], True)

    def test_report_database_cannot_be_mutated(self):
        with SQLiteTaskQueue(self.path):
            pass
        from urllib.parse import quote
        uri = f"file:{quote(str(self.path.resolve()), safe='/')}?mode=ro"
        connection = sqlite3.connect(uri, uri=True)
        try:
            connection.execute("PRAGMA query_only=ON")
            with self.assertRaises(sqlite3.OperationalError):
                connection.execute(
                    "CREATE TABLE forbidden_write (value TEXT)"
                )
        finally:
            connection.close()

    def test_rejects_missing_database_and_naive_time(self):
        with self.assertRaises(FileNotFoundError):
            build_recovery_audit(self.path, now=self.now)
        self.path.touch()
        with self.assertRaises(ValueError):
            build_recovery_audit(self.path, now=datetime(2026, 12, 19))


if __name__ == "__main__":
    unittest.main()
