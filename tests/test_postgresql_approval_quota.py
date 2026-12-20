import unittest
from datetime import datetime, timezone

from orchestrator.approvals import ApprovalError, ApprovalStage
from orchestrator.postgresql_approvals import PostgreSQLApprovalLedger
from orchestrator.postgresql_quota_ledger import PostgreSQLDailyUsageLedger
from orchestrator.quota_ledger import DailyQuotaExceeded
from orchestrator.storage_interfaces import ApprovalStore, RequestQuotaStore


STAMP = datetime(2026, 12, 20, 12, 0, tzinfo=timezone.utc)
DIGEST = "a" * 64


class FakeCursor:
    def __init__(self, connection):
        self.connection = connection
        self.row = None
        self.rowcount = 1

    def execute(self, sql, params=()):
        normalized = " ".join(sql.lower().split())
        self.connection.statements.append((normalized, params))
        if normalized.startswith("insert into approval_events"):
            self.row = (
                3, params[0], params[1], params[2], params[3],
                params[4], params[5],
            )
        elif normalized.startswith("select approval_id,task_id,stage"):
            self.row = self.connection.approval_row
        elif normalized.startswith("insert into provider_daily_usage"):
            self.row = self.connection.quota_row

    def fetchone(self):
        return self.row

    def close(self):
        pass


class FakeConnection:
    def __init__(self, *, approval_row=None, quota_row=None):
        self.approval_row = approval_row
        self.quota_row = quota_row
        self.statements = []
        self.commits = 0
        self.rollbacks = 0
        self.closed = False

    def cursor(self):
        return FakeCursor(self)

    def commit(self):
        self.commits += 1

    def rollback(self):
        self.rollbacks += 1

    def close(self):
        self.closed = True


class PostgreSQLApprovalTests(unittest.TestCase):
    def test_adapter_implements_approval_protocol(self):
        ledger = PostgreSQLApprovalLedger(lambda: FakeConnection())
        self.assertIsInstance(ledger, ApprovalStore)

    def test_record_decision_is_append_only_and_returns_record(self):
        connection = FakeConnection()
        ledger = PostgreSQLApprovalLedger(lambda: connection)
        record = ledger.record_decision(
            "task-1", ApprovalStage.PLAN, "human-reviewer",
            DIGEST, True, now=STAMP,
        )
        self.assertEqual(record.approval_id, 3)
        self.assertEqual(record.stage, ApprovalStage.PLAN)
        self.assertTrue(record.approved)
        sql = " ".join(statement for statement, _ in connection.statements)
        self.assertIn("insert into approval_events", sql)
        self.assertIn("returning approval_id", sql)
        self.assertEqual(connection.commits, 1)
        self.assertTrue(connection.closed)

    def test_latest_decision_is_bound_to_exact_scope_and_deny_overrides(self):
        denied = (9, "task-1", "plan", "reviewer", DIGEST, False, STAMP)
        connection = FakeConnection(approval_row=denied)
        ledger = PostgreSQLApprovalLedger(lambda: connection)
        self.assertFalse(ledger.is_approved("task-1", ApprovalStage.PLAN, DIGEST))
        with self.assertRaises(ApprovalError):
            ledger.require_approved("task-1", ApprovalStage.PLAN, DIGEST)
        self.assertIn("order by approval_id desc limit 1", connection.statements[0][0])

    def test_invalid_scope_digest_is_rejected_before_connection(self):
        calls = []
        ledger = PostgreSQLApprovalLedger(lambda: calls.append(True))
        with self.assertRaises(ApprovalError):
            ledger.record_decision(
                "task-1", ApprovalStage.PLAN, "reviewer", "bad", True, now=STAMP,
            )
        self.assertEqual(calls, [])


class PostgreSQLDailyQuotaTests(unittest.TestCase):
    def test_adapter_implements_request_quota_protocol(self):
        ledger = PostgreSQLDailyUsageLedger(lambda: FakeConnection(quota_row=(1,)))
        self.assertIsInstance(ledger, RequestQuotaStore)

    def test_conditional_upsert_atomically_consumes_request_slot(self):
        connection = FakeConnection(quota_row=(2,))
        ledger = PostgreSQLDailyUsageLedger(lambda: connection)
        self.assertEqual(ledger.reserve("provider-a", 5, now=STAMP), 2)
        sql, params = connection.statements[0]
        self.assertIn("on conflict(provider_id,utc_date)", sql)
        self.assertIn("where provider_daily_usage.requests < %s", sql)
        self.assertEqual(params, ("provider-a", STAMP.date(), 5))
        self.assertEqual(connection.commits, 1)
        self.assertEqual(connection.rollbacks, 0)

    def test_default_request_quota_uses_postgresql_utc_date_expression(self):
        connection = FakeConnection(quota_row=(2,))
        ledger = PostgreSQLDailyUsageLedger(lambda: connection)

        self.assertEqual(ledger.reserve("provider-a", 5), 2)

        sql, params = connection.statements[0]
        self.assertIn("(clock_timestamp() at time zone 'utc')::date", sql)
        self.assertEqual(params, ("provider-a", 5))
        self.assertEqual(connection.commits, 1)
        self.assertEqual(connection.rollbacks, 0)

    def test_quota_exhaustion_rolls_back_without_refund_or_increment(self):
        connection = FakeConnection(quota_row=None)
        ledger = PostgreSQLDailyUsageLedger(lambda: connection)
        with self.assertRaises(DailyQuotaExceeded):
            ledger.reserve("provider-a", 1, now=STAMP)
        self.assertEqual(connection.commits, 0)
        self.assertEqual(connection.rollbacks, 1)
        self.assertTrue(connection.closed)

    def test_invalid_limit_is_rejected_before_connection(self):
        calls = []
        ledger = PostgreSQLDailyUsageLedger(lambda: calls.append(True))
        with self.assertRaises(ValueError):
            ledger.reserve("provider-a", 0, now=STAMP)
        self.assertEqual(calls, [])


if __name__ == "__main__":
    unittest.main()
