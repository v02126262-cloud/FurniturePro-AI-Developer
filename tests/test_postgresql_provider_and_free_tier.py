import unittest
from datetime import datetime, timedelta, timezone

from orchestrator.free_tier_registry import FreeTierVerificationError
from orchestrator.postgresql_free_tier_registry import PostgreSQLFreeTierRegistry
from orchestrator.postgresql_provider_usage import PostgreSQLProviderUsageLedger
from orchestrator.storage_interfaces import FreeTierRegistry, ProviderRequestJournal, ProviderUsageStore


STAMP = datetime(2026, 12, 20, 12, 0, tzinfo=timezone.utc)


class UsageCursor:
    def __init__(self, connection):
        self.connection = connection
        self.last_sql = ""
        self.rowcount = 1

    def execute(self, sql, params=()):
        self.last_sql = " ".join(sql.lower().split())
        self.connection.statements.append((self.last_sql, params))

    def fetchone(self):
        sql = self.last_sql
        if sql.startswith("select provider_id,model_id,role,task_id,phase"):
            return ("provider-a", "model-a", "specialist", "task-1", "implementation")
        if sql.startswith("select 1 from provider_request_events"):
            if "event_type='started'" in sql:
                return (1,)
            return None
        if sql.startswith("select 1 from provider_request_reconciliations"):
            return (1,) if self.connection.reconciliation_exists else None
        if "returning event_id" in sql:
            return (self.connection.returned_id,)
        return None

    def fetchall(self):
        return []

    def close(self):
        pass


class UsageConnection:
    def __init__(self):
        self.statements = []
        self.commits = 0
        self.rollbacks = 0
        self.closed = False
        self.reconciliation_exists = False
        self.returned_id = 42

    def cursor(self):
        return UsageCursor(self)

    def commit(self):
        self.commits += 1

    def rollback(self):
        self.rollbacks += 1

    def close(self):
        self.closed = True


class FreeTierCursor:
    def __init__(self, connection):
        self.connection = connection
        self.last_sql = ""

    def execute(self, sql, params=()):
        self.last_sql = " ".join(sql.lower().split())
        self.connection.statements.append((self.last_sql, params))

    def fetchone(self):
        if "returning verification_id" in self.last_sql:
            return (self.connection.returned_id,)
        row = self.connection.verification_row
        if row is not None and "clock_timestamp()" in self.last_sql:
            return (*row, self.connection.server_time)
        return row

    def close(self):
        pass


class FreeTierConnection:
    def __init__(self, row=None, server_time=STAMP):
        self.verification_row = row
        self.server_time = server_time
        self.statements = []
        self.commits = 0
        self.rollbacks = 0
        self.closed = False
        self.returned_id = 17

    def cursor(self):
        return FreeTierCursor(self)

    def commit(self):
        self.commits += 1

    def rollback(self):
        self.rollbacks += 1

    def close(self):
        self.closed = True


class PostgreSQLProviderUsageTests(unittest.TestCase):
    def test_autocommit_connection_is_rejected_before_provider_journal_sql(self):
        class AutocommitConnection(UsageConnection):
            autocommit = True

            def __init__(self):
                super().__init__()
                self.cursor_calls = 0

            def cursor(self):
                self.cursor_calls += 1
                return super().cursor()

        connection = AutocommitConnection()
        ledger = PostgreSQLProviderUsageLedger(lambda: connection)

        with self.assertRaisesRegex(Exception, "autocommit disabled"):
            ledger.finish_request("attempt-1", "response_received", now=STAMP)

        self.assertEqual(connection.cursor_calls, 0)
        self.assertEqual(connection.statements, [])
        self.assertEqual(connection.rollbacks, 0)
        self.assertTrue(connection.closed)

    def test_adapter_implements_both_provider_protocols(self):
        ledger = PostgreSQLProviderUsageLedger(lambda: UsageConnection())
        self.assertIsInstance(ledger, ProviderRequestJournal)
        self.assertIsInstance(ledger, ProviderUsageStore)

    def test_terminal_result_is_validated_before_commit(self):
        connection = UsageConnection()
        connection.returned_id = None
        ledger = PostgreSQLProviderUsageLedger(lambda: connection)

        with self.assertRaises(Exception):
            ledger.finish_request("attempt-1", "response_received", now=STAMP)

        self.assertEqual(connection.commits, 0)
        self.assertEqual(connection.rollbacks, 1)
        self.assertTrue(connection.closed)

    def test_usage_result_is_validated_before_commit(self):
        connection = UsageConnection()
        connection.returned_id = None
        ledger = PostgreSQLProviderUsageLedger(lambda: connection)

        with self.assertRaises(Exception):
            ledger.record_attempt(
                provider_id="provider-a", model_id="model-a", role="specialist",
                input_chars=10, output_chars=5, outcome="success", now=STAMP,
            )

        self.assertEqual(connection.commits, 0)
        self.assertEqual(connection.rollbacks, 1)
        self.assertTrue(connection.closed)

    def test_terminal_event_is_rejected_after_operator_reconciliation(self):
        connection = UsageConnection()
        connection.reconciliation_exists = True
        ledger = PostgreSQLProviderUsageLedger(lambda: connection)

        with self.assertRaisesRegex(ValueError, "already been reconciled"):
            ledger.finish_request("attempt-1", "response_received", now=STAMP)

        statements = [statement for statement, _ in connection.statements]
        self.assertEqual(
            statements[0],
            "select pg_advisory_xact_lock(%s, hashtext(%s))",
        )
        self.assertIn(
            "select 1 from provider_request_reconciliations where attempt_id=%s",
            statements,
        )
        self.assertFalse(any("for update" in statement for statement in statements))
        self.assertFalse(any(
            statement.startswith("insert into provider_request_events")
            and "returning event_id" in statement
            for statement in statements
        ))
        self.assertEqual(connection.commits, 0)
        self.assertEqual(connection.rollbacks, 1)
        self.assertTrue(connection.closed)

    def test_request_start_and_terminal_are_durable_separate_events(self):
        connection = UsageConnection()
        ledger = PostgreSQLProviderUsageLedger(lambda: connection)
        attempt = ledger.begin_request(
            provider_id="provider-a", model_id="model-a", role="specialist",
            task_id="task-1", phase="implementation", now=STAMP,
        )
        self.assertEqual(len(attempt), 32)
        event_id = ledger.finish_request(attempt, "response_received", now=STAMP)
        self.assertEqual(event_id, 42)
        sql = " ".join(statement for statement, _ in connection.statements)
        self.assertIn("event_type", sql)
        self.assertIn("select pg_advisory_xact_lock(%s, hashtext(%s))", sql)
        self.assertNotIn("for update", sql)
        self.assertEqual(connection.commits, 2)
        self.assertTrue(connection.closed)

    def test_not_sent_terminal_is_supported_by_postgresql_journal(self):
        connection = UsageConnection()
        ledger = PostgreSQLProviderUsageLedger(lambda: connection)
        event_id = ledger.finish_request("attempt-1", "not_sent", now=STAMP)
        self.assertEqual(event_id, 42)
        insertions = [
            (sql, params) for sql, params in connection.statements
            if sql.startswith("insert into provider_request_events")
        ]
        self.assertEqual(len(insertions), 1)
        self.assertEqual(insertions[0][1][-1], "not_sent")
        self.assertEqual(connection.commits, 1)

    def test_provider_telemetry_stores_only_bounded_metadata(self):
        connection = UsageConnection()
        ledger = PostgreSQLProviderUsageLedger(lambda: connection)
        event_id = ledger.record_attempt(
            provider_id="provider-a", model_id="model-a", role="specialist",
            input_chars=120, output_chars=80, outcome="success",
            input_tokens=20, output_tokens=15, now=STAMP,
        )
        self.assertEqual(event_id, 42)
        sql, params = connection.statements[0]
        self.assertIn("provider_usage_events", sql)
        self.assertNotIn("prompt", sql)
        self.assertNotIn("completion", sql)
        self.assertNotIn("secret", repr(params))

    def test_operator_reconciliation_is_separate_append_only_record(self):
        connection = UsageConnection()
        ledger = PostgreSQLProviderUsageLedger(lambda: connection)
        result = ledger.reconcile_request(
            "attempt-1", actor_id="operator-1",
            resolution="confirmed_not_received",
            evidence_ref="provider-ticket-123", now=STAMP,
        )
        self.assertEqual(result["resolution"], "confirmed_not_received")
        sql = " ".join(statement for statement, _ in connection.statements)
        self.assertIn("insert into provider_request_reconciliations", sql)
        self.assertEqual(connection.commits, 1)


class PostgreSQLFreeTierTests(unittest.TestCase):
    def test_adapter_implements_free_tier_protocol(self):
        registry = PostgreSQLFreeTierRegistry(lambda: FreeTierConnection())
        self.assertIsInstance(registry, FreeTierRegistry)

    def test_record_verification_appends_source_attributed_evidence(self):
        connection = FreeTierConnection()
        registry = PostgreSQLFreeTierRegistry(lambda: connection)
        identity = registry.record_verification(
            provider_id="provider-a", model_id="model-a", status="free",
            verified_at=STAMP, recheck_after=STAMP + timedelta(days=30),
            source_name="Official pricing page",
            source_url="https://provider.example/pricing",
        )
        self.assertEqual(identity, 17)
        self.assertEqual(
            connection.statements[0][0],
            "select pg_advisory_xact_lock(%s, hashtext(%s))",
        )
        self.assertEqual(connection.statements[0][1], (731904222, "provider-a\\x1fmodel-a"))
        sql = connection.statements[1][0]
        self.assertIn("insert into free_tier_verifications", sql)
        self.assertEqual(connection.commits, 1)

    def test_verification_result_is_validated_before_commit(self):
        connection = FreeTierConnection()
        connection.returned_id = None
        registry = PostgreSQLFreeTierRegistry(lambda: connection)

        with self.assertRaises(RuntimeError):
            registry.record_verification(
                provider_id="provider-a", model_id="model-a", status="free",
                verified_at=STAMP, recheck_after=STAMP + timedelta(days=30),
                source_name="Official pricing page",
                source_url="https://provider.example/pricing",
            )

        self.assertEqual(connection.commits, 0)
        self.assertEqual(connection.rollbacks, 1)
        self.assertTrue(connection.closed)

    def test_current_free_evidence_must_be_latest_and_unexpired(self):
        row = (
            1, "provider-a", "model-a", "free", STAMP,
            STAMP + timedelta(days=1), "Official docs",
            "https://provider.example/pricing",
        )
        connection = FreeTierConnection(row)
        registry = PostgreSQLFreeTierRegistry(lambda: connection)
        result = registry.require_current_free("provider-a", "model-a", now=STAMP)
        self.assertEqual(result["status"], "free")
        self.assertIn("order by verified_at desc,verification_id desc limit 1",
                      connection.statements[0][0])

    def test_default_validity_check_uses_database_clock_not_worker_clock(self):
        row = (
            1, "provider-a", "model-a", "free", STAMP,
            STAMP + timedelta(days=1), "Official docs",
            "https://provider.example/pricing",
        )
        connection = FreeTierConnection(
            row, server_time=STAMP + timedelta(days=2),
        )
        registry = PostgreSQLFreeTierRegistry(lambda: connection)

        with self.assertRaises(FreeTierVerificationError):
            registry.require_current_free("provider-a", "model-a")

        self.assertIn("clock_timestamp()", connection.statements[0][0])

    def test_expired_or_non_free_evidence_fails_closed(self):
        row = (
            1, "provider-a", "model-a", "not_free", STAMP,
            STAMP + timedelta(days=1), "Official docs",
            "https://provider.example/pricing",
        )
        registry = PostgreSQLFreeTierRegistry(lambda: FreeTierConnection(row))
        with self.assertRaises(FreeTierVerificationError):
            registry.require_current_free("provider-a", "model-a", now=STAMP)


if __name__ == "__main__":
    unittest.main()
