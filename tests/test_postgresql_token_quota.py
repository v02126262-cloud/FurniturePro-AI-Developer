import unittest
from datetime import date, datetime, timedelta, timezone

from orchestrator.postgresql_token_quota import PostgreSQLDailyTokenUsageLedger
from orchestrator.storage_interfaces import TokenBudgetStore
from orchestrator.token_quota import DailyTokenBudgetExceeded, TokenUsageUnavailable


STAMP = datetime(2026, 12, 20, 12, 0, tzinfo=timezone.utc)


class FakeCursor:
    def __init__(self, connection):
        self.connection = connection
        self.last_sql = ""
        self.rowcount = 1

    def execute(self, sql, params=()):
        normalized = " ".join(sql.lower().split())
        self.last_sql = normalized
        self.connection.statements.append((normalized, params))
        self.rowcount = 1

    def fetchone(self):
        sql = self.last_sql
        if sql.startswith("select clock_timestamp()"):
            return (self.connection.server_time,)
        if sql.startswith("select provider_id from provider_token_budget_guard"):
            return ("provider-a",)
        if sql.startswith("select coalesce(sum(input_tokens+output_tokens)"):
            return self.connection.usage_row
        if sql.startswith("select coalesce(sum(reserved_tokens)"):
            return self.connection.reserved_row
        if sql.startswith("insert into provider_daily_token_events") and "returning event_id" in sql:
            return (self.connection.usage_event_id,)
        if sql.startswith("select provider_id,model_id,utc_date,attempt_id"):
            return self.connection.reservation_row
        if sql.startswith("select provider_id,model_id,utc_date,reserved_tokens"):
            return self.connection.reservation_row
        if sql.startswith("select 1 from provider_request_events started"):
            return self.connection.journal_row
        if sql.startswith("select 1 from provider_token_reservation_events"):
            return self.connection.dispatch_row
        if sql.startswith("select count(*)"):
            return self.connection.usage_summary
        if sql.startswith("select daily_limit from provider_token_budget_limits"):
            return self.connection.latest_limit
        return None

    def close(self):
        pass


class FakeConnection:
    def __init__(self, *, usage=(0, 0), reserved=(0,), reservation=None,
                 usage_summary=(0, 0, 0, 0), latest_limit=None,
                 usage_event_id=41, dispatch_row=None, journal_row=(1,),
                 server_time=datetime(2026, 12, 20, 12, 0, tzinfo=timezone.utc)):
        self.server_time = server_time
        self.usage_row = usage
        self.reserved_row = reserved
        self.reservation_row = reservation
        self.usage_summary = usage_summary
        self.latest_limit = latest_limit
        self.usage_event_id = usage_event_id
        self.dispatch_row = dispatch_row
        self.journal_row = journal_row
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


class PostgreSQLTokenBudgetTests(unittest.TestCase):
    def test_autocommit_connection_is_rejected_before_budget_sql(self):
        class AutocommitConnection(FakeConnection):
            autocommit = True

            def __init__(self):
                super().__init__()
                self.cursor_calls = 0

            def cursor(self):
                self.cursor_calls += 1
                return super().cursor()

        connection = AutocommitConnection()
        ledger = PostgreSQLDailyTokenUsageLedger(lambda: connection)

        with self.assertRaisesRegex(RuntimeError, "autocommit disabled"):
            ledger.reserve("provider-a", "model-a", 1000, 100, now=STAMP)

        self.assertEqual(connection.cursor_calls, 0)
        self.assertEqual(connection.statements, [])
        self.assertTrue(connection.closed)

    def test_adapter_implements_token_budget_protocol(self):
        ledger = PostgreSQLDailyTokenUsageLedger(lambda: FakeConnection())
        self.assertIsInstance(ledger, TokenBudgetStore)

    def test_default_reservation_uses_postgresql_utc_clock_after_budget_lock(self):
        server_time = datetime(
            2026, 12, 21, 0, 30, tzinfo=timezone(timedelta(hours=2)),
        )
        connection = FakeConnection(server_time=server_time)
        ledger = PostgreSQLDailyTokenUsageLedger(lambda: connection)

        ledger.reserve("provider-a", "model-a", 1000, 100)

        statements = [statement for statement, _ in connection.statements]
        lock_index = next(i for i, statement in enumerate(statements)
                          if statement.startswith("select provider_id from provider_token_budget_guard"))
        clock_index = statements.index("select clock_timestamp()")
        reservation_index = next(i for i, statement in enumerate(statements)
                                 if statement.startswith("insert into provider_token_reservations"))
        reservation_params = connection.statements[reservation_index][1]
        self.assertLess(lock_index, clock_index)
        self.assertLess(clock_index, reservation_index)
        self.assertEqual(reservation_params[3], date(2026, 12, 20))
        self.assertEqual(
            reservation_params[5],
            datetime(2026, 12, 20, 22, 30, tzinfo=timezone.utc),
        )
        self.assertEqual(connection.commits, 1)
        self.assertEqual(connection.rollbacks, 0)

    def test_reservation_serializes_and_records_capacity_atomically(self):
        connection = FakeConnection(usage=(100, 0), reserved=(200,))
        ledger = PostgreSQLDailyTokenUsageLedger(lambda: connection)
        reservation_id = ledger.reserve(
            "provider-a", "model-a", 1000, 300, now=STAMP,
        )
        self.assertEqual(len(reservation_id), 32)
        sql = " ".join(statement for statement, _ in connection.statements)
        self.assertIn("provider_token_budget_guard", sql)
        self.assertIn("for update", sql)
        self.assertIn("insert into provider_token_reservations", sql)
        self.assertIn("'reserved'", sql)
        self.assertEqual(connection.commits, 1)
        self.assertEqual(connection.rollbacks, 0)

    def test_unknown_usage_fails_closed_and_releases_no_capacity(self):
        connection = FakeConnection(usage=(0, 1), reserved=(0,))
        ledger = PostgreSQLDailyTokenUsageLedger(lambda: connection)
        with self.assertRaises(TokenUsageUnavailable):
            ledger.reserve("provider-a", "model-a", 1000, 100, now=STAMP)
        self.assertEqual(connection.commits, 0)
        self.assertEqual(connection.rollbacks, 1)
        self.assertFalse(any(
            statement.startswith("insert into provider_token_reservations")
            for statement, _ in connection.statements
        ))

    def test_check_available_reports_latest_persisted_policy(self):
        connection = FakeConnection(
            usage_summary=(1, 0, 60, 0), latest_limit=(80,),
        )
        ledger = PostgreSQLDailyTokenUsageLedger(lambda: connection)

        available = ledger.check_available("provider-a", "model-a", 100, now=STAMP)

        self.assertEqual(available["daily_limit"], 80)
        self.assertEqual(available["remaining_tokens"], 20)
        self.assertTrue(any(
            statement.startswith("select daily_limit from provider_token_budget_limits")
            for statement, _ in connection.statements
        ))

    def test_check_available_subtracts_active_reservations_in_one_transaction(self):
        connection = FakeConnection(
            usage_summary=(1, 0, 20, 0), reserved=(30,), latest_limit=(100,),
        )
        ledger = PostgreSQLDailyTokenUsageLedger(lambda: connection)

        available = ledger.check_available(
            "provider-a", "model-a", 100, now=STAMP,
        )

        self.assertEqual(available["total_tokens"], 20)
        self.assertEqual(available["reserved_tokens"], 30)
        self.assertEqual(available["remaining_tokens"], 50)
        statements = [statement for statement, _ in connection.statements]
        self.assertTrue(any(
            statement.startswith("select provider_id from provider_token_budget_guard")
            for statement in statements
        ))
        self.assertTrue(any(
            statement.startswith("select coalesce(sum(reserved_tokens)")
            for statement in statements
        ))
        self.assertEqual(connection.commits, 1)
        self.assertEqual(connection.rollbacks, 0)
        self.assertTrue(connection.closed)

    def test_stale_caller_cannot_bypass_latest_persisted_policy(self):
        connection = FakeConnection(
            usage=(60, 0), reserved=(0,), latest_limit=(80,),
        )
        ledger = PostgreSQLDailyTokenUsageLedger(lambda: connection)

        with self.assertRaises(DailyTokenBudgetExceeded):
            ledger.reserve("provider-a", "model-a", 100, 30, now=STAMP)

        statements = [statement for statement, _ in connection.statements]
        lock_index = next(i for i, statement in enumerate(statements)
                          if statement.startswith("select provider_id from provider_token_budget_guard"))
        policy_index = next(i for i, statement in enumerate(statements)
                            if statement.startswith("select daily_limit from provider_token_budget_limits"))
        usage_index = next(i for i, statement in enumerate(statements)
                           if statement.startswith("select coalesce(sum(input_tokens+output_tokens)"))
        self.assertLess(lock_index, policy_index)
        self.assertLess(policy_index, usage_index)
        self.assertEqual(connection.commits, 0)
        self.assertEqual(connection.rollbacks, 1)
        self.assertFalse(any(
            statement.startswith("insert into provider_token_reservations")
            for statement, _ in connection.statements
        ))

    def test_reservation_limit_includes_active_reservations(self):
        connection = FakeConnection(usage=(500, 0), reserved=(450,))
        ledger = PostgreSQLDailyTokenUsageLedger(lambda: connection)
        with self.assertRaises(DailyTokenBudgetExceeded):
            ledger.reserve("provider-a", "model-a", 1000, 100, now=STAMP)
        self.assertEqual(connection.commits, 0)
        self.assertEqual(connection.rollbacks, 1)

    def test_settlement_records_unknown_usage_and_releases_reservation(self):
        connection = FakeConnection(
            reservation=("provider-a", "model-a", date(2026, 12, 20), 250),
            usage_summary=(1, 1, 0, 0),
        )
        calls = []

        def connect():
            calls.append(True)
            return connection

        ledger = PostgreSQLDailyTokenUsageLedger(connect)
        usage = ledger.settle("reservation-1", None, None, now=STAMP)
        self.assertEqual(usage["unmetered_attempts"], 1)
        self.assertEqual(len(calls), 1)
        sql = " ".join(statement for statement, _ in connection.statements)
        self.assertIn("for update", sql)
        event_write = next(
            params for statement, params in connection.statements
            if statement.startswith("insert into provider_token_reservation_events")
        )
        self.assertIn("unknown", event_write)
        self.assertEqual(event_write[-2], connection.usage_event_id)
        self.assertIsNone(event_write[-1])
        self.assertIn("usage_event_id", sql)
        self.assertIn("delete from provider_token_reservations", sql)
        self.assertIn("select count(*)", sql)
        self.assertEqual(connection.commits, 1)
        self.assertEqual(connection.rollbacks, 0)

    def test_settlement_preserves_actual_usage_above_reserved_capacity_and_blocks_new_reservations(self):
        settlement = FakeConnection(
            reservation=("provider-overrun", "model-a", date(2026, 12, 20), 60),
            usage_summary=(1, 0, 90, 30),
        )
        ledger = PostgreSQLDailyTokenUsageLedger(lambda: settlement)

        usage = ledger.settle("reservation-overrun", 90, 30, now=STAMP)

        self.assertEqual(usage["total_tokens"], 120)
        terminal = next(
            params for statement, params in settlement.statements
            if statement.startswith("insert into provider_token_reservation_events")
        )
        self.assertEqual(terminal[5], 120)
        self.assertEqual(terminal[-2], settlement.usage_event_id)
        self.assertIsNone(terminal[-1])
        self.assertEqual(settlement.commits, 1)
        self.assertEqual(settlement.rollbacks, 0)

        after_overrun = FakeConnection(usage=(120, 0), reserved=(0,))
        blocked = PostgreSQLDailyTokenUsageLedger(lambda: after_overrun)
        with self.assertRaises(DailyTokenBudgetExceeded):
            blocked.reserve("provider-overrun", "model-a", 100, 1, now=STAMP)
        self.assertFalse(any(
            statement.startswith("insert into provider_token_reservations")
            for statement, _ in after_overrun.statements
        ))
        self.assertEqual(after_overrun.commits, 0)
        self.assertEqual(after_overrun.rollbacks, 1)

    def test_settlement_fails_closed_when_database_returns_no_usage_event_id(self):
        connection = FakeConnection(
            reservation=("provider-a", "model-a", date(2026, 12, 20), 250),
            usage_event_id=None,
        )
        ledger = PostgreSQLDailyTokenUsageLedger(lambda: connection)

        with self.assertRaisesRegex(RuntimeError, "Could not settle daily token reservation"):
            ledger.settle("reservation-1", 10, 5, now=STAMP)

        statements = [statement for statement, _ in connection.statements]
        self.assertTrue(any(
            statement.startswith("insert into provider_daily_token_events")
            and "returning event_id" in statement
            for statement in statements
        ))
        self.assertFalse(any(
            statement.startswith("insert into provider_token_reservation_events")
            for statement, _ in connection.statements
        ))
        self.assertEqual(connection.commits, 0)
        self.assertEqual(connection.rollbacks, 1)
        self.assertTrue(connection.closed)

    def test_dispatch_intent_is_locked_and_persisted_before_adapter_call(self):
        connection = FakeConnection(
            reservation=("provider-a", "model-a", date(2026, 12, 20), "attempt-7"),
        )
        ledger = PostgreSQLDailyTokenUsageLedger(lambda: connection)

        ledger.mark_dispatch_intent("reservation-1", now=STAMP)

        statements = [statement for statement, _ in connection.statements]
        lock_index = next(i for i, statement in enumerate(statements)
                          if statement.startswith("select provider_id,model_id,utc_date,attempt_id"))
        budget_index = next(i for i, statement in enumerate(statements)
                            if statement.startswith("select provider_id from provider_token_budget_guard"))
        event_index = next(i for i, statement in enumerate(statements)
                           if statement.startswith("insert into provider_token_reservation_events"))
        self.assertLess(lock_index, budget_index)
        self.assertLess(budget_index, event_index)
        self.assertIn("for update", statements[lock_index])
        self.assertEqual(connection.statements[event_index][1][-1], "attempt-7")
        self.assertEqual(connection.commits, 1)
        self.assertEqual(connection.rollbacks, 0)

    def test_safe_release_refuses_reservations_with_dispatch_intent(self):
        connection = FakeConnection(
            reservation=("provider-a", "model-a", date(2026, 12, 20), "attempt-8"),
            dispatch_row=(1,),
        )
        ledger = PostgreSQLDailyTokenUsageLedger(lambda: connection)

        self.assertFalse(ledger.release_not_dispatched("reservation-1", now=STAMP))

        statements = [statement for statement, _ in connection.statements]
        self.assertTrue(any("for update" in statement for statement in statements))
        self.assertFalse(any(
            statement.startswith("insert into provider_token_reservation_events")
            for statement in statements
        ))
        self.assertEqual(connection.commits, 0)
        self.assertEqual(connection.rollbacks, 1)

    def test_confirmed_not_sent_release_requires_journal_evidence_and_is_retry_safe(self):
        connection = FakeConnection(
            reservation=("provider-a", "model-a", date(2026, 12, 20), "attempt-9"),
        )
        ledger = PostgreSQLDailyTokenUsageLedger(lambda: connection)

        released = ledger.release_confirmed_not_sent("reservation-9", now=STAMP)

        self.assertTrue(released)
        sql = " ".join(statement for statement, _ in connection.statements)
        self.assertIn("from provider_request_events started", sql)
        self.assertIn("terminal.event_type='not_sent'", sql)
        self.assertIn("started.provider_id=%s", sql)
        self.assertIn("started.model_id=%s", sql)
        self.assertIn("(started.occurred_at at time zone 'utc')::date=%s", sql)
        terminal = next(
            (statement, params) for statement, params in connection.statements
            if statement.startswith("insert into provider_token_reservation_events")
        )
        self.assertIn("'not_sent'", terminal[0])
        self.assertEqual(terminal[1][-1], "attempt-9")
        self.assertTrue(any(
            statement.startswith("delete from provider_token_reservations")
            for statement, _ in connection.statements
        ))
        self.assertEqual(connection.commits, 1)
        self.assertEqual(connection.rollbacks, 0)

    def test_confirmed_not_sent_release_fails_closed_without_matching_journal_row(self):
        connection = FakeConnection(
            reservation=("provider-a", "model-a", date(2026, 12, 20), "attempt-10"),
            journal_row=None,
        )
        ledger = PostgreSQLDailyTokenUsageLedger(lambda: connection)

        self.assertFalse(ledger.release_confirmed_not_sent("reservation-10", now=STAMP))

        self.assertFalse(any(
            statement.startswith("insert into provider_token_reservation_events")
            for statement, _ in connection.statements
        ))
        self.assertFalse(any(
            statement.startswith("delete from provider_token_reservations")
            for statement, _ in connection.statements
        ))
        self.assertEqual(connection.commits, 0)
        self.assertEqual(connection.rollbacks, 1)

    def test_record_returns_usage_from_same_transaction_connection(self):
        connection = FakeConnection(usage_summary=(1, 0, 10, 5))
        calls = []

        def connect():
            calls.append(True)
            return connection

        ledger = PostgreSQLDailyTokenUsageLedger(connect)
        usage = ledger.record("provider-a", "model-a", 10, 5, now=STAMP)

        self.assertEqual(len(calls), 1)
        self.assertEqual(usage["attempts"], 1)
        self.assertEqual(usage["input_tokens"], 10)
        self.assertEqual(usage["output_tokens"], 5)
        self.assertEqual(usage["total_tokens"], 15)
        statements = [statement for statement, _ in connection.statements]
        write_index = next(i for i, item in enumerate(statements)
                           if item.startswith("insert into provider_daily_token_events"))
        summary_index = next(i for i, item in enumerate(statements)
                             if item.startswith("select count(*)"))
        self.assertGreater(summary_index, write_index)
        self.assertEqual(connection.commits, 1)
        self.assertEqual(connection.rollbacks, 0)
        self.assertTrue(connection.closed)

    def test_invalid_partial_token_counts_are_rejected(self):
        calls = []
        ledger = PostgreSQLDailyTokenUsageLedger(lambda: calls.append(True))
        with self.assertRaises(ValueError):
            ledger.settle("reservation-1", 10, None, now=STAMP)
        self.assertEqual(calls, [])


if __name__ == "__main__":
    unittest.main()
