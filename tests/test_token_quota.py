import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

from orchestrator.token_quota import (
    DailyTokenBudgetExceeded, DailyTokenUsageLedger, TokenUsageUnavailable,
)


class DailyTokenUsageLedgerTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.path = Path(self.temp.name) / "tokens.sqlite"
        self.now = datetime(2026, 12, 19, 12, tzinfo=timezone.utc)

    def tearDown(self):
        self.temp.cleanup()

    def test_transaction_scoped_reservation_leaves_commit_to_caller(self):
        from orchestrator.token_quota import reserve_token_budget_in_transaction

        with DailyTokenUsageLedger(self.path) as ledger:
            db = ledger._connection
            db.execute("BEGIN IMMEDIATE")
            reservation = reserve_token_budget_in_transaction(
                db, "p-tx", "m", 100, 40, self.now, attempt_id="attempt-tx"
            )
            self.assertTrue(db.in_transaction)
            db.rollback()
            self.assertEqual(
                db.execute("SELECT COUNT(*) FROM provider_token_reservations").fetchone()[0], 0
            )
            self.assertEqual(
                db.execute("SELECT COUNT(*) FROM provider_token_reservation_events").fetchone()[0], 0
            )

    def test_transaction_scoped_reservation_commits_with_caller(self):
        from orchestrator.token_quota import reserve_token_budget_in_transaction

        with DailyTokenUsageLedger(self.path) as ledger:
            db = ledger._connection
            db.execute("BEGIN IMMEDIATE")
            reservation = reserve_token_budget_in_transaction(
                db, "p-tx-commit", "m", 100, 40, self.now, attempt_id="attempt-tx-commit"
            )
            self.assertTrue(db.in_transaction)
            db.commit()
            self.assertEqual(
                db.execute(
                    "SELECT COUNT(*) FROM provider_token_reservation_events "
                    "WHERE reservation_id=? AND event_type='reserved'", (reservation,)
                ).fetchone()[0], 1
            )


    def test_transaction_scoped_reservation_supports_default_sqlite_row_factory(self):
        import sqlite3
        from orchestrator.token_quota import reserve_token_budget_in_transaction

        # Initialize the ledger schema, then use an ordinary sqlite3 connection
        # with its default tuple rows, as a caller-owned coordinator may do.
        with DailyTokenUsageLedger(self.path):
            pass
        db = sqlite3.connect(self.path)
        try:
            db.execute("BEGIN IMMEDIATE")
            reservation = reserve_token_budget_in_transaction(
                db, "p-default-row", "m", 100, 40, self.now,
                attempt_id="attempt-default-row",
            )
            self.assertTrue(db.in_transaction)
            db.rollback()
            self.assertEqual(
                db.execute(
                    "SELECT COUNT(*) FROM provider_token_reservations WHERE reservation_id=?",
                    (reservation,),
                ).fetchone()[0],
                0,
            )
        finally:
            db.close()

    def test_exact_usage_and_remaining_budget(self):
        with DailyTokenUsageLedger(self.path) as ledger:
            ledger.record("p", "m", 100, 50, self.now)
            state = ledger.check_available("p", "m", 200, self.now)
            self.assertEqual(state["total_tokens"], 150)
            self.assertEqual(state["remaining_tokens"], 50)
            ledger.record("p", "m", 30, 20, self.now)
            with self.assertRaises(DailyTokenBudgetExceeded):
                ledger.check_available("p", "m", 200, self.now)

    def test_check_available_subtracts_active_reservations(self):
        with DailyTokenUsageLedger(self.path) as ledger:
            ledger.record("p", "m", 20, 0, self.now)
            ledger.reserve("p", "m", 100, 30, self.now)
            available = ledger.check_available("p", "m", 100, self.now)
        self.assertEqual(available["total_tokens"], 20)
        self.assertEqual(available["reserved_tokens"], 30)
        self.assertEqual(available["remaining_tokens"], 50)

    def test_unmetered_attempt_fails_closed(self):
        with DailyTokenUsageLedger(self.path) as ledger:
            ledger.record("p", "m", None, None, self.now)
            with self.assertRaises(TokenUsageUnavailable):
                ledger.check_available("p", "m", 1000, self.now)

    def test_models_and_utc_days_are_separate(self):
        with DailyTokenUsageLedger(self.path) as ledger:
            ledger.record("p", "m1", 10, 5, self.now)
            self.assertEqual(ledger.usage("p", "m2", self.now)["total_tokens"], 0)
            tomorrow = self.now + timedelta(days=1)
            self.assertEqual(ledger.usage("p", "m1", tomorrow)["total_tokens"], 0)

    def test_events_are_immutable(self):
        with DailyTokenUsageLedger(self.path) as ledger:
            ledger.record("p", "m", 1, 1, self.now)
        with DailyTokenUsageLedger(self.path):
            import sqlite3
            db = sqlite3.connect(self.path)
            try:
                with self.assertRaises(sqlite3.IntegrityError):
                    db.execute("UPDATE provider_daily_token_events SET input_tokens=0")
            finally:
                db.close()

    def test_rejects_partial_or_invalid_counts_and_naive_time(self):
        with DailyTokenUsageLedger(self.path) as ledger:
            with self.assertRaises(ValueError):
                ledger.record("p", "m", 1, None, self.now)
            with self.assertRaises(ValueError):
                ledger.record("p", "m", -1, 0, self.now)
            with self.assertRaises(ValueError):
                ledger.usage("p", "m", datetime(2026, 12, 19))


    def test_reservations_are_atomic_and_settlement_uses_exact_usage(self):
        with DailyTokenUsageLedger(self.path) as ledger:
            first = ledger.reserve("p", "m", 100, 60, self.now)
            with self.assertRaises(DailyTokenBudgetExceeded):
                ledger.reserve("p", "m", 100, 50, self.now)
            state = ledger.settle(first, 20, 10, self.now)
            self.assertEqual(state["total_tokens"], 30)
            second = ledger.reserve("p", "m", 100, 60, self.now)
            ledger.settle(second, 30, 30, self.now)
            with self.assertRaises(DailyTokenBudgetExceeded):
                ledger.reserve("p", "m", 100, 50, self.now)

    def test_settlement_records_usage_above_reserved_capacity_and_blocks_new_reservations(self):
        with DailyTokenUsageLedger(self.path) as ledger:
            reservation = ledger.reserve("p-overrun", "m", 100, 60, self.now)
            usage = ledger.settle(reservation, 90, 30, self.now)

            self.assertEqual(usage["total_tokens"], 120)
            self.assertEqual(usage["unmetered_attempts"], 0)
            with self.assertRaises(DailyTokenBudgetExceeded):
                ledger.reserve("p-overrun", "m", 100, 1, self.now)
            with self.assertRaises(DailyTokenBudgetExceeded):
                ledger.check_available("p-overrun", "m", 100, self.now)

    def test_stale_caller_cannot_bypass_lowered_persisted_policy(self):
        with DailyTokenUsageLedger(self.path) as ledger:
            ledger.configure_limit("p", "m", 80, self.now)
            ledger.record("p", "m", 60, 0, self.now)
            available = ledger.check_available("p", "m", 100, self.now)
            self.assertEqual(available["daily_limit"], 80)
            self.assertEqual(available["remaining_tokens"], 20)
            with self.assertRaises(DailyTokenBudgetExceeded):
                ledger.reserve("p", "m", 100, 30, self.now)

    def test_unknown_settlement_pauses_later_reservations(self):
        with DailyTokenUsageLedger(self.path) as ledger:
            reservation = ledger.reserve("p", "m", 100, 80, self.now)
            ledger.settle(reservation, None, None, self.now)
            with self.assertRaises(TokenUsageUnavailable):
                ledger.reserve("p", "m", 100, 10, self.now)

    def test_unsettled_reservation_remains_reserved_after_reopen(self):
        with DailyTokenUsageLedger(self.path) as ledger:
            ledger.reserve("p", "m", 100, 80, self.now)
        with DailyTokenUsageLedger(self.path) as ledger:
            with self.assertRaises(DailyTokenBudgetExceeded):
                ledger.reserve("p", "m", 100, 30, self.now)

    def test_two_connections_cannot_overreserve_daily_budget(self):
        from concurrent.futures import ThreadPoolExecutor
        with DailyTokenUsageLedger(self.path):
            pass
        def attempt(_):
            with DailyTokenUsageLedger(self.path) as ledger:
                try:
                    return ledger.reserve("p", "m", 100, 60, self.now)
                except DailyTokenBudgetExceeded:
                    return None
        with ThreadPoolExecutor(max_workers=2) as pool:
            results = list(pool.map(attempt, (1, 2)))
        self.assertEqual(sum(value is not None for value in results), 1)
        with DailyTokenUsageLedger(self.path) as ledger:
            count = ledger._connection.execute("SELECT COUNT(*) FROM provider_token_reservations").fetchone()[0]
        self.assertEqual(count, 1)


    def test_reservation_lifecycle_rejects_duplicate_start_and_terminal_events(self):
        import sqlite3
        with DailyTokenUsageLedger(self.path) as ledger:
            reservation = ledger.reserve("p-life", "m", 100, 40, self.now)
            db = ledger._connection
            with self.assertRaises(sqlite3.IntegrityError):
                db.execute(
                    """INSERT INTO provider_token_reservation_events
                       (reservation_id,provider_id,model_id,utc_date,event_type,token_count,recorded_at)
                       VALUES (?,?,?,?,?,?,?)""",
                    (reservation, "p-life", "m", self.now.date().isoformat(),
                     "reserved", 40, self.now.isoformat()),
                )
            # Clear SQLite's implicit transaction after the expected constraint failure.
            db.rollback()
            ledger.settle(reservation, 5, 7, self.now)
            terminal = db.execute(
                """SELECT provider_id,model_id,utc_date,event_type,token_count,recorded_at,usage_event_id
                   FROM provider_token_reservation_events
                   WHERE reservation_id=? AND event_type='settled'""",
                (reservation,),
            ).fetchone()
            with self.assertRaises(sqlite3.IntegrityError):
                db.execute(
                    """INSERT INTO provider_token_reservation_events
                       (reservation_id,provider_id,model_id,utc_date,event_type,token_count,recorded_at,usage_event_id)
                       VALUES (?,?,?,?,?,?,?,?)""",
                    (reservation, *tuple(terminal)),
                )

    def test_active_reservation_cannot_be_deleted_without_terminal_event(self):
        import sqlite3
        with DailyTokenUsageLedger(self.path) as ledger:
            reservation = ledger.reserve("p-delete", "m", 100, 40, self.now)
            with self.assertRaises(sqlite3.IntegrityError):
                ledger._connection.execute(
                    "DELETE FROM provider_token_reservations WHERE reservation_id=?",
                    (reservation,),
                )
            self.assertEqual(
                ledger._connection.execute(
                    "SELECT COUNT(*) FROM provider_token_reservations WHERE reservation_id=?",
                    (reservation,),
                ).fetchone()[0],
                1,
            )

    def test_terminal_event_requires_matching_exact_usage_evidence(self):
        import sqlite3
        with DailyTokenUsageLedger(self.path) as ledger:
            reservation = ledger.reserve("p-evidence", "m", 100, 40, self.now)
            usage = ledger._connection.execute(
                """INSERT INTO provider_daily_token_events
                   (provider_id,model_id,utc_date,input_tokens,output_tokens,metered,recorded_at)
                   VALUES (?,?,?,?,?,?,?)""",
                ("p-evidence", "m", self.now.date().isoformat(), 3, 4, 1, self.now.isoformat()),
            )
            usage_id = usage.lastrowid
            with self.assertRaises(sqlite3.IntegrityError):
                ledger._connection.execute(
                    """INSERT INTO provider_token_reservation_events
                       (reservation_id,provider_id,model_id,utc_date,event_type,token_count,recorded_at,usage_event_id)
                       VALUES (?,?,?,?,?,?,?,?)""",
                    (reservation, "p-evidence", "m", self.now.date().isoformat(),
                     "settled", 99, self.now.isoformat(), usage_id),
                )
            ledger._connection.rollback()
            # The failed statement does not consume the reservation or charge usage.
            self.assertEqual(
                ledger._connection.execute(
                    "SELECT COUNT(*) FROM provider_token_reservations WHERE reservation_id=?",
                    (reservation,),
                ).fetchone()[0],
                1,
            )

    def test_legacy_reservation_event_table_is_upgraded_on_reopen(self):
        import sqlite3
        with DailyTokenUsageLedger(self.path):
            pass
        db = sqlite3.connect(self.path)
        try:
            db.execute("DROP TRIGGER provider_token_reservation_event_validate_insert")
            db.execute("DROP TRIGGER provider_token_reservation_delete_requires_terminal")
            db.execute("DROP INDEX provider_token_reservation_usage_once")
            db.execute("ALTER TABLE provider_token_reservation_events DROP COLUMN usage_event_id")
            db.commit()
        finally:
            db.close()
        with DailyTokenUsageLedger(self.path) as ledger:
            columns = {
                row["name"] for row in ledger._connection.execute(
                    "PRAGMA table_info(provider_token_reservation_events)"
                ).fetchall()
            }
            self.assertIn("usage_event_id", columns)


    def test_linked_reservation_cannot_settle_before_dispatch_intent(self):
        with DailyTokenUsageLedger(self.path) as ledger:
            reservation = ledger.reserve(
                "p-linked-settlement", "m", 100, 60, self.now,
                attempt_id="attempt-linked-settlement",
            )
            with self.assertRaisesRegex(RuntimeError, "Could not settle daily token reservation"):
                ledger.settle(reservation, 20, 10, self.now)

            active = ledger._connection.execute(
                "SELECT reserved_tokens FROM provider_token_reservations WHERE reservation_id=?",
                (reservation,),
            ).fetchone()
            events = ledger._connection.execute(
                "SELECT event_type FROM provider_token_reservation_events "
                "WHERE reservation_id=? ORDER BY event_id",
                (reservation,),
            ).fetchall()
            usage_count = ledger._connection.execute(
                "SELECT COUNT(*) FROM provider_daily_token_events WHERE provider_id=?",
                ("p-linked-settlement",),
            ).fetchone()[0]
            self.assertEqual(active["reserved_tokens"], 60)
            self.assertEqual([row["event_type"] for row in events], ["reserved"])
            self.assertEqual(usage_count, 0)

            ledger.mark_dispatch_intent(reservation, self.now)
            usage = ledger.settle(reservation, 20, 10, self.now)
            self.assertEqual(usage["total_tokens"], 30)

    def test_legacy_unlinked_reservation_can_settle_without_dispatch_marker(self):
        with DailyTokenUsageLedger(self.path) as ledger:
            reservation = ledger.reserve("p-legacy-settlement", "m", 100, 40, self.now)
            usage = ledger.settle(reservation, 12, 8, self.now)
            self.assertEqual(usage["total_tokens"], 20)

    def test_dispatch_marker_prevents_automatic_reservation_release(self):
        import sqlite3
        with DailyTokenUsageLedger(self.path) as ledger:
            reservation = ledger.reserve(
                "p-dispatch", "m", 100, 40, self.now, attempt_id="attempt-1",
            )
            ledger.mark_dispatch_intent(reservation, self.now)
            self.assertFalse(ledger.release_not_dispatched(reservation, self.now))
            self.assertEqual(
                ledger._connection.execute(
                    "SELECT attempt_id FROM provider_token_reservations WHERE reservation_id=?",
                    (reservation,),
                ).fetchone()["attempt_id"],
                "attempt-1",
            )
            with self.assertRaises(sqlite3.IntegrityError):
                ledger._connection.execute(
                    """INSERT INTO provider_token_reservation_events
                       (reservation_id,provider_id,model_id,utc_date,event_type,token_count,recorded_at,attempt_id)
                       VALUES (?,?,?,?, 'not_sent',0,?,?)""",
                    (reservation,"p-dispatch","m",self.now.date().isoformat(),
                     self.now.isoformat(),"attempt-1"),
                )
            ledger._connection.rollback()
            self.assertEqual(
                ledger._connection.execute(
                    "SELECT COUNT(*) FROM provider_token_reservations WHERE reservation_id=?",
                    (reservation,),
                ).fetchone()[0],
                1,
            )

    def test_recovery_releases_only_stale_reservations_without_dispatch_intent(self):
        cutoff = self.now + timedelta(minutes=5)
        with DailyTokenUsageLedger(self.path) as ledger:
            safe = ledger.reserve("p-recovery", "m", 200, 30, self.now, attempt_id="attempt-safe")
            sent = ledger.reserve("p-recovery", "m", 200, 30, self.now, attempt_id="attempt-sent")
            fresh = ledger.reserve("p-recovery", "m", 200, 30, cutoff + timedelta(seconds=1), attempt_id="attempt-fresh")
            ledger.mark_dispatch_intent(sent, self.now)

            released = ledger.recover_not_dispatched(cutoff)

            self.assertEqual(released, (safe,))
            self.assertEqual(ledger.recover_not_dispatched(cutoff), ())
            active = {
                row["reservation_id"] for row in ledger._connection.execute(
                    "SELECT reservation_id FROM provider_token_reservations"
                ).fetchall()
            }
            self.assertEqual(active, {sent, fresh})
            terminal = ledger._connection.execute(
                "SELECT event_type,attempt_id FROM provider_token_reservation_events WHERE reservation_id=? AND event_type='not_sent'",
                (safe,),
            ).fetchone()
            self.assertEqual((terminal["event_type"],terminal["attempt_id"]),("not_sent","attempt-safe"))

    def test_recovery_keeps_legacy_or_unlinked_reservations_fail_closed(self):
        cutoff = self.now + timedelta(minutes=5)
        with DailyTokenUsageLedger(self.path) as ledger:
            reservation = ledger.reserve("p-legacy", "m", 100, 30, self.now)
            self.assertEqual(ledger.recover_not_dispatched(cutoff), ())
            self.assertFalse(ledger.release_not_dispatched(reservation, cutoff))
            self.assertEqual(
                ledger._connection.execute(
                    "SELECT COUNT(*) FROM provider_token_reservations WHERE reservation_id=?",
                    (reservation,),
                ).fetchone()[0],
                1,
            )

    def test_dispatch_recovery_rejects_naive_cutoff(self):
        with DailyTokenUsageLedger(self.path) as ledger:
            with self.assertRaises(ValueError):
                ledger.recover_not_dispatched(datetime(2026, 12, 19))

    def test_shared_token_budget_behavior_contract(self):
        from storage_contracts import assert_token_budget_contract
        with DailyTokenUsageLedger(self.path) as ledger:
            assert_token_budget_contract(self, ledger, now=self.now)
