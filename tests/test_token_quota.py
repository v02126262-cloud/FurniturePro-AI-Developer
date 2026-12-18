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

    def test_exact_usage_and_remaining_budget(self):
        with DailyTokenUsageLedger(self.path) as ledger:
            ledger.record("p", "m", 100, 50, self.now)
            state = ledger.check_available("p", "m", 200, self.now)
            self.assertEqual(state["total_tokens"], 150)
            self.assertEqual(state["remaining_tokens"], 50)
            ledger.record("p", "m", 30, 20, self.now)
            with self.assertRaises(DailyTokenBudgetExceeded):
                ledger.check_available("p", "m", 200, self.now)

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


if __name__ == "__main__":
    unittest.main()
