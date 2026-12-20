import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

from orchestrator.quota_ledger import DailyQuotaExceeded, DailyUsageLedger
from storage_contracts import assert_request_quota_contract


class DailyUsageLedgerTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.path = Path(self.temp.name) / "quota.sqlite"
        self.now = datetime(2026, 12, 18, 12, 0, tzinfo=timezone.utc)

    def tearDown(self):
        self.temp.cleanup()

    def test_reserves_until_daily_limit(self):
        with DailyUsageLedger(self.path) as ledger:
            self.assertEqual(ledger.reserve("openrouter", 2, self.now), 1)
            self.assertEqual(ledger.reserve("openrouter", 2, self.now), 2)
            with self.assertRaises(DailyQuotaExceeded):
                ledger.reserve("openrouter", 2, self.now)

    def test_separate_connections_share_the_same_counter(self):
        first = DailyUsageLedger(self.path)
        second = DailyUsageLedger(self.path)
        try:
            self.assertEqual(first.reserve("openrouter", 2, self.now), 1)
            self.assertEqual(second.reserve("openrouter", 2, self.now), 2)
            with self.assertRaises(DailyQuotaExceeded):
                first.reserve("openrouter", 2, self.now)
        finally:
            first.close()
            second.close()

    def test_utc_day_rollover_resets_counter(self):
        with DailyUsageLedger(self.path) as ledger:
            ledger.reserve("openrouter", 1, self.now)
            next_day = self.now + timedelta(days=1)
            self.assertEqual(ledger.reserve("openrouter", 1, next_day), 1)

    def test_provider_ids_have_independent_counters(self):
        with DailyUsageLedger(self.path) as ledger:
            self.assertEqual(ledger.reserve("openrouter", 1, self.now), 1)
            self.assertEqual(ledger.reserve("other", 1, self.now), 1)

    def test_rejects_naive_time_and_invalid_limits(self):
        with DailyUsageLedger(self.path) as ledger:
            with self.assertRaises(ValueError):
                ledger.reserve("openrouter", 0, self.now)
            with self.assertRaises(ValueError):
                ledger.reserve("openrouter", 2, datetime(2026, 12, 18))


    def test_shared_request_quota_behavior_contract(self):
        with DailyUsageLedger(self.path) as ledger:
            assert_request_quota_contract(self, ledger, now=self.now)


if __name__ == "__main__":
    unittest.main()
