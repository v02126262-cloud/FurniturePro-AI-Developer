import contextlib
import io
import json
import sqlite3
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path

from orchestrator.pricing import (
    PricingError, SQLiteModelPriceBook, build_token_cost_report, main,
)
from orchestrator.provider_usage import SQLiteProviderUsageLedger


class TokenCostReportTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.path = Path(self.temp.name) / "usage.sqlite"

    def tearDown(self):
        self.temp.cleanup()

    def test_uses_provider_tokens_and_effective_dated_source_rates(self):
        event_time = datetime(2026, 12, 19, 10, tzinfo=timezone.utc)
        with SQLiteProviderUsageLedger(self.path) as ledger:
            ledger.record_attempt(
                provider_id="provider-a", model_id="model-v2", role="QA",
                input_chars=200, output_chars=100, input_tokens=1000,
                output_tokens=500, outcome="success", now=event_time,
            )
            ledger.record_attempt(
                provider_id="provider-a", model_id="model-v2", role="QA",
                input_chars=100, output_chars=0, input_tokens=None,
                output_tokens=None, outcome="provider_error", now=event_time,
            )
        with SQLiteModelPriceBook(self.path) as book:
            book.add_price(
                provider_id="provider-a", model_id="model-v2",
                input_usd_per_million="1", output_usd_per_million="2",
                effective_from=datetime(2026, 12, 1, tzinfo=timezone.utc),
                verified_at=datetime(2026, 12, 19, 9, tzinfo=timezone.utc),
                source_name="Verified pricing page",
                source_url="https://provider.example/pricing",
            )
            book.add_price(
                provider_id="provider-a", model_id="model-v2",
                input_usd_per_million="2", output_usd_per_million="4",
                effective_from=datetime(2026, 12, 19, 9, tzinfo=timezone.utc),
                verified_at=datetime(2026, 12, 19, 9, tzinfo=timezone.utc),
                source_name="Updated verified pricing page",
                source_url="https://provider.example/pricing",
            )
        report = build_token_cost_report(self.path)
        self.assertEqual(report["event_count"], 2)
        self.assertEqual(report["priced_events"], 1)
        self.assertEqual(report["unpriced_events"], 1)
        self.assertEqual(report["total_cost_usd"], "0.00400000")
        self.assertEqual(report["models"][0]["input_tokens"], 1000)
        self.assertEqual(report["models"][0]["output_tokens"], 500)

    def test_zero_rate_requires_explicit_source_record(self):
        now = datetime(2026, 12, 19, tzinfo=timezone.utc)
        with SQLiteProviderUsageLedger(self.path) as ledger:
            ledger.record_attempt(
                provider_id="free-provider", model_id="free-model", role="QA",
                input_chars=10, output_chars=10, input_tokens=10,
                output_tokens=10, outcome="success", now=now,
            )
        with SQLiteModelPriceBook(self.path) as book:
            book.add_price(
                provider_id="free-provider", model_id="free-model",
                input_usd_per_million="0", output_usd_per_million="0",
                effective_from=datetime(2026, 12, 1, tzinfo=timezone.utc),
                verified_at=now, source_name="Official free-tier pricing",
                source_url="https://provider.example/free-pricing",
            )
        self.assertEqual(build_token_cost_report(self.path)["total_cost_usd"], "0.00000000")

    def test_missing_pricebook_or_missing_token_usage_remains_unpriced(self):
        with SQLiteProviderUsageLedger(self.path) as ledger:
            ledger.record_attempt(
                provider_id="provider-a", model_id="model-a", role="QA",
                input_chars=10, output_chars=5, outcome="success",
            )
        report = build_token_cost_report(self.path)
        self.assertEqual(report["unpriced_events"], 1)
        self.assertEqual(report["total_cost_usd"], "0.00000000")

    def test_cli_prints_json_without_modifying_database(self):
        with SQLiteProviderUsageLedger(self.path):
            pass
        before = self.path.read_bytes()
        output = io.StringIO()
        with contextlib.redirect_stdout(output):
            result = main(["--db", str(self.path)])
        self.assertEqual(result, 0)
        self.assertEqual(json.loads(output.getvalue())["event_count"], 0)
        self.assertEqual(self.path.read_bytes(), before)

    def test_cli_requires_explicit_database(self):
        output = io.StringIO()
        errors = io.StringIO()
        with contextlib.redirect_stdout(output), contextlib.redirect_stderr(errors):
            result = main(["--db", str(self.path.parent / "not-found.sqlite")])
        self.assertEqual(result, 2)
        self.assertEqual(output.getvalue(), "")
        self.assertIn("token cost report failed", errors.getvalue())

    def test_price_records_are_append_only(self):
        now = datetime(2026, 12, 19, tzinfo=timezone.utc)
        with SQLiteModelPriceBook(self.path) as book:
            price_id = book.add_price(
                provider_id="provider-a", model_id="model-a",
                input_usd_per_million="0.5", output_usd_per_million="1",
                effective_from=now, verified_at=now, source_name="Pricing",
                source_url="https://provider.example/pricing",
            )
            with self.assertRaises(sqlite3.IntegrityError):
                book._connection.execute(
                    "UPDATE model_price_records SET input_usd_per_million='99' WHERE price_id=?",
                    (price_id,),
                )
            with self.assertRaises(sqlite3.IntegrityError):
                book._connection.execute(
                    "DELETE FROM model_price_records WHERE price_id=?", (price_id,)
                )

    def test_rejects_unverified_or_invalid_rate_inputs(self):
        now = datetime(2026, 12, 19, tzinfo=timezone.utc)
        with SQLiteModelPriceBook(self.path) as book:
            with self.assertRaises(ValueError):
                book.add_price(
                    provider_id="p", model_id="m", input_usd_per_million=0.1,
                    output_usd_per_million="1", effective_from=now, verified_at=now,
                    source_name="Pricing", source_url="https://provider.example/pricing",
                )
            with self.assertRaises(ValueError):
                book.add_price(
                    provider_id="p", model_id="m", input_usd_per_million="1",
                    output_usd_per_million="1", effective_from=now, verified_at=now,
                    source_name="Pricing", source_url="http://provider.example/pricing",
                )
            with self.assertRaises(ValueError):
                book.add_price(
                    provider_id="p", model_id="m", input_usd_per_million="1",
                    output_usd_per_million="1", effective_from=now,
                    verified_at=datetime(2026, 12, 18, tzinfo=timezone.utc),
                    source_name="Pricing", source_url="https://provider.example/pricing",
                )


if __name__ == "__main__":
    unittest.main()
