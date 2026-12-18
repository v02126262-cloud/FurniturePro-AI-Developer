import sqlite3
import tempfile
import unittest
from pathlib import Path

from orchestrator.providers import (
    AdapterResponse, GenerationRequest, ProviderConfig, ProviderError, ProviderGateway,
)
from orchestrator.provider_usage import SQLiteProviderUsageLedger


class FixtureAdapter:
    provider_id = "offline"
    model_id = "fixture"

    def __init__(self, output=None, error=None):
        self.output = output
        self.error = error

    def generate(self, request):
        if self.error:
            raise self.error
        return self.output


class ProviderUsageLedgerTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.path = Path(self.temp.name) / "usage.sqlite"

    def tearDown(self):
        self.temp.cleanup()

    def test_records_success_without_storing_prompt_or_completion(self):
        prompt = "private prompt content"
        completion = "private completion content"
        with SQLiteProviderUsageLedger(self.path) as ledger:
            gateway = ProviderGateway(
                ProviderConfig(free_tier_only=False, "offline", "fixture"),
                FixtureAdapter(completion), telemetry_ledger=ledger,
            )
            result = gateway.generate(GenerationRequest("COORDINATOR", prompt))
            self.assertEqual(result.output_chars, len(completion))
            events = ledger.list_events()
            self.assertEqual(len(events), 1)
            event = events[0]
            self.assertEqual(event["provider_id"], "offline")
            self.assertEqual(event["model_id"], "fixture")
            self.assertEqual(event["role"], "COORDINATOR")
            self.assertEqual(event["input_chars"], len(prompt))
            self.assertEqual(event["output_chars"], len(completion))
            self.assertEqual(event["outcome"], "success")
            self.assertIsNone(event["input_tokens"])
            self.assertIsNone(event["output_tokens"])
            self.assertNotIn(prompt, str(event))
            self.assertNotIn(completion, str(event))

    def test_persists_provider_reported_token_counts(self):
        with SQLiteProviderUsageLedger(self.path) as ledger:
            gateway = ProviderGateway(
                ProviderConfig(free_tier_only=False, "offline", "fixture"),
                FixtureAdapter(AdapterResponse("tokenized answer", 321, 87)),
                telemetry_ledger=ledger,
            )
            result = gateway.generate(GenerationRequest("QA_ENGINEER", "bounded prompt"))
            event = ledger.list_events()[0]
            self.assertEqual(result.input_tokens, 321)
            self.assertEqual(result.output_tokens, 87)
            self.assertEqual(event["input_tokens"], 321)
            self.assertEqual(event["output_tokens"], 87)

    def test_rejects_non_text_adapter_output_cleanly(self):
        with SQLiteProviderUsageLedger(self.path) as ledger:
            gateway = ProviderGateway(
                ProviderConfig(free_tier_only=False, "offline", "fixture"),
                FixtureAdapter(output={"unexpected": "object"}),
                telemetry_ledger=ledger,
            )
            with self.assertRaises(ProviderError):
                gateway.generate(GenerationRequest("QA_ENGINEER", "bounded prompt"))
            event = ledger.list_events()[0]
            self.assertEqual(event["outcome"], "output_rejected")
            self.assertEqual(event["error_type"], "OutputTypeError")

    def test_migrates_existing_ledger_with_additive_nullable_columns(self):
        import sqlite3
        connection = sqlite3.connect(self.path)
        connection.execute("""
            CREATE TABLE provider_usage_events (
                event_id INTEGER PRIMARY KEY AUTOINCREMENT,
                occurred_at TEXT NOT NULL, provider_id TEXT NOT NULL,
                model_id TEXT NOT NULL, role TEXT NOT NULL,
                input_chars INTEGER NOT NULL, output_chars INTEGER NOT NULL,
                outcome TEXT NOT NULL, error_type TEXT
            )
        """)
        connection.commit()
        connection.close()
        with SQLiteProviderUsageLedger(self.path) as ledger:
            columns = {row["name"] for row in ledger._connection.execute(
                "PRAGMA table_info(provider_usage_events)"
            )}
            self.assertIn("input_tokens", columns)
            self.assertIn("output_tokens", columns)

    def test_provider_failure_is_recorded_without_error_message(self):
        with SQLiteProviderUsageLedger(self.path) as ledger:
            gateway = ProviderGateway(
                ProviderConfig(free_tier_only=False, "offline", "fixture"),
                FixtureAdapter(error=RuntimeError("secret-bearing error")),
                telemetry_ledger=ledger,
            )
            with self.assertRaises(ProviderError):
                gateway.generate(GenerationRequest("QA_ENGINEER", "bounded prompt"))
            event = ledger.list_events()[0]
            self.assertEqual(event["outcome"], "provider_error")
            self.assertEqual(event["error_type"], "RuntimeError")
            self.assertNotIn("secret-bearing", str(event))

    def test_events_are_append_only(self):
        with SQLiteProviderUsageLedger(self.path) as ledger:
            event_id = ledger.record_attempt(
                provider_id="offline", model_id="fixture", role="QA",
                input_chars=10, output_chars=20, outcome="success",
            )
            with self.assertRaises(sqlite3.IntegrityError):
                ledger._connection.execute(
                    "UPDATE provider_usage_events SET output_chars = 999 WHERE event_id = ?",
                    (event_id,),
                )
            with self.assertRaises(sqlite3.IntegrityError):
                ledger._connection.execute(
                    "DELETE FROM provider_usage_events WHERE event_id = ?", (event_id,)
                )

    def test_provider_filter_and_separate_provider_events(self):
        with SQLiteProviderUsageLedger(self.path) as ledger:
            for provider in ("offline", "openrouter"):
                ledger.record_attempt(
                    provider_id=provider, model_id="fixture", role="QA",
                    input_chars=1, output_chars=2, outcome="success",
                )
            self.assertEqual(len(ledger.list_events(provider_id="openrouter")), 1)
            self.assertEqual(len(ledger.list_events()), 2)

    def test_rejects_naive_timestamp_and_invalid_counts(self):
        from datetime import datetime
        with SQLiteProviderUsageLedger(self.path) as ledger:
            with self.assertRaises(ValueError):
                ledger.record_attempt(
                    provider_id="offline", model_id="fixture", role="QA",
                    input_chars=-1, output_chars=0, outcome="success",
                )
            with self.assertRaises(ValueError):
                ledger.record_attempt(
                    provider_id="offline", model_id="fixture", role="QA",
                    input_chars=1, output_chars=0, outcome="success",
                    now=datetime(2026, 12, 19),
                )


if __name__ == "__main__":
    unittest.main()
