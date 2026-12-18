import json
import sqlite3
import tempfile
import unittest
from pathlib import Path

from orchestrator.dashboard import build_dashboard, dashboard_json
from orchestrator.token_quota import DailyTokenUsageLedger


class DashboardTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.path = Path(self.temp.name) / "operations.sqlite"

    def tearDown(self):
        self.temp.cleanup()

    def test_empty_database_reports_unavailable_components(self):
        with sqlite3.connect(self.path):
            pass
        report = build_dashboard(self.path)
        self.assertEqual(report["schema"], 1)
        for key in ("queue", "runs", "providers", "approvals", "pricing", "benchmarks"):
            self.assertFalse(report[key]["available"])

    def test_aggregates_metadata_without_exposing_sensitive_content_or_writing(self):
        secret_prompt = "DO_NOT_EXPOSE_PROMPT_123"
        secret_completion = "DO_NOT_EXPOSE_COMPLETION_456"
        with sqlite3.connect(self.path) as db:
            db.executescript("""
                CREATE TABLE queued_tasks(task_id TEXT, status TEXT);
                CREATE TABLE queue_events(event_id INTEGER);
                CREATE TABLE task_runs(task_id TEXT, workflow_json TEXT);
                CREATE TABLE artifacts(artifact_id TEXT, content TEXT);
                CREATE TABLE provider_usage_events(
                    event_id INTEGER, outcome TEXT, input_tokens INTEGER, output_tokens INTEGER,
                    provider_id TEXT, model_id TEXT
                );
                CREATE TABLE approval_events(
                    approval_id INTEGER, task_id TEXT, stage TEXT, approved INTEGER
                );
                CREATE TABLE model_price_records(price_id INTEGER);
                CREATE TABLE benchmark_campaigns(campaign_id TEXT);
            """)
            db.executemany("INSERT INTO queued_tasks VALUES (?,?)", [
                ("a", "pending"), ("b", "claimed"), ("c", "blocked"),
            ])
            db.executemany("INSERT INTO queue_events VALUES (?)", [(1,), (2,)])
            db.execute("INSERT INTO task_runs VALUES (?,?)", ("run-1", json.dumps({"phase":"QA"})))
            db.execute("INSERT INTO artifacts VALUES (?,?)", ("artifact-1", secret_completion))
            db.executemany("INSERT INTO provider_usage_events VALUES (?,?,?,?,?,?)", [
                (1, "success", 100, 40, "p", "m"),
                (2, "provider_error", None, None, "p", "m"),
            ])
            db.executemany("INSERT INTO approval_events VALUES (?,?,?,?)", [
                (1, "task-a", "plan", 1), (2, "task-a", "plan", 0),
                (3, "task-b", "implementation", 1),
            ])
            db.execute("INSERT INTO model_price_records VALUES (1)")
            db.execute("INSERT INTO benchmark_campaigns VALUES ('campaign-1')")
            db.commit()

        before = self.path.read_bytes()
        report = build_dashboard(self.path)
        after = self.path.read_bytes()
        self.assertEqual(before, after)
        self.assertEqual(report["queue"]["status_counts"]["pending"], 1)
        self.assertEqual(report["queue"]["status_counts"]["claimed"], 1)
        self.assertEqual(report["queue"]["status_counts"]["blocked"], 1)
        self.assertEqual(report["queue"]["journal_events"], 2)
        self.assertEqual(report["runs"]["by_phase"], {"QA": 1})
        self.assertEqual(report["providers"]["attempts"], 2)
        self.assertEqual(report["providers"]["errors"], 1)
        self.assertEqual(report["providers"]["input_tokens"], 100)
        self.assertEqual(report["providers"]["output_tokens"], 40)
        self.assertEqual(report["approvals"]["latest_decisions"], {"approved": 1, "rejected": 1})
        self.assertIsNone(report["approvals"]["pending_count"])
        rendered = dashboard_json(self.path)
        self.assertEqual(rendered, dashboard_json(self.path))
        self.assertNotIn(secret_prompt, rendered)
        self.assertNotIn(secret_completion, rendered)
        self.assertNotIn("provider_id", rendered)
        self.assertNotIn("model_id", rendered)

    def test_read_only_connection_rejects_mutation(self):
        with sqlite3.connect(self.path):
            pass
        from orchestrator.dashboard import _tables
        uri = self.path.resolve().as_uri() + "?mode=ro"
        db = sqlite3.connect(uri, uri=True)
        try:
            with self.assertRaises(sqlite3.OperationalError):
                db.execute("CREATE TABLE forbidden(value TEXT)")
        finally:
            db.close()

    def test_dashboard_reports_aggregate_token_budget_and_fails_closed(self):
        with DailyTokenUsageLedger(self.path) as ledger:
            ledger.configure_limit("provider-a", "model-a", 100)
            ledger.record("provider-a", "model-a", 30, 20)
        report = build_dashboard(self.path)
        budget = report["daily_token_budget"]
        self.assertTrue(budget["available"])
        self.assertEqual(budget["configured_limit_tokens"], 100)
        self.assertEqual(budget["used_exact_tokens"], 50)
        self.assertEqual(budget["remaining_tokens"], 50)
        self.assertEqual(budget["enforcement_state"], "metered")

        with DailyTokenUsageLedger(self.path) as ledger:
            ledger.record("provider-a", "model-a", None, None)
        report = build_dashboard(self.path)
        self.assertIsNone(report["daily_token_budget"]["remaining_tokens"])
        self.assertEqual(report["daily_token_budget"]["enforcement_state"], "paused_unmetered_usage")


    def test_dashboard_deducts_active_token_reservations(self):
        with DailyTokenUsageLedger(self.path) as ledger:
            ledger.configure_limit("provider-a", "model-a", 100)
            ledger.record("provider-a", "model-a", 10, 10)
            ledger.reserve("provider-a", "model-a", 100, 50)
        budget = build_dashboard(self.path)["daily_token_budget"]
        self.assertEqual(budget["used_exact_tokens"], 20)
        self.assertEqual(budget["reserved_tokens"], 50)
        self.assertEqual(budget["remaining_tokens"], 30)
if __name__ == "__main__":
    unittest.main()
