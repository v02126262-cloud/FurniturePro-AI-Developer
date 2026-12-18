import contextlib
import io
import json
import tempfile
import unittest
from pathlib import Path

from orchestrator.benchmark_campaign import run_benchmark_campaign
from orchestrator.benchmark_campaign_store import SQLiteBenchmarkCampaignStore
from orchestrator.benchmark_report import build_quality_report, main
from orchestrator.engineering_benchmark import BENCHMARK_TASKS
from orchestrator.providers import ProviderConfig, ProviderGateway


class Adapter:
    provider_id = "report-provider"
    model_id = "report-model"

    def generate(self, request):
        return "bounded report fixture"


class BenchmarkReportTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.path = Path(self.temp.name) / "history.sqlite"
        gateway = ProviderGateway(
            ProviderConfig("report-provider", "report-model", max_requests_per_run=2,
                           max_input_chars=20000, max_output_chars=8000,
                           max_total_chars_per_run=30000, free_tier_only=False),
            Adapter(),
        )
        campaign = run_benchmark_campaign((gateway,), tasks=(BENCHMARK_TASKS[0],))
        with SQLiteBenchmarkCampaignStore(self.path) as store:
            store.save("campaign-report", campaign)

    def tearDown(self):
        self.temp.cleanup()

    def test_builds_unified_report_from_campaign_only_history(self):
        report = build_quality_report(self.path)
        self.assertEqual(report["analytics"]["campaign_count"], 1)
        self.assertEqual(report["trends"]["campaign_count"], 1)
        self.assertEqual(report["trends"]["candidate_regressions"], [])

    def test_cli_prints_json_and_does_not_mutate_database(self):
        before = self.path.read_bytes()
        output = io.StringIO()
        with contextlib.redirect_stdout(output):
            result = main(["--db", str(self.path)])
        self.assertEqual(result, 0)
        decoded = json.loads(output.getvalue())
        self.assertEqual(decoded["analytics"]["campaign_count"], 1)
        self.assertEqual(self.path.read_bytes(), before)

    def test_cli_returns_nonzero_for_missing_database(self):
        output = io.StringIO()
        errors = io.StringIO()
        with contextlib.redirect_stdout(output), contextlib.redirect_stderr(errors):
            result = main(["--db", str(self.path.parent / "missing.sqlite")])
        self.assertEqual(result, 2)
        self.assertEqual(output.getvalue(), "")
        self.assertIn("benchmark report failed", errors.getvalue())


if __name__ == "__main__":
    unittest.main()
