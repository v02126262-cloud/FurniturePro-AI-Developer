import json
import sqlite3
import tempfile
import unittest
from pathlib import Path

from orchestrator.benchmark_campaign import run_benchmark_campaign
from orchestrator.benchmark_campaign_store import (
    BenchmarkCampaignStoreError, SQLiteBenchmarkCampaignStore,
    campaign_report_json,
)
from orchestrator.providers import ProviderConfig, ProviderGateway


class Adapter:
    provider_id = "offline"
    model_id = "fixture"

    def generate(self, request):
        return "private model completion"


def make_campaign():
    gateway = ProviderGateway(
        ProviderConfig("offline", "fixture", max_requests_per_run=2,
                       max_input_chars=20000, max_output_chars=8000,
                       max_total_chars_per_run=30000, free_tier_only=False),
        Adapter(),
    )
    return run_benchmark_campaign((gateway,), tasks=(
        __import__("orchestrator.engineering_benchmark", fromlist=["BENCHMARK_TASKS"]).BENCHMARK_TASKS[0],
    ))


class BenchmarkCampaignStoreTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.path = Path(self.temp.name) / "campaigns.sqlite"
        self.campaign = make_campaign()

    def tearDown(self):
        self.temp.cleanup()

    def test_round_trip_metadata_without_raw_completion(self):
        report = campaign_report_json(self.campaign)
        self.assertNotIn("private model completion", report)
        with SQLiteBenchmarkCampaignStore(self.path) as store:
            digest = store.save("campaign-001", self.campaign)
            loaded = store.load("campaign-001")
            self.assertEqual(loaded, json.loads(report))
            self.assertEqual(len(digest), 64)
            self.assertEqual(store.list_campaigns()[0]["campaign_id"], "campaign-001")

    def test_duplicate_campaign_id_is_rejected(self):
        with SQLiteBenchmarkCampaignStore(self.path) as store:
            store.save("campaign-001", self.campaign)
            with self.assertRaises(BenchmarkCampaignStoreError):
                store.save("campaign-001", self.campaign)

    def test_records_are_append_only(self):
        with SQLiteBenchmarkCampaignStore(self.path) as store:
            store.save("campaign-001", self.campaign)
            with self.assertRaises(sqlite3.IntegrityError):
                store._connection.execute(
                    "UPDATE benchmark_campaigns SET report_json = '{}' WHERE campaign_id = 'campaign-001'"
                )
            with self.assertRaises(sqlite3.IntegrityError):
                store._connection.execute(
                    "DELETE FROM benchmark_campaigns WHERE campaign_id = 'campaign-001'"
                )

    def test_unknown_campaign_returns_none(self):
        with SQLiteBenchmarkCampaignStore(self.path) as store:
            self.assertIsNone(store.load("missing"))


if __name__ == "__main__":
    unittest.main()
