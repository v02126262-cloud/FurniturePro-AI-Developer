import json
import tempfile
import unittest
from pathlib import Path

from orchestrator.benchmark_analytics import (
    BenchmarkAnalyticsError, analytics_to_json, build_benchmark_analytics,
)
from orchestrator.benchmark_campaign import run_benchmark_campaign
from orchestrator.benchmark_campaign_store import SQLiteBenchmarkCampaignStore
from orchestrator.benchmark_review_store import SQLiteBenchmarkReviewStore
from orchestrator.benchmark_scoring import CriterionScore, score_review
from orchestrator.engineering_benchmark import BENCHMARK_TASKS
from orchestrator.providers import ProviderConfig, ProviderGateway


class Adapter:
    provider_id = "analytics-provider"
    model_id = "analytics-model"

    def __init__(self, output):
        self.output = output

    def generate(self, request):
        return self.output


class BenchmarkAnalyticsTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.path = Path(self.temp.name) / "analytics.sqlite"
        self.task = BENCHMARK_TASKS[0]

    def tearDown(self):
        self.temp.cleanup()

    def save_campaign(self, campaign_id, output):
        gateway = ProviderGateway(
            ProviderConfig(free_tier_only=False, "analytics-provider", "analytics-model",
                           max_requests_per_run=2, max_input_chars=20000,
                           max_output_chars=8000, max_total_chars_per_run=30000),
            Adapter(output),
        )
        campaign = run_benchmark_campaign((gateway,), tasks=(self.task,))
        with SQLiteBenchmarkCampaignStore(self.path) as store:
            store.save(campaign_id, campaign)
        return campaign

    def test_aggregates_campaigns_and_human_reviews_by_model_and_category(self):
        first = self.save_campaign("campaign-1", "answer one")
        second = self.save_campaign("campaign-2", "answer two")
        for campaign_id, campaign in (("campaign-1", first), ("campaign-2", second)):
            observation = campaign.executions[0].observation
            review = score_review(
                self.task, provider_id=observation.provider_id,
                model_id=observation.model_id, output_digest=observation.output_digest,
                reviewer_id="reviewer-" + campaign_id,
                scores=tuple(CriterionScore(item.criterion_id, 4) for item in self.task.rubric),
            )
            with SQLiteBenchmarkReviewStore(self.path) as store:
                store.save_review(campaign_id, review)
        report = build_benchmark_analytics(self.path)
        self.assertEqual(report["campaign_count"], 2)
        self.assertEqual(report["observation_count"], 2)
        self.assertEqual(len(report["models"]), 1)
        model = report["models"][0]
        self.assertEqual(model["successful"], 2)
        self.assertEqual(model["human_review_count"], 2)
        self.assertEqual(model["average_human_score"], 80.0)
        self.assertEqual(model["tasks_with_different_outputs"], 1)
        self.assertEqual(report["categories"][0]["category"], self.task.category)
        self.assertEqual(json.loads(analytics_to_json(report)), report)

    def test_missing_database_is_rejected(self):
        with self.assertRaises(BenchmarkAnalyticsError):
            build_benchmark_analytics(self.path)

    def test_read_only_analytics_does_not_change_history(self):
        self.save_campaign("campaign-1", "answer one")
        before = self.path.read_bytes()
        build_benchmark_analytics(self.path)
        after = self.path.read_bytes()
        self.assertEqual(before, after)


if __name__ == "__main__":
    unittest.main()
