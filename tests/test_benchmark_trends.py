import json
import tempfile
import unittest
from pathlib import Path

from orchestrator.benchmark_campaign import run_benchmark_campaign
from orchestrator.benchmark_campaign_store import SQLiteBenchmarkCampaignStore
from orchestrator.benchmark_review_store import SQLiteBenchmarkReviewStore
from orchestrator.benchmark_scoring import CriterionScore, score_review
from orchestrator.benchmark_trends import (
    BenchmarkTrendError, build_benchmark_trends, trends_to_json,
)
from orchestrator.engineering_benchmark import BENCHMARK_TASKS
from orchestrator.providers import ProviderConfig, ProviderGateway


class Adapter:
    provider_id = "trend-provider"
    model_id = "trend-model"

    def __init__(self, output):
        self.output = output

    def generate(self, request):
        return self.output


class BenchmarkTrendTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.path = Path(self.temp.name) / "trends.sqlite"
        self.task = BENCHMARK_TASKS[0]

    def tearDown(self):
        self.temp.cleanup()

    def save_campaign(self, campaign_id, output):
        gateway = ProviderGateway(
            ProviderConfig("trend-provider", "trend-model", max_requests_per_run=2,
                           max_input_chars=20000, max_output_chars=8000,
                           max_total_chars_per_run=30000, free_tier_only=False),
            Adapter(output),
        )
        campaign = run_benchmark_campaign((gateway,), tasks=(self.task,))
        with SQLiteBenchmarkCampaignStore(self.path) as store:
            store.save(campaign_id, campaign)
        return campaign

    def add_review(self, campaign_id, observation, reviewer, score):
        review = score_review(
            self.task,
            provider_id=observation.provider_id,
            model_id=observation.model_id,
            output_digest=observation.output_digest,
            reviewer_id=reviewer,
            scores=tuple(
                CriterionScore(item.criterion_id, score) for item in self.task.rubric
            ),
        )
        with SQLiteBenchmarkReviewStore(self.path) as store:
            store.save_review(campaign_id, review)

    def test_flags_decline_only_with_two_distinct_reviewers_on_both_outputs(self):
        old = self.save_campaign("campaign-old", "first answer")
        new = self.save_campaign("campaign-new", "revised answer")
        for reviewer in ("reviewer-a", "reviewer-b"):
            self.add_review("campaign-old", old.executions[0].observation, reviewer, 5)
            self.add_review("campaign-new", new.executions[0].observation, reviewer, 3)

        report = build_benchmark_trends(self.path)
        self.assertEqual(report["campaign_count"], 2)
        self.assertEqual(report["series_count"], 1)
        self.assertEqual(len(report["candidate_regressions"]), 1)
        regression = report["candidate_regressions"][0]
        self.assertEqual(regression["score_decline"], 40.0)
        self.assertEqual(regression["signal"], "candidate_human_score_regression")
        self.assertEqual(json.loads(trends_to_json(report)), report)

    def test_one_reviewer_per_observation_is_not_enough(self):
        old = self.save_campaign("campaign-old", "first answer")
        new = self.save_campaign("campaign-new", "revised answer")
        self.add_review("campaign-old", old.executions[0].observation, "reviewer-a", 5)
        self.add_review("campaign-new", new.executions[0].observation, "reviewer-a", 1)
        report = build_benchmark_trends(self.path)
        self.assertEqual(report["candidate_regressions"], [])

    def test_output_digest_change_without_score_decline_is_not_regression(self):
        old = self.save_campaign("campaign-old", "first answer")
        new = self.save_campaign("campaign-new", "different answer")
        for reviewer in ("reviewer-a", "reviewer-b"):
            self.add_review("campaign-old", old.executions[0].observation, reviewer, 4)
            self.add_review("campaign-new", new.executions[0].observation, reviewer, 4)
        report = build_benchmark_trends(self.path)
        self.assertEqual(report["candidate_regressions"], [])
        self.assertNotEqual(
            report["timelines"][0]["observations"][0]["output_digest"],
            report["timelines"][0]["observations"][1]["output_digest"],
        )

    def test_campaign_history_without_review_table_is_supported(self):
        self.save_campaign("campaign-only", "answer")
        report = build_benchmark_trends(self.path)
        self.assertEqual(report["candidate_regressions"], [])
        self.assertEqual(report["timelines"][0]["observations"][0]["review_count"], 0)

    def test_read_only_and_missing_database(self):
        before = self.path.read_bytes() if self.path.exists() else None
        with self.assertRaises(BenchmarkTrendError):
            build_benchmark_trends(self.path)
        self.save_campaign("campaign-only", "answer")
        before = self.path.read_bytes()
        build_benchmark_trends(self.path)
        self.assertEqual(self.path.read_bytes(), before)

    def test_rejects_unsafe_thresholds(self):
        with self.assertRaises(ValueError):
            build_benchmark_trends(self.path, regression_threshold=0)
        with self.assertRaises(ValueError):
            build_benchmark_trends(self.path, minimum_reviewers=1)


if __name__ == "__main__":
    unittest.main()
