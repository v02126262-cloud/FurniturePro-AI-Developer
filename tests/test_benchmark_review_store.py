import sqlite3
import tempfile
import unittest
from pathlib import Path

from orchestrator.benchmark_campaign import run_benchmark_campaign
from orchestrator.benchmark_campaign_store import SQLiteBenchmarkCampaignStore
from orchestrator.benchmark_scoring import CriterionScore, score_review
from orchestrator.benchmark_review_store import (
    BenchmarkReviewStoreError, SQLiteBenchmarkReviewStore,
)
from orchestrator.engineering_benchmark import BENCHMARK_TASKS
from orchestrator.providers import ProviderConfig, ProviderGateway


class Adapter:
    provider_id = "offline"
    model_id = "fixture"

    def generate(self, request):
        return "reviewable engineering answer"


class BenchmarkReviewStoreTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.path = Path(self.temp.name) / "history.sqlite"
        self.task = BENCHMARK_TASKS[0]
        gateway = ProviderGateway(
            ProviderConfig("offline", "fixture", max_requests_per_run=2,
                           max_input_chars=20000, max_output_chars=8000,
                           max_total_chars_per_run=30000, free_tier_only=False),
            Adapter(),
        )
        self.campaign = run_benchmark_campaign((gateway,), tasks=(self.task,))
        observation = self.campaign.executions[0].observation
        self.review = score_review(
            self.task, provider_id=observation.provider_id,
            model_id=observation.model_id, output_digest=observation.output_digest,
            reviewer_id="reviewer-1",
            scores=tuple(CriterionScore(item.criterion_id, 4) for item in self.task.rubric),
        )
        with SQLiteBenchmarkCampaignStore(self.path) as store:
            store.save("campaign-1", self.campaign)

    def tearDown(self):
        self.temp.cleanup()

    def test_saves_review_bound_to_exact_successful_campaign_output(self):
        with SQLiteBenchmarkReviewStore(self.path) as store:
            review_id = store.save_review("campaign-1", self.review)
            rows = store.list_reviews(campaign_id="campaign-1")
            self.assertEqual(len(review_id), 64)
            self.assertEqual(len(rows), 1)
            self.assertEqual(rows[0]["reviewer_id"], "reviewer-1")
            self.assertIn('"weighted_score": 80.0', rows[0]["review_json"])

    def test_rejects_review_for_wrong_output_digest(self):
        from dataclasses import replace
        wrong = replace(self.review, output_digest="0" * 64)
        with SQLiteBenchmarkReviewStore(self.path) as store:
            with self.assertRaises(BenchmarkReviewStoreError):
                store.save_review("campaign-1", wrong)

    def test_rejects_duplicate_reviewer_for_same_output(self):
        with SQLiteBenchmarkReviewStore(self.path) as store:
            store.save_review("campaign-1", self.review)
            with self.assertRaises(BenchmarkReviewStoreError):
                store.save_review("campaign-1", self.review)

    def test_reviews_are_append_only(self):
        with SQLiteBenchmarkReviewStore(self.path) as store:
            store.save_review("campaign-1", self.review)
            with self.assertRaises(sqlite3.IntegrityError):
                store._connection.execute(
                    "DELETE FROM benchmark_human_reviews"
                )


if __name__ == "__main__":
    unittest.main()
