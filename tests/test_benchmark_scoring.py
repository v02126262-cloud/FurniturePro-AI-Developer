import json
import unittest

from orchestrator.engineering_benchmark import BENCHMARK_TASKS
from orchestrator.benchmark_scoring import CriterionScore, review_to_json, score_review


class BenchmarkScoringTests(unittest.TestCase):
    def setUp(self):
        self.task = BENCHMARK_TASKS[0]
        self.scores = tuple(CriterionScore(item.criterion_id, 5) for item in self.task.rubric)

    def test_perfect_review_scores_one_hundred_and_is_attributed(self):
        review = score_review(
            self.task, provider_id="test-provider", model_id="test-model",
            output_digest="a" * 64, reviewer_id="reviewer-1", scores=self.scores,
        )
        self.assertEqual(review.weighted_score, 100)
        self.assertEqual(review.reviewer_id, "reviewer-1")
        self.assertEqual(review.task_digest, self.task.task_digest)

    def test_weighted_score_uses_rubric_weights(self):
        scores = tuple(CriterionScore(item.criterion_id, 0) for item in self.task.rubric)
        review = score_review(
            self.task, provider_id="p", model_id="m", output_digest="b" * 64,
            reviewer_id="human", scores=scores,
        )
        self.assertEqual(review.weighted_score, 0)

    def test_incomplete_or_duplicate_criteria_are_rejected(self):
        with self.assertRaises(ValueError):
            score_review(self.task, provider_id="p", model_id="m", output_digest="c",
                         reviewer_id="human", scores=self.scores[:-1])
        duplicate = self.scores[:-1] + (self.scores[0],)
        with self.assertRaises(ValueError):
            score_review(self.task, provider_id="p", model_id="m", output_digest="c",
                         reviewer_id="human", scores=duplicate)

    def test_invalid_score_and_missing_reviewer_are_rejected(self):
        invalid = (CriterionScore(self.task.rubric[0].criterion_id, 6),) + self.scores[1:]
        with self.assertRaises(ValueError):
            score_review(self.task, provider_id="p", model_id="m", output_digest="d",
                         reviewer_id="human", scores=invalid)
        with self.assertRaises(ValueError):
            score_review(self.task, provider_id="p", model_id="m", output_digest="d",
                         reviewer_id=" ", scores=self.scores)

    def test_serialization_is_deterministic_and_contains_no_output_text(self):
        review = score_review(self.task, provider_id="p", model_id="m",
                              output_digest="e" * 64, reviewer_id="human", scores=self.scores)
        encoded = review_to_json(review)
        self.assertEqual(encoded, review_to_json(review))
        self.assertEqual(json.loads(encoded)["weighted_score"], 100)
        self.assertNotIn("actual model answer", encoded)


if __name__ == "__main__":
    unittest.main()
