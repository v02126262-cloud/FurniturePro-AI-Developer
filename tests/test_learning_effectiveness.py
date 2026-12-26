import unittest

from orchestrator.benchmark_scoring import HumanBenchmarkReview
from orchestrator.learning_effectiveness import (
    EVALUATOR_VERSION, evaluate_learning_effectiveness,
)


class LearningEffectivenessTests(unittest.TestCase):
    def review(self, reviewer, score, output_digest):
        return HumanBenchmarkReview(
            benchmark_version="furniture-engineering-v1",
            task_id="cabinet-dimensions-001",
            task_digest="a" * 64,
            provider_id="offline",
            model_id="fixture",
            output_digest=output_digest,
            reviewer_id=reviewer,
            scores=(),
            weighted_score=score,
        )

    def pair(self, baseline=(60, 70), candidate=(65, 78)):
        reviewers = ("reviewer-a", "reviewer-b")
        return (
            tuple(self.review(r, score, "b" * 64) for r, score in zip(reviewers, baseline)),
            tuple(self.review(r, score, "c" * 64) for r, score in zip(reviewers, candidate)),
        )

    def test_paired_reviews_report_measurable_improvement(self):
        baseline, candidate = self.pair()
        report = evaluate_learning_effectiveness(
            baseline, candidate, minimum_improvement_points=5,
        )
        self.assertEqual(report.evaluator_version, EVALUATOR_VERSION)
        self.assertEqual(report.reviewer_count, 2)
        self.assertEqual(report.baseline_average, 65)
        self.assertEqual(report.candidate_average, 71.5)
        self.assertEqual(report.improvement_points, 6.5)
        self.assertTrue(report.improved)
        self.assertIn("not a statistical", report.interpretation)

    def test_small_score_change_does_not_pass_improvement_gate(self):
        baseline, candidate = self.pair((60, 70), (61, 71))
        report = evaluate_learning_effectiveness(baseline, candidate)
        self.assertFalse(report.improved)
        self.assertEqual(report.improvement_points, 1)

    def test_rejects_different_task_or_model(self):
        baseline, candidate = self.pair()
        changed = list(candidate)
        changed[0] = HumanBenchmarkReview(
            **{**changed[0].__dict__, "task_digest": "d" * 64}
        )
        with self.assertRaises(ValueError):
            evaluate_learning_effectiveness(baseline, changed)

    def test_requires_same_reviewer_panel(self):
        baseline, candidate = self.pair()
        changed = (candidate[0], self.review("reviewer-c", 80, "c" * 64))
        with self.assertRaises(ValueError):
            evaluate_learning_effectiveness(baseline, changed)

    def test_rejects_duplicate_reviewer_and_insufficient_panel(self):
        baseline, candidate = self.pair()
        with self.assertRaises(ValueError):
            evaluate_learning_effectiveness((baseline[0], baseline[0]), candidate)
        with self.assertRaises(ValueError):
            evaluate_learning_effectiveness((baseline[0],), candidate)

    def test_rejects_malformed_identifiers_before_comparison(self):
        baseline, candidate = self.pair()
        for field, value in (
            ("task_id", []),
            ("provider_id", ""),
            ("reviewer_id", []),
            ("output_digest", []),
        ):
            with self.subTest(field=field):
                changed = list(baseline)
                changed[0] = HumanBenchmarkReview(
                    **{**changed[0].__dict__, field: value}
                )
                with self.assertRaises(ValueError):
                    evaluate_learning_effectiveness(changed, candidate)

    def test_rejects_same_output_digest(self):
        baseline, candidate = self.pair()
        same = tuple(self.review(item.reviewer_id, item.weighted_score, "b" * 64)
                     for item in candidate)
        with self.assertRaises(ValueError):
            evaluate_learning_effectiveness(baseline, same)


if __name__ == "__main__":
    unittest.main()
