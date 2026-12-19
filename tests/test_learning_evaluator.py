import unittest

from orchestrator.learning_regression import (
    LessonRegressionCase, LessonRegressionDataset,
)
from orchestrator.learning_evaluator import (
    EVALUATOR_VERSION, evaluate_declared_lesson_use, report_to_json,
)


class DeclaredLessonEvaluatorTests(unittest.TestCase):
    def setUp(self):
        self.digest_a = "a" * 64
        self.digest_b = "b" * 64
        self.dataset = LessonRegressionDataset(
            1,
            (
                LessonRegressionCase("case-a", "python", "lesson A", self.digest_a, ("e1",)),
                LessonRegressionCase("case-b", "python", "lesson B", self.digest_b, ("e2",)),
            ),
            "c" * 64,
        )

    def test_counts_only_exact_digest_citations_in_agent_artifact(self):
        report = evaluate_declared_lesson_use(
            self.dataset, "Implementation notes cite " + self.digest_a
        )
        self.assertEqual(report.evaluator_version, EVALUATOR_VERSION)
        self.assertEqual(report.total_cases, 2)
        self.assertEqual(report.declared_cases, 1)
        self.assertEqual(report.declaration_rate, 0.5)
        self.assertTrue(report.checks[0].declared)
        self.assertFalse(report.checks[1].declared)
        self.assertIn("not semantic", report.interpretation)

    def test_unknown_digest_does_not_increase_coverage(self):
        report = evaluate_declared_lesson_use(self.dataset, "cited " + "d" * 64)
        self.assertEqual(report.declared_cases, 0)

    def test_report_serialization_is_deterministic(self):
        report = evaluate_declared_lesson_use(
            self.dataset, "citations " + self.digest_b + " " + self.digest_a
        )
        self.assertEqual(report_to_json(report), report_to_json(report))
        self.assertEqual(report_to_json(report).count(self.digest_a), 1)

    def test_rejects_non_text_and_oversized_artifacts(self):
        with self.assertRaises(ValueError):
            evaluate_declared_lesson_use(self.dataset, None)
        with self.assertRaises(ValueError):
            evaluate_declared_lesson_use(self.dataset, " " * 256_001)


if __name__ == "__main__":
    unittest.main()
