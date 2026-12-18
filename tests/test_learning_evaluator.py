import json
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

    def test_counts_only_exact_digest_declarations(self):
        output = json.dumps({"applied_lessons": [{"lesson_digest": self.digest_a}]})
        report = evaluate_declared_lesson_use(self.dataset, output)
        self.assertEqual(report.evaluator_version, EVALUATOR_VERSION)
        self.assertEqual(report.total_cases, 2)
        self.assertEqual(report.declared_cases, 1)
        self.assertEqual(report.declaration_rate, 0.5)
        self.assertTrue(report.checks[0].declared)
        self.assertFalse(report.checks[1].declared)
        self.assertIn("not semantic", report.interpretation)

    def test_unknown_digest_does_not_increase_coverage(self):
        report = evaluate_declared_lesson_use(
            self.dataset, json.dumps({"applied_lessons": [{"lesson_digest": "d" * 64}]})
        )
        self.assertEqual(report.declared_cases, 0)

    def test_report_serialization_is_deterministic(self):
        output = json.dumps({"applied_lessons": [
            {"lesson_digest": self.digest_b}, {"lesson_digest": self.digest_a}
        ]})
        report = evaluate_declared_lesson_use(self.dataset, output)
        self.assertEqual(report_to_json(report), report_to_json(report))
        self.assertEqual(json.loads(report_to_json(report))["dataset_digest"], "c" * 64)

    def test_rejects_malformed_or_unbounded_declarations(self):
        for output in ("not json", "[]", '{"applied_lessons": "all"}',
                       '{"applied_lessons": [{"lesson_digest": "bad"}]}'):
            with self.subTest(output=output), self.assertRaises(ValueError):
                evaluate_declared_lesson_use(self.dataset, output)

    def test_rejects_oversized_output(self):
        with self.assertRaises(ValueError):
            evaluate_declared_lesson_use(self.dataset, " " * 256_001)


if __name__ == "__main__":
    unittest.main()
