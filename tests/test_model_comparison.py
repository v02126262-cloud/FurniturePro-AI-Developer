import unittest

from orchestrator.model_comparison import (
    BenchmarkObservation, compare_models, comparison_to_json, digest_benchmark_task,
)


class ModelComparisonTests(unittest.TestCase):
    def setUp(self):
        self.task = "Implement a bounded parser and explain its edge cases."
        self.digest = digest_benchmark_task(self.task)

    def observation(self, provider, model, **kwargs):
        values = dict(
            benchmark_id="parser-v1", task_digest=self.digest,
            provider_id=provider, model_id=model,
            output_digest=(provider + model).encode().hex(),
            outcome="success", input_chars=len(self.task),
            output_chars=100, elapsed_ms=500,
        )
        values.update(kwargs)
        return BenchmarkObservation(**values)

    def test_comparison_requires_identical_task_digest_and_benchmark(self):
        a = self.observation("provider-a", "model-a")
        b = self.observation("provider-b", "model-b")
        report = compare_models([a, b])
        self.assertEqual(report.successful_runs, 2)
        self.assertEqual(report.human_rated_runs, 0)
        self.assertIsNone(report.average_human_score)
        self.assertEqual(report.average_elapsed_ms, 500)
        self.assertIn("not token counts", report.interpretation)
        changed = self.observation("provider-b", "model-b", task_digest="different")
        with self.assertRaises(ValueError):
            compare_models([a, changed])

    def test_only_explicit_human_ratings_enter_quality_average(self):
        a = self.observation("provider-a", "model-a", human_score=4, reviewer_id="reviewer-1")
        b = self.observation("provider-b", "model-b", human_score=2, reviewer_id="reviewer-2")
        report = compare_models([a, b])
        self.assertEqual(report.average_human_score, 3.0)
        self.assertEqual(report.human_rated_runs, 2)

    def test_rejects_unattributed_or_out_of_range_ratings(self):
        with self.assertRaises(ValueError):
            self.observation("provider-a", "model-a", human_score=5)
        with self.assertRaises(ValueError):
            self.observation("provider-a", "model-a", human_score=6, reviewer_id="reviewer")
        with self.assertRaises(ValueError):
            self.observation("provider-a", "model-a", reviewer_id="reviewer")

    def test_deterministic_report_excludes_raw_task_and_output(self):
        a = self.observation("provider-a", "model-a")
        report = comparison_to_json(compare_models([a]))
        self.assertEqual(report, comparison_to_json(compare_models([a])))
        self.assertNotIn(self.task, report)
        self.assertNotIn("raw output", report)

    def test_task_digest_is_stable_and_rejects_empty_text(self):
        self.assertEqual(self.digest, digest_benchmark_task(self.task))
        with self.assertRaises(ValueError):
            digest_benchmark_task("  ")


if __name__ == "__main__":
    unittest.main()
