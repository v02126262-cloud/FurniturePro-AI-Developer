import hashlib
import json
import tempfile
import unittest
from dataclasses import replace
from pathlib import Path

from orchestrator.benchmark_campaign import run_benchmark_campaign
from orchestrator.benchmark_review_bundle import (
    BenchmarkReviewBundleError, build_review_bundle, write_review_bundle,
)
from orchestrator.engineering_benchmark import BENCHMARK_TASKS
from orchestrator.providers import ProviderConfig, ProviderGateway


class Adapter:
    provider_id = "offline"
    model_id = "fixture"

    def __init__(self, answer="reviewable furniture engineering output"):
        self.answer = answer

    def generate(self, request):
        return self.answer


def make_campaign(answer="reviewable furniture engineering output"):
    gateway = ProviderGateway(
        ProviderConfig(
            "offline", "fixture", max_requests_per_run=2,
            max_input_chars=20000, max_output_chars=8000,
            max_total_chars_per_run=30000, free_tier_only=False,
        ),
        Adapter(answer),
    )
    return run_benchmark_campaign((gateway,), tasks=(BENCHMARK_TASKS[0],))


class BenchmarkReviewBundleTests(unittest.TestCase):
    def setUp(self):
        self.task = BENCHMARK_TASKS[0]
        self.campaign = make_campaign()

    def test_bundle_contains_output_prompt_rubric_and_digest_binding(self):
        encoded = build_review_bundle(self.campaign, tasks=(self.task,))
        bundle = json.loads(encoded)
        execution = bundle["executions"][0]
        self.assertEqual(bundle["bundle_format"], "furniture-engineering-review-bundle-v1")
        self.assertEqual(bundle["tasks"][0]["task_digest"], self.task.task_digest)
        self.assertEqual(bundle["tasks"][0]["prompt"], self.task.prompt)
        self.assertEqual(execution["output_text"], "reviewable furniture engineering output")
        self.assertEqual(
            execution["output_digest"],
            hashlib.sha256(execution["output_text"].encode("utf-8")).hexdigest(),
        )
        self.assertEqual(len(bundle["tasks"][0]["rubric"]), len(self.task.rubric))

    def test_digest_mismatch_is_rejected(self):
        execution = replace(
            self.campaign.executions[0],
            output_text="tampered output",
        )
        tampered = replace(self.campaign, executions=(execution,))
        with self.assertRaises(ValueError):
            build_review_bundle(tampered, tasks=(self.task,))

    def test_failed_execution_has_no_output_text(self):
        class FailingAdapter(Adapter):
            def generate(self, request):
                from orchestrator.providers import ProviderError
                raise ProviderError("provider unavailable")
        gateway = ProviderGateway(
            ProviderConfig(
                "offline", "fixture", max_requests_per_run=2,
                max_input_chars=20000, max_output_chars=8000,
                max_total_chars_per_run=30000, free_tier_only=False,
            ),
            FailingAdapter(),
        )
        campaign = run_benchmark_campaign((gateway,), tasks=(self.task,))
        execution = json.loads(build_review_bundle(campaign, tasks=(self.task,)))["executions"][0]
        self.assertEqual(execution["outcome"], "provider_error")
        self.assertIsNone(execution["output_text"])

    def test_unknown_task_and_incomplete_matrix_are_rejected(self):
        with self.assertRaises(ValueError):
            build_review_bundle(self.campaign, tasks=())
        incomplete = replace(self.campaign, executions=())
        with self.assertRaises(ValueError):
            build_review_bundle(incomplete, tasks=(self.task,))

    def test_file_creation_is_explicit_exclusive_and_digest_returned(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "review.json"
            digest = write_review_bundle(path, self.campaign, tasks=(self.task,))
            payload = path.read_text(encoding="utf-8")
            self.assertEqual(digest, hashlib.sha256(payload.encode("utf-8")).hexdigest())
            with self.assertRaises(BenchmarkReviewBundleError):
                write_review_bundle(path, self.campaign, tasks=(self.task,))
            self.assertEqual(path.read_text(encoding="utf-8"), payload)


if __name__ == "__main__":
    unittest.main()
