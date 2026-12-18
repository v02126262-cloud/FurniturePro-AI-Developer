import hashlib
import unittest

from orchestrator.benchmark_runner import build_benchmark_prompt, execute_benchmark_task
from orchestrator.engineering_benchmark import BENCHMARK_TASKS
from orchestrator.providers import AdapterResponse, ProviderConfig, ProviderError, ProviderGateway


class FakeAdapter:
    provider_id = "fake"
    model_id = "model-v1"

    def __init__(self, output="benchmark answer", fail=False):
        self.output = output
        self.fail = fail
        self.calls = 0

    def generate(self, request):
        self.calls += 1
        if self.fail:
            raise RuntimeError("private provider details must not leak")
        return self.output


class BenchmarkRunnerTests(unittest.TestCase):
    def gateway(self, adapter):
        return ProviderGateway(
            ProviderConfig(free_tier_only=False, provider_id="fake", model_id="model-v1",
                           max_input_chars=20000, max_output_chars=8000),
            adapter,
        )

    def test_prompt_contains_exact_task_text(self):
        task = BENCHMARK_TASKS[0]
        self.assertIn(task.prompt, build_benchmark_prompt(task))

    def test_success_records_identity_digest_and_output(self):
        task = BENCHMARK_TASKS[0]
        adapter = FakeAdapter("reviewable result")
        result = execute_benchmark_task(task, self.gateway(adapter))
        self.assertEqual(adapter.calls, 1)
        self.assertEqual(result.observation.outcome, "success")
        self.assertEqual(result.observation.task_digest, task.task_digest)
        self.assertEqual(result.observation.output_digest,
                         hashlib.sha256(b"reviewable result").hexdigest())
        self.assertEqual(result.output_text, "reviewable result")
        self.assertEqual(result.observation.provider_id, "fake")

    def test_observation_includes_provider_reported_tokens(self):
        class TokenAdapter(FakeAdapter):
            def generate(self, request):
                self.calls += 1
                return AdapterResponse("reviewable result", 55, 13)
        result = execute_benchmark_task(
            BENCHMARK_TASKS[0], self.gateway(TokenAdapter())
        )
        self.assertEqual(result.observation.input_tokens, 55)
        self.assertEqual(result.observation.output_tokens, 13)

    def test_provider_error_is_recorded_without_leaking_details(self):
        task = BENCHMARK_TASKS[0]
        adapter = FakeAdapter(fail=True)
        result = execute_benchmark_task(task, self.gateway(adapter))
        self.assertEqual(result.observation.outcome, "provider_error")
        self.assertIsNone(result.output_text)
        self.assertEqual(result.observation.output_chars, 0)

    def test_only_one_explicit_gateway_is_used_without_retry(self):
        adapter = FakeAdapter(fail=True)
        execute_benchmark_task(BENCHMARK_TASKS[0], self.gateway(adapter))
        self.assertEqual(adapter.calls, 1)

    def test_requires_explicit_gateway(self):
        with self.assertRaises(ValueError):
            execute_benchmark_task(BENCHMARK_TASKS[0], object())


if __name__ == "__main__":
    unittest.main()
