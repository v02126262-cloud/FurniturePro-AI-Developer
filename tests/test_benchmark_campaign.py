import unittest

from orchestrator.benchmark_campaign import run_benchmark_campaign
from orchestrator.engineering_benchmark import BENCHMARK_TASKS, BENCHMARK_VERSION
from orchestrator.providers import ProviderConfig, ProviderGateway


class Adapter:
    def __init__(self, provider, model, answer):
        self.provider_id = provider
        self.model_id = model
        self.answer = answer
        self.calls = 0

    def generate(self, request):
        self.calls += 1
        return self.answer


def gateway(provider, answer):
    adapter = Adapter(provider, "model-v1", answer)
    config = ProviderConfig(provider_id=provider, model_id="model-v1",
                            max_requests_per_run=10, max_input_chars=20000,
                            max_output_chars=8000, max_total_chars_per_run=60000, free_tier_only=False)
    return ProviderGateway(config, adapter), adapter


class BenchmarkCampaignTests(unittest.TestCase):
    def test_runs_selected_tasks_once_per_explicit_model_and_compares_per_task(self):
        first, a = gateway("provider-a", "answer A")
        second, b = gateway("provider-b", "answer B")
        tasks = BENCHMARK_TASKS[:2]
        campaign = run_benchmark_campaign((first, second), tasks=tasks)
        self.assertEqual(campaign.benchmark_version, BENCHMARK_VERSION)
        self.assertEqual(campaign.requested_task_count, 2)
        self.assertEqual(campaign.requested_model_count, 2)
        self.assertEqual(len(campaign.executions), 4)
        self.assertEqual(len(campaign.comparisons_by_task), 2)
        self.assertEqual(a.calls, 2)
        self.assertEqual(b.calls, 2)
        for task_id, comparison in campaign.comparisons_by_task:
            self.assertEqual(len(comparison.observations), 2)
            self.assertEqual(comparison.successful_runs, 2)

    def test_empty_gateways_and_duplicate_model_identity_are_rejected(self):
        first, _ = gateway("provider-a", "A")
        duplicate, _ = gateway("provider-a", "B")
        with self.assertRaises(ValueError):
            run_benchmark_campaign(())
        with self.assertRaises(ValueError):
            run_benchmark_campaign((first, duplicate))

    def test_unregistered_task_is_rejected(self):
        first, _ = gateway("provider-a", "A")
        from dataclasses import replace
        fake = replace(BENCHMARK_TASKS[0], task_id="not-registered")
        with self.assertRaises(ValueError):
            run_benchmark_campaign((first,), tasks=(fake,))


if __name__ == "__main__":
    unittest.main()
