import json
import unittest

from orchestrator.benchmark_campaign_plan import (
    BenchmarkCampaignPlanError, build_benchmark_campaign_plan, campaign_plan_json,
)
from orchestrator.engineering_benchmark import BENCHMARK_TASKS
from orchestrator.providers import ProviderConfig, ProviderGateway


class Adapter:
    def __init__(self, provider, model):
        self.provider_id = provider
        self.model_id = model
        self.calls = 0

    def generate(self, request):
        self.calls += 1
        return "unused"


class TokenLedgerStub:
    def configure_limit(self, provider_id, model_id, limit):
        self.configuration = (provider_id, model_id, limit)


def make_gateway(provider="offline", model="model-a", **overrides):
    values = {
        "provider_id": provider,
        "model_id": model,
        "free_tier_only": False,
        "max_requests_per_run": 10,
        "max_input_chars": 20000,
        "max_output_chars": 8000,
        "max_total_chars_per_run": 60000,
    }
    values.update(overrides)
    adapter = Adapter(provider, model)
    ledger = TokenLedgerStub() if values.get("max_tokens_per_day") is not None else None
    return ProviderGateway(ProviderConfig(**values), adapter, token_usage_ledger=ledger), adapter


class BenchmarkCampaignPlanTests(unittest.TestCase):
    def test_builds_stable_plan_without_provider_calls(self):
        first, first_adapter = make_gateway("offline-a", "model-a")
        second, second_adapter = make_gateway("offline-b", "model-b")
        tasks = BENCHMARK_TASKS[:2]
        plan = build_benchmark_campaign_plan((first, second), tasks=tasks)
        self.assertEqual(plan.total_provider_requests, 4)
        self.assertEqual(plan.task_ids, tuple(task.task_id for task in tasks))
        self.assertEqual(len(plan.model_budgets), 2)
        self.assertEqual(plan.model_budgets[0].request_count, 2)
        self.assertEqual(plan.model_budgets[0].reserved_output_chars, 16000)
        self.assertEqual(first_adapter.calls, 0)
        self.assertEqual(second_adapter.calls, 0)
        self.assertEqual(
            plan.plan_sha256,
            build_benchmark_campaign_plan((first, second), tasks=tasks).plan_sha256,
        )

    def test_json_is_parseable_and_does_not_contain_secrets_or_outputs(self):
        gateway, adapter = make_gateway()
        plan = build_benchmark_campaign_plan((gateway,), tasks=BENCHMARK_TASKS[:1])
        payload = campaign_plan_json(plan)
        parsed = json.loads(payload)
        self.assertEqual(parsed["plan_sha256"], plan.plan_sha256)
        self.assertNotIn("api_key", payload.lower())
        self.assertNotIn("unused", payload)
        self.assertEqual(adapter.calls, 0)

    def test_rejects_empty_or_unregistered_tasks_and_duplicate_identity(self):
        gateway, _ = make_gateway()
        duplicate, _ = make_gateway()
        with self.assertRaises(BenchmarkCampaignPlanError):
            build_benchmark_campaign_plan(())
        with self.assertRaises(BenchmarkCampaignPlanError):
            build_benchmark_campaign_plan((gateway,), tasks=())
        with self.assertRaises(BenchmarkCampaignPlanError):
            build_benchmark_campaign_plan((gateway, duplicate), tasks=BENCHMARK_TASKS[:1])

    def test_rejects_request_input_and_worst_case_character_overruns(self):
        request_limited, _ = make_gateway(max_requests_per_run=1)
        with self.assertRaises(BenchmarkCampaignPlanError):
            build_benchmark_campaign_plan((request_limited,), tasks=BENCHMARK_TASKS[:2])

        input_limited, _ = make_gateway(max_input_chars=20)
        with self.assertRaises(BenchmarkCampaignPlanError):
            build_benchmark_campaign_plan((input_limited,), tasks=BENCHMARK_TASKS[:1])

        total_limited, _ = make_gateway(
            max_output_chars=19000, max_total_chars_per_run=19000,
        )
        with self.assertRaises(BenchmarkCampaignPlanError):
            build_benchmark_campaign_plan((total_limited,), tasks=BENCHMARK_TASKS[:1])

    def test_records_token_ceilings_without_claiming_money_estimate(self):
        gateway, _ = make_gateway(
            max_tokens_per_request=1000,
            max_tokens_per_day=5000,
        )
        plan = build_benchmark_campaign_plan((gateway,), tasks=BENCHMARK_TASKS[:1])
        budget = plan.model_budgets[0]
        self.assertEqual(budget.max_tokens_per_request, 1000)
        self.assertEqual(budget.max_tokens_per_day, 5000)
        self.assertFalse(hasattr(budget, "estimated_cost"))


if __name__ == "__main__":
    unittest.main()
