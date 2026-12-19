"""Deterministic, no-network preflight plans for multi-model benchmark campaigns.

Planning validates declared request/character/token ceilings before any provider
call. It does not discover models, inspect credentials, estimate money, or execute.
"""
from __future__ import annotations

from dataclasses import asdict, dataclass
import hashlib
import json
from typing import Sequence

from orchestrator.benchmark_runner import build_benchmark_prompt
from orchestrator.engineering_benchmark import (
    BENCHMARK_TASKS, BENCHMARK_VERSION, EngineeringBenchmarkTask,
)
from orchestrator.providers import ProviderGateway


@dataclass(frozen=True)
class ModelCampaignBudget:
    provider_id: str
    model_id: str
    request_count: int
    max_input_chars_per_request: int
    planned_input_chars: int
    max_output_chars_per_request: int
    reserved_output_chars: int
    max_total_chars_per_run: int
    max_tokens_per_request: int | None
    max_tokens_per_day: int | None
    free_tier_only: bool
    requires_current_free_tier_verification: bool


@dataclass(frozen=True)
class BenchmarkCampaignPlan:
    plan_format: str
    benchmark_version: str
    task_ids: tuple[str, ...]
    task_digests: tuple[str, ...]
    model_budgets: tuple[ModelCampaignBudget, ...]
    total_provider_requests: int
    total_reserved_output_chars: int
    plan_sha256: str


class BenchmarkCampaignPlanError(ValueError):
    """Raised when a campaign cannot fit declared local provider ceilings."""


def build_benchmark_campaign_plan(
    gateways: Sequence[ProviderGateway],
    *,
    tasks: Sequence[EngineeringBenchmarkTask] = BENCHMARK_TASKS,
) -> BenchmarkCampaignPlan:
    """Validate a campaign matrix and return a stable plan without calling providers."""
    selected_gateways = tuple(gateways)
    selected_tasks = tuple(tasks)
    if not selected_gateways or any(not isinstance(item, ProviderGateway) for item in selected_gateways):
        raise BenchmarkCampaignPlanError("Supply one or more explicitly configured provider gateways.")
    if not selected_tasks or any(item not in BENCHMARK_TASKS for item in selected_tasks):
        raise BenchmarkCampaignPlanError("Tasks must be a non-empty subset of the registered benchmark suite.")
    if len({item.task_id for item in selected_tasks}) != len(selected_tasks):
        raise BenchmarkCampaignPlanError("Duplicate benchmark tasks are not allowed.")
    identities = tuple((item.config.provider_id, item.config.model_id) for item in selected_gateways)
    if len(set(identities)) != len(identities):
        raise BenchmarkCampaignPlanError("Each provider/model identity may appear only once.")
    prompts = tuple(build_benchmark_prompt(task) for task in selected_tasks)
    prompt_sizes = tuple(len(prompt) for prompt in prompts)
    planned_input = sum(prompt_sizes)
    budgets: list[ModelCampaignBudget] = []
    for gateway in selected_gateways:
        config = gateway.config
        if len(selected_tasks) > config.max_requests_per_run:
            raise BenchmarkCampaignPlanError(
                f"{config.provider_id}/{config.model_id}: campaign exceeds per-run request limit."
            )
        largest_prompt = max(prompt_sizes)
        if largest_prompt > config.max_input_chars:
            raise BenchmarkCampaignPlanError(
                f"{config.provider_id}/{config.model_id}: a benchmark prompt exceeds the input limit."
            )
        reserved_output = len(selected_tasks) * config.max_output_chars
        if planned_input + reserved_output > config.max_total_chars_per_run:
            raise BenchmarkCampaignPlanError(
                f"{config.provider_id}/{config.model_id}: worst-case character reservation exceeds per-run limit."
            )
        budgets.append(ModelCampaignBudget(
            provider_id=config.provider_id,
            model_id=config.model_id,
            request_count=len(selected_tasks),
            max_input_chars_per_request=config.max_input_chars,
            planned_input_chars=planned_input,
            max_output_chars_per_request=config.max_output_chars,
            reserved_output_chars=reserved_output,
            max_total_chars_per_run=config.max_total_chars_per_run,
            max_tokens_per_request=config.max_tokens_per_request,
            max_tokens_per_day=config.max_tokens_per_day,
            free_tier_only=config.free_tier_only,
            requires_current_free_tier_verification=(
                config.free_tier_only or config.require_verified_free_tier
            ),
        ))
    unsigned = {
        "plan_format": "furniture-benchmark-campaign-plan-v1",
        "benchmark_version": BENCHMARK_VERSION,
        "task_ids": [task.task_id for task in selected_tasks],
        "task_digests": [task.task_digest for task in selected_tasks],
        "model_budgets": [asdict(item) for item in budgets],
        "total_provider_requests": len(selected_tasks) * len(selected_gateways),
        "total_reserved_output_chars": sum(item.reserved_output_chars for item in budgets),
    }
    canonical = json.dumps(unsigned, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    digest = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
    return BenchmarkCampaignPlan(
        plan_format=unsigned["plan_format"],
        benchmark_version=BENCHMARK_VERSION,
        task_ids=tuple(unsigned["task_ids"]),
        task_digests=tuple(unsigned["task_digests"]),
        model_budgets=tuple(budgets),
        total_provider_requests=unsigned["total_provider_requests"],
        total_reserved_output_chars=unsigned["total_reserved_output_chars"],
        plan_sha256=digest,
    )


def campaign_plan_json(plan: BenchmarkCampaignPlan) -> str:
    """Serialize a plan deterministically; contains no secrets or model output."""
    if not isinstance(plan, BenchmarkCampaignPlan):
        raise ValueError("A BenchmarkCampaignPlan is required.")
    return json.dumps(asdict(plan), ensure_ascii=False, sort_keys=True, indent=2) + "\n"
