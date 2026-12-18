"""Sequential, explicit multi-model benchmark campaign orchestration.

The caller supplies the exact gateways and task subset. This module performs no
provider discovery, retries, fallback, scheduling, persistence or code execution.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Mapping, Sequence

from orchestrator.benchmark_runner import BenchmarkExecution, execute_benchmark_task
from orchestrator.engineering_benchmark import BENCHMARK_TASKS, EngineeringBenchmarkTask
from orchestrator.model_comparison import ModelComparison, compare_models
from orchestrator.providers import ProviderGateway


@dataclass(frozen=True)
class BenchmarkCampaign:
    benchmark_version: str
    executions: tuple[BenchmarkExecution, ...]
    comparisons_by_task: tuple[tuple[str, ModelComparison], ...]
    requested_task_count: int
    requested_model_count: int


def run_benchmark_campaign(
    gateways: Sequence[ProviderGateway],
    *,
    tasks: Sequence[EngineeringBenchmarkTask] = BENCHMARK_TASKS,
) -> BenchmarkCampaign:
    """Run each requested task once through each explicitly supplied gateway."""
    selected_gateways = tuple(gateways)
    selected_tasks = tuple(tasks)
    if not selected_gateways or any(not isinstance(g, ProviderGateway) for g in selected_gateways):
        raise ValueError("Supply one or more explicitly configured ProviderGateway instances.")
    if not selected_tasks or any(task not in BENCHMARK_TASKS for task in selected_tasks):
        raise ValueError("Tasks must be a non-empty subset of the registered benchmark suite.")
    identities = [(g.config.provider_id, g.config.model_id) for g in selected_gateways]
    if len(identities) != len(set(identities)):
        raise ValueError("Each provider/model identity may appear only once per campaign.")

    executions: list[BenchmarkExecution] = []
    grouped: dict[str, list] = {task.task_id: [] for task in selected_tasks}
    # Stable order makes runs and reports reproducible; no parallel calls or hidden retries.
    for task in selected_tasks:
        for gateway in selected_gateways:
            execution = execute_benchmark_task(task, gateway)
            executions.append(execution)
            grouped[task.task_id].append(execution.observation)

    comparisons = tuple(
        (task.task_id, compare_models(grouped[task.task_id]))
        for task in selected_tasks
    )
    return BenchmarkCampaign(
        benchmark_version=selected_tasks[0].task_digest and "furniture-engineering-v1",
        executions=tuple(executions),
        comparisons_by_task=comparisons,
        requested_task_count=len(selected_tasks),
        requested_model_count=len(selected_gateways),
    )
