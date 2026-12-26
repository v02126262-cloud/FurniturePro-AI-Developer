"""Deterministic team coordinator for all roles assigned to one workflow phase.

This first coordinator deliberately executes roles sequentially. That keeps
handoffs reproducible and makes budget accounting and failure boundaries clear.
Parallel execution can be added later behind the same immutable result contract.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Mapping

from .agent_execution_manager import (
    AgentExecutionError,
    AgentRunner,
    execute_current_agent,
)
from .agents import Role
from .dispatcher import TaskRun, current_assignments


@dataclass(frozen=True)
class TeamExecutionReport:
    task_id: str
    phase: str
    completed_roles: tuple[Role, ...]
    artifact_count: int
    run: TaskRun


def execute_active_team(
    run: TaskRun,
    runners: Mapping[Role, AgentRunner],
) -> TeamExecutionReport:
    """Execute every role in the current phase in stable assignment order.

    The caller must supply a runner for every active role. If any runner fails,
    no partial TaskRun is returned; the input run remains unchanged. External
    provider calls already made cannot be rolled back, so callers should use
    request IDs/idempotency and their quota ledger at the provider boundary.
    """
    if not isinstance(run, TaskRun):
        raise AgentExecutionError("A valid TaskRun is required.")
    if not isinstance(runners, Mapping):
        raise AgentExecutionError("runners must map roles to provider adapters.")

    active = current_assignments(run)
    if not active:
        raise AgentExecutionError("There are no active agents in this workflow phase.")
    missing = tuple(role for role in active if role not in runners)
    if missing:
        raise AgentExecutionError(
            "Missing provider adapters for active roles: "
            + ", ".join(role.value for role in missing)
        )

    working = run
    completed: list[Role] = []
    try:
        for role in active:
            working = execute_current_agent(working, role, runners[role])
            completed.append(role)
    except AgentExecutionError:
        # Preserve the caller's original immutable run; never return partial state.
        raise

    return TeamExecutionReport(
        task_id=run.task_id,
        phase=run.workflow.phase.value,
        completed_roles=tuple(completed),
        artifact_count=len(working.artifacts) - len(run.artifacts),
        run=working,
    )
