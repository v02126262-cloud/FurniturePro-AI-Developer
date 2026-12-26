"""Bounded agent handoff manager over the deterministic dispatcher.

The manager invokes only an injected provider adapter. It does not choose models,
access repositories, execute generated code, approve phases, or persist state.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Callable, Mapping

from .agents import Role
from .dispatcher import (
    DispatchError,
    TaskRun,
    current_assignments,
    record_role_outputs,
    validate_run_snapshot,
)

MAX_CONTEXT_CHARS = 40_000


class AgentExecutionError(RuntimeError):
    """Raised when an agent handoff cannot be safely completed."""


@dataclass(frozen=True)
class AgentRequest:
    task_id: str
    project: str
    task: str
    role: Role
    phase: str
    prior_artifacts: tuple[tuple[str, str, str], ...]


AgentRunner = Callable[[AgentRequest], Mapping[str, str]]


def build_agent_request(run: TaskRun, role: Role) -> AgentRequest:
    """Build a bounded handoff containing only task scope and prior artifacts."""
    try:
        validate_run_snapshot(run)
    except DispatchError as exc:
        raise AgentExecutionError("Task handoff snapshot failed integrity validation.") from exc
    if role not in current_assignments(run):
        raise AgentExecutionError("The requested role is not active in the current workflow phase.")
    artifacts = tuple(
        (item.role.value, item.kind, item.content)
        for item in run.artifacts
    )
    total = len(run.spec.task) + len(run.spec.project)
    total += sum(len(a) + len(b) + len(c) for a, b, c in artifacts)
    if total > MAX_CONTEXT_CHARS:
        raise AgentExecutionError("Agent context exceeds the configured character budget.")
    return AgentRequest(
        task_id=run.task_id,
        project=run.spec.project,
        task=run.spec.task,
        role=role,
        phase=run.workflow.phase.value,
        prior_artifacts=artifacts,
    )


def execute_current_agent(run: TaskRun, role: Role, runner: AgentRunner) -> TaskRun:
    """Run one active role and append its contract-validated outputs.

    A provider exception or malformed output leaves the original immutable run
    unchanged. Human approvals and phase transitions remain separate operations.
    """
    if not callable(runner):
        raise AgentExecutionError("An explicit agent runner adapter is required.")
    request = build_agent_request(run, role)
    try:
        outputs = runner(request)
        return record_role_outputs(run, role, outputs)
    except Exception as exc:
        if isinstance(exc, AgentExecutionError):
            raise
        raise AgentExecutionError(f"Agent handoff failed for {role.value}: {exc}") from exc
