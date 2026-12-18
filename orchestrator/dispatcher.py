"""In-memory task dispatch and append-only artifact registry.

This module is deliberately ephemeral: it performs no file I/O, persistence,
model calls, repository access, code execution, or Git operations.
"""
from __future__ import annotations

from dataclasses import dataclass, replace
import re
from typing import Mapping

from .agents import Phase, Role, WorkflowError, WorkflowState, advance, roles_for_task, validate_outputs
from .task_contract import TaskSpec

MAX_ARTIFACTS_PER_RUN = 40
MAX_ARTIFACT_CHARS = 20_000
_TASK_ID = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")


class DispatchError(ValueError):
    """Raised when a task run or artifact violates dispatch rules."""


@dataclass(frozen=True)
class Assignment:
    role: Role
    phase: Phase


@dataclass(frozen=True)
class Artifact:
    artifact_id: str
    task_id: str
    role: Role
    kind: str
    content: str
    phase: Phase


@dataclass(frozen=True)
class TaskRun:
    task_id: str
    spec: TaskSpec
    workflow: WorkflowState
    assignments: tuple[Assignment, ...]
    artifacts: tuple[Artifact, ...] = ()


def create_run(spec: TaskSpec, task_id: str, *, needs_code: bool = True,
               needs_security: bool = True) -> TaskRun:
    """Create an isolated in-memory run with a stable role-to-phase plan."""
    if not isinstance(spec, TaskSpec):
        raise DispatchError("spec must be a validated TaskSpec.")
    if not isinstance(task_id, str) or not _TASK_ID.fullmatch(task_id):
        raise DispatchError("task_id must be 1-64 safe ASCII letters, digits, dots, underscores, or hyphens.")
    roles = roles_for_task(needs_code=needs_code, needs_security=needs_security)
    phase_for_role = {
        Role.COORDINATOR: Phase.INTAKE,
        Role.TECHNICAL_LEAD: Phase.PLANNING,
        Role.SPECIALIST_ENGINEER: Phase.SPECIALIST_WORK,
        Role.QA_ENGINEER: Phase.QA,
        Role.SECURITY_REVIEWER: Phase.INDEPENDENT_REVIEW,
        Role.INDEPENDENT_REVIEWER: Phase.INDEPENDENT_REVIEW,
    }
    assignments = tuple(Assignment(role, phase_for_role[role]) for role in roles)
    return TaskRun(task_id, spec, WorkflowState(), assignments)


def current_assignments(run: TaskRun) -> tuple[Role, ...]:
    """Return roles eligible to produce outputs in the current workflow phase."""
    return tuple(
        assignment.role for assignment in run.assignments
        if assignment.phase == run.workflow.phase
    )


def advance_run(run: TaskRun, target: Phase, *, human_approval: bool = False,
                qa_passed: bool = False, review_passed: bool = False) -> TaskRun:
    """Return a new run after a validated one-step workflow transition."""
    if target != Phase.BLOCKED:
        missing_roles = tuple(
            role for role in current_assignments(run)
            if not artifacts_for_role(run, role)
        )
        if missing_roles:
            names = ", ".join(role.value for role in missing_roles)
            raise DispatchError(f"Required role outputs must be recorded before handoff: {names}.")
    try:
        next_state = advance(
            run.workflow, target, human_approval=human_approval,
            qa_passed=qa_passed, review_passed=review_passed,
        )
    except WorkflowError:
        raise
    return replace(run, workflow=next_state)


def record_role_outputs(run: TaskRun, role: Role,
                        outputs: Mapping[str, str]) -> TaskRun:
    """Validate a role's complete output contract and append immutable artifacts."""
    if role not in current_assignments(run):
        raise DispatchError(f"{role.value} is not assigned in phase {run.workflow.phase.value}.")
    if not isinstance(outputs, Mapping):
        raise DispatchError("outputs must be a mapping of artifact kind to text.")
    try:
        required = validate_outputs(role, outputs.keys())
    except WorkflowError as exc:
        raise DispatchError(str(exc)) from exc
    unexpected = set(outputs) - set(required)
    if unexpected:
        raise DispatchError('Unexpected output kinds: ' + ', '.join(sorted(unexpected)))

    if len(run.artifacts) + len(required) > MAX_ARTIFACTS_PER_RUN:
        raise DispatchError(f"A run may contain at most {MAX_ARTIFACTS_PER_RUN} artifacts.")

    additions = []
    existing_ids = {item.artifact_id for item in run.artifacts}
    for kind in required:
        content = outputs[kind]
        if not isinstance(content, str) or not content.strip():
            raise DispatchError(f"Artifact {kind} must contain non-empty text.")
        if len(content) > MAX_ARTIFACT_CHARS:
            raise DispatchError(f"Artifact {kind} exceeds {MAX_ARTIFACT_CHARS} characters.")
        artifact_id = f"{run.task_id}:{role.value}:{kind}"
        if artifact_id in existing_ids:
            raise DispatchError(f"Artifact {artifact_id} already exists; artifacts are append-only.")
        additions.append(Artifact(
            artifact_id=artifact_id, task_id=run.task_id, role=role,
            kind=kind, content=content.strip(), phase=run.workflow.phase,
        ))
    return replace(run, artifacts=run.artifacts + tuple(additions))


def artifacts_for_role(run: TaskRun, role: Role) -> tuple[Artifact, ...]:
    """Read the immutable artifacts produced by one role."""
    return tuple(item for item in run.artifacts if item.role == role)
