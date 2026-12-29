"""In-memory task dispatch and append-only artifact registry.

This module is deliberately ephemeral: it performs no file I/O, persistence,
model calls, repository access, code execution, or Git operations.
"""
from __future__ import annotations

from dataclasses import dataclass, replace
import re
from typing import Mapping

from .agents import Phase, ROLE_CATALOG, Role, WorkflowError, WorkflowState, advance, roles_for_task, validate_outputs
from .task_contract import TaskContractError, TaskSpec, parse_task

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
    execution_id: str | None = None
    request_revision: str | None = None
    attempt_id: str | None = None
    provider_id: str | None = None
    model_id: str | None = None


@dataclass(frozen=True)
class TaskRun:
    task_id: str
    spec: TaskSpec
    workflow: WorkflowState
    assignments: tuple[Assignment, ...]
    artifacts: tuple[Artifact, ...] = ()


def validate_run_snapshot(run: TaskRun) -> None:
    """Validate persisted/in-memory task and artifact history before any handoff."""
    if not isinstance(run, TaskRun):
        raise DispatchError("A valid TaskRun is required.")
    if not isinstance(run.task_id, str) or not _TASK_ID.fullmatch(run.task_id):
        raise DispatchError("TaskRun contains an invalid task ID.")
    if not isinstance(run.spec, TaskSpec):
        raise DispatchError("TaskRun contains an invalid task specification.")
    try:
        canonical_spec = parse_task({
            "task": run.spec.task,
            "project": run.spec.project,
            "allowed_paths": list(run.spec.allowed_paths),
            "required_capabilities": list(run.spec.required_capabilities),
            "required_roles": list(run.spec.required_roles),
            "priority": run.spec.priority,
        })
    except (TaskContractError, TypeError) as exc:
        raise DispatchError("TaskRun task specification failed contract validation.") from exc
    if canonical_spec != run.spec:
        raise DispatchError("TaskRun task specification is not canonical.")
    if not isinstance(run.workflow, WorkflowState) or not isinstance(run.workflow.phase, Phase):
        raise DispatchError("TaskRun contains an invalid workflow state.")
    if not isinstance(run.workflow.history, tuple) or not run.workflow.history:
        raise DispatchError("Workflow history must be a non-empty immutable tuple.")
    valid_phases = tuple(item.value for item in Phase)
    history = run.workflow.history
    if (history[0] != Phase.INTAKE.value or history[-1] != run.workflow.phase.value
            or any(not isinstance(item, str) or item not in valid_phases for item in history)
            or len(history) > len(Phase)):
        raise DispatchError("Workflow history does not match the current phase.")
    path = (Phase.INTAKE.value, Phase.PLANNING.value, Phase.SPECIALIST_WORK.value,
            Phase.QA.value, Phase.INDEPENDENT_REVIEW.value,
            Phase.HUMAN_ACCEPTANCE.value, Phase.COMPLETE.value)
    for previous, current in zip(history, history[1:]):
        if current == Phase.BLOCKED.value:
            if previous in {Phase.COMPLETE.value, Phase.BLOCKED.value}:
                raise DispatchError("Workflow history contains an invalid blocked transition.")
        elif previous not in path or current not in path or path.index(current) != path.index(previous) + 1:
            raise DispatchError("Workflow history contains a skipped or reversed phase.")
    if not isinstance(run.assignments, tuple):
        raise DispatchError("Role assignments must be an immutable tuple.")
    assignment_by_role = {}
    for assignment in run.assignments:
        if (not isinstance(assignment, Assignment) or not isinstance(assignment.role, Role)
                or not isinstance(assignment.phase, Phase) or assignment.role in assignment_by_role):
            raise DispatchError("TaskRun contains malformed or duplicate role assignments.")
        assignment_by_role[assignment.role] = assignment.phase
    expected_phase = {
        Role.COORDINATOR: Phase.INTAKE,
        Role.TECHNICAL_LEAD: Phase.PLANNING,
        Role.SPECIALIST_ENGINEER: Phase.SPECIALIST_WORK,
        Role.QA_ENGINEER: Phase.QA,
        Role.SECURITY_REVIEWER: Phase.INDEPENDENT_REVIEW,
        Role.INDEPENDENT_REVIEWER: Phase.INDEPENDENT_REVIEW,
    }
    if any(expected_phase[role] != phase for role, phase in assignment_by_role.items()):
        raise DispatchError("Role assignment does not match the role catalog.")
    if not isinstance(run.artifacts, tuple) or len(run.artifacts) > MAX_ARTIFACTS_PER_RUN:
        raise DispatchError("Artifact history must be a bounded immutable tuple.")
    seen_ids = set()
    seen_outputs = set()
    phase_position = {item.value: index for index, item in enumerate(Phase)}
    for artifact in run.artifacts:
        if (not isinstance(artifact, Artifact) or artifact.task_id != run.task_id
                or not isinstance(artifact.role, Role) or not isinstance(artifact.phase, Phase)
                or not isinstance(artifact.kind, str) or not isinstance(artifact.content, str)
                or not artifact.content.strip() or artifact.content != artifact.content.strip()
                or len(artifact.content) > MAX_ARTIFACT_CHARS):
            raise DispatchError("TaskRun contains a malformed artifact.")
        expected_id = f"{run.task_id}:{artifact.role.value}:{artifact.kind}"
        assignment_phase = assignment_by_role.get(artifact.role)
        required = next(item.required_outputs for item in ROLE_CATALOG if item.role == artifact.role)
        key = (artifact.role, artifact.kind)
        if (artifact.artifact_id != expected_id or artifact.artifact_id in seen_ids
                or key in seen_outputs or artifact.kind not in required
                or assignment_phase != artifact.phase
                or artifact.phase.value not in history
                or phase_position[artifact.phase.value] > phase_position[run.workflow.phase.value]):
            raise DispatchError("TaskRun artifact history has a forged, duplicate, or out-of-phase record.")
        provenance = (
            artifact.execution_id, artifact.request_revision, artifact.provider_id, artifact.model_id,
        )
        if any(value is not None for value in provenance):
            if any(not isinstance(value, str) or not value.strip() for value in provenance):
                raise DispatchError("Artifact provider provenance is incomplete.")
            if (len(artifact.request_revision) != 64
                    or any(ch not in "0123456789abcdef" for ch in artifact.request_revision)):
                raise DispatchError("Artifact request revision must be a lowercase SHA-256 digest.")
            if artifact.attempt_id is not None and (
                not isinstance(artifact.attempt_id, str) or not artifact.attempt_id.strip()
                or len(artifact.attempt_id) > 128
            ):
                raise DispatchError("Artifact attempt ID is invalid.")
        elif artifact.attempt_id is not None:
            raise DispatchError("Artifact attempt ID cannot exist without provider provenance.")
        seen_ids.add(artifact.artifact_id)
        seen_outputs.add(key)
    for flag in ("human_plan_approved", "human_implementation_approved", "qa_passed",
                 "independent_review_passed", "human_final_accepted"):
        if not isinstance(getattr(run.workflow, flag), bool):
            raise DispatchError(f"Workflow field {flag} must be a boolean.")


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
    validate_run_snapshot(run)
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


def record_role_outputs(
    run: TaskRun, role: Role, outputs: Mapping[str, str],
    *, provenance: Mapping[str, str | None] | None = None,
) -> TaskRun:
    """Validate a role's complete output contract and append immutable artifacts."""
    validate_run_snapshot(run)
    if not isinstance(role, Role) or role not in current_assignments(run):
        raise DispatchError("The requested role is not assigned in the current workflow phase.")
    if not isinstance(outputs, Mapping):
        raise DispatchError("outputs must be a mapping of artifact kind to text.")
    provenance = {} if provenance is None else dict(provenance)
    allowed_provenance = {"execution_id", "request_revision", "attempt_id", "provider_id", "model_id"}
    if set(provenance) - allowed_provenance:
        raise DispatchError("Artifact provenance contains unsupported fields.")
    if any(value is not None and not isinstance(value, str) for value in provenance.values()):
        raise DispatchError("Artifact provenance values must be text or None.")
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
            execution_id=provenance.get("execution_id"),
            request_revision=provenance.get("request_revision"),
            attempt_id=provenance.get("attempt_id"),
            provider_id=provenance.get("provider_id"),
            model_id=provenance.get("model_id"),
        ))
    return replace(run, artifacts=run.artifacts + tuple(additions))


def artifacts_for_role(run: TaskRun, role: Role) -> tuple[Artifact, ...]:
    """Read the immutable artifacts produced by one role."""
    return tuple(item for item in run.artifacts if item.role == role)
