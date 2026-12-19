"""Deterministic, provider-neutral AI engineering team contracts.

No model calls, repository access, filesystem access, or Git operations occur here.
"""
from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
from typing import Iterable


class Role(str, Enum):
    COORDINATOR = "coordinator"
    TECHNICAL_LEAD = "technical_lead"
    SPECIALIST_ENGINEER = "specialist_engineer"
    QA_ENGINEER = "qa_engineer"
    SECURITY_REVIEWER = "security_reviewer"
    INDEPENDENT_REVIEWER = "independent_reviewer"


class Phase(str, Enum):
    INTAKE = "intake"
    PLANNING = "planning"
    SPECIALIST_WORK = "specialist_work"
    QA = "qa"
    INDEPENDENT_REVIEW = "independent_review"
    HUMAN_ACCEPTANCE = "human_acceptance"
    COMPLETE = "complete"
    BLOCKED = "blocked"


@dataclass(frozen=True)
class AgentRole:
    role: Role
    purpose: str
    required_outputs: tuple[str, ...]


ROLE_CATALOG: tuple[AgentRole, ...] = (
    AgentRole(Role.COORDINATOR, "Owns task flow, scope, and handoffs.", ("task_record", "status_report")),
    AgentRole(Role.TECHNICAL_LEAD, "Designs the solution and divides work.", ("technical_plan", "acceptance_criteria")),
    AgentRole(Role.SPECIALIST_ENGINEER, "Produces domain-specific implementation proposals.", ("implementation_proposal", "changed_file_list")),
    AgentRole(Role.QA_ENGINEER, "Defines and evaluates reproducible tests.", ("test_plan", "test_evidence")),
    AgentRole(Role.SECURITY_REVIEWER, "Checks data handling, secrets, and permission boundaries.", ("security_findings",)),
    AgentRole(Role.INDEPENDENT_REVIEWER, "Reviews the plan and result independently.", ("review_report", "blockers")),
)


class WorkflowError(ValueError):
    """Raised when an invalid or unauthorized workflow transition is attempted."""


_ALLOWED = {
    Phase.INTAKE: {Phase.PLANNING, Phase.BLOCKED},
    Phase.PLANNING: {Phase.SPECIALIST_WORK, Phase.BLOCKED},
    Phase.SPECIALIST_WORK: {Phase.QA, Phase.BLOCKED},
    Phase.QA: {Phase.INDEPENDENT_REVIEW, Phase.BLOCKED},
    Phase.INDEPENDENT_REVIEW: {Phase.HUMAN_ACCEPTANCE, Phase.BLOCKED},
    Phase.HUMAN_ACCEPTANCE: {Phase.COMPLETE, Phase.BLOCKED},
    Phase.COMPLETE: set(),
    Phase.BLOCKED: set(),
}


@dataclass(frozen=True)
class WorkflowState:
    phase: Phase = Phase.INTAKE
    human_plan_approved: bool = False
    human_implementation_approved: bool = False
    qa_passed: bool = False
    independent_review_passed: bool = False
    human_final_accepted: bool = False
    history: tuple[str, ...] = (Phase.INTAKE.value,)


def advance(state: WorkflowState, target: Phase, *, human_approval: bool = False,
            qa_passed: bool = False, review_passed: bool = False) -> WorkflowState:
    """Advance one step; required approvals/evidence must be explicit."""
    if target not in _ALLOWED[state.phase]:
        raise WorkflowError(f"Transition {state.phase.value} -> {target.value} is not allowed.")

    updates: dict[str, bool] = {}
    if target == Phase.SPECIALIST_WORK:
        if not human_approval:
            raise WorkflowError("Human approval of the technical plan is required.")
        updates["human_plan_approved"] = True
    elif target == Phase.QA:
        if not state.human_plan_approved or not human_approval:
            raise WorkflowError("Human implementation approval is required.")
        updates["human_implementation_approved"] = True
    elif target == Phase.INDEPENDENT_REVIEW:
        if not qa_passed:
            raise WorkflowError("QA must pass with recorded evidence.")
        updates["qa_passed"] = True
    elif target == Phase.HUMAN_ACCEPTANCE:
        if not review_passed:
            raise WorkflowError("Independent review must pass.")
        updates["independent_review_passed"] = True
    elif target == Phase.COMPLETE:
        if not state.human_final_accepted:
            if not human_approval:
                raise WorkflowError("Final human acceptance is required.")
            updates["human_final_accepted"] = True

    return WorkflowState(
        phase=target,
        human_plan_approved=updates.get("human_plan_approved", state.human_plan_approved),
        human_implementation_approved=updates.get("human_implementation_approved", state.human_implementation_approved),
        qa_passed=updates.get("qa_passed", state.qa_passed),
        independent_review_passed=updates.get("independent_review_passed", state.independent_review_passed),
        human_final_accepted=updates.get("human_final_accepted", state.human_final_accepted),
        history=state.history + (target.value,),
    )


def roles_for_task(*, needs_code: bool = True, needs_security: bool = True) -> tuple[Role, ...]:
    """Return a stable role assignment for a task; provider/model choice is separate."""
    roles: list[Role] = [Role.COORDINATOR, Role.TECHNICAL_LEAD]
    if needs_code:
        roles.append(Role.SPECIALIST_ENGINEER)
    roles.append(Role.QA_ENGINEER)
    if needs_security:
        roles.append(Role.SECURITY_REVIEWER)
    roles.append(Role.INDEPENDENT_REVIEWER)
    return tuple(roles)


def validate_outputs(role: Role, outputs: Iterable[str]) -> tuple[str, ...]:
    required = next(item.required_outputs for item in ROLE_CATALOG if item.role == role)
    provided = set(outputs)
    missing = tuple(item for item in required if item not in provided)
    if missing:
        raise WorkflowError(f"{role.value} is missing required outputs: {', '.join(missing)}")
    return required
