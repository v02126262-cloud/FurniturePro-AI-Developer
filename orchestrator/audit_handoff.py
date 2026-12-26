"""Coordinator-facing audit handoff and remediation decision.

This layer joins deterministic audit evidence to a concise coordinator result.
It deliberately does not change workflow state or authorize a retry.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Iterable

from .dispatcher import TaskRun
from .independent_auditor import (
    AuditFinding, AuditReport, SecurityFinding, audit_task_run,
)


@dataclass(frozen=True)
class AuditHandoff:
    task_id: str
    report: AuditReport
    requires_remediation: bool
    recommended_action: str
    remediation_items: tuple[AuditFinding, ...]


def coordinate_independent_audit(
    run: TaskRun,
    *,
    observed_changed_paths: Iterable[str],
    qa_passed: bool,
    workspace_audit_passed: bool,
    security_findings: Iterable[SecurityFinding] = (),
) -> AuditHandoff:
    """Create an audit result that the coordinator can route for human review.

    Blockers recommend returning the work for correction. The caller must
    obtain any required human authorization and explicitly create a new run
    or approved remediation attempt; this function never advances a phase.
    """
    report = audit_task_run(
        run,
        observed_changed_paths=observed_changed_paths,
        qa_passed=qa_passed,
        workspace_audit_passed=workspace_audit_passed,
        security_findings=security_findings,
    )
    blockers = report.blockers
    if blockers:
        action = "BLOCK_AND_REQUEST_REMEDIATION"
    else:
        action = "READY_FOR_HUMAN_ACCEPTANCE_REVIEW"
    return AuditHandoff(
        task_id=run.task_id,
        report=report,
        requires_remediation=bool(blockers),
        recommended_action=action,
        remediation_items=blockers,
    )
