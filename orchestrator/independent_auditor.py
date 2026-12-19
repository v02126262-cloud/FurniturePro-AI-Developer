"""Deterministic independent audit of a completed engineering task run.

This module evaluates supplied evidence only. It does not inspect a repository,
execute tests, call a model, grant approval, or advance the workflow.
"""
from __future__ import annotations

from dataclasses import dataclass
from enum import IntEnum
from typing import Iterable

from .agents import Role
from .dispatcher import TaskRun, artifacts_for_role

MAX_FINDINGS = 100
MAX_PATHS = 200
MAX_EVIDENCE_CHARS = 2_000


class AuditInputError(ValueError):
    """Raised when audit evidence is malformed or exceeds its bounds."""


class Severity(IntEnum):
    INFO = 0
    LOW = 1
    MEDIUM = 2
    HIGH = 3
    CRITICAL = 4


@dataclass(frozen=True)
class SecurityFinding:
    severity: Severity
    title: str
    evidence: str = ""


@dataclass(frozen=True)
class AuditFinding:
    code: str
    severity: Severity
    title: str
    evidence: str
    recommendation: str


@dataclass(frozen=True)
class AuditReport:
    task_id: str
    passed: bool
    findings: tuple[AuditFinding, ...]

    @property
    def blockers(self) -> tuple[AuditFinding, ...]:
        return tuple(item for item in self.findings
                     if item.severity >= Severity.HIGH)


def _artifact(run: TaskRun, role: Role, kind: str) -> str | None:
    matches = tuple(item for item in artifacts_for_role(run, role)
                    if item.kind == kind)
    return matches[0].content if len(matches) == 1 else None


def _safe_observed_path(value: str) -> str:
    if not isinstance(value, str) or not value or len(value) > 240:
        raise AuditInputError("Observed paths must be non-empty strings up to 240 characters.")
    path = value.replace("\\", "/")
    parts = path.split("/")
    if (path.startswith("/") or ":" in path or
            any(part in {"", ".", ".."} or part.casefold() == ".git"
                for part in parts) or
            any(ord(ch) < 32 or ord(ch) == 127 for ch in path)):
        raise AuditInputError("Observed path is not a safe relative repository path.")
    return path


def _within_scope(path: str, allowed_paths: tuple[str, ...]) -> bool:
    return any(path == allowed or path.startswith(allowed.rstrip("/") + "/")
               for allowed in allowed_paths)


def audit_task_run(
    run: TaskRun,
    *,
    observed_changed_paths: Iterable[str],
    qa_passed: bool,
    workspace_audit_passed: bool,
    security_findings: Iterable[SecurityFinding] = (),
) -> AuditReport:
    """Audit the TaskRun against explicit external evidence and declared scope.

    A pass means no HIGH/CRITICAL finding was identified by these deterministic
    checks. It is not a substitute for human acceptance or source-code review.
    """
    if not isinstance(run, TaskRun):
        raise AuditInputError("run must be a TaskRun.")
    if not isinstance(qa_passed, bool) or not isinstance(workspace_audit_passed, bool):
        raise AuditInputError("QA and workspace audit results must be explicit booleans.")

    paths = tuple(_safe_observed_path(item) for item in observed_changed_paths)
    if len(paths) > MAX_PATHS:
        raise AuditInputError(f"No more than {MAX_PATHS} observed paths may be audited.")
    if len(set(paths)) != len(paths):
        raise AuditInputError("Observed changed paths must be unique.")

    supplied_security = tuple(security_findings)
    if len(supplied_security) > MAX_FINDINGS:
        raise AuditInputError(f"No more than {MAX_FINDINGS} security findings may be supplied.")
    for item in supplied_security:
        if not isinstance(item, SecurityFinding) or not isinstance(item.severity, Severity):
            raise AuditInputError("Each security finding must use SecurityFinding and Severity.")
        if not item.title.strip() or len(item.title) > MAX_EVIDENCE_CHARS:
            raise AuditInputError("Security finding titles must be non-empty and bounded.")
        if len(item.evidence) > MAX_EVIDENCE_CHARS:
            raise AuditInputError("Security finding evidence exceeds the size limit.")

    findings: list[AuditFinding] = []

    def add(code: str, severity: Severity, title: str,
            evidence: str, recommendation: str) -> None:
        findings.append(AuditFinding(code, severity, title, evidence, recommendation))

    plan = _artifact(run, Role.TECHNICAL_LEAD, "acceptance_criteria")
    proposal = _artifact(run, Role.SPECIALIST_ENGINEER, "implementation_proposal")
    declared = _artifact(run, Role.SPECIALIST_ENGINEER, "changed_file_list")
    test_evidence = _artifact(run, Role.QA_ENGINEER, "test_evidence")
    review = _artifact(run, Role.INDEPENDENT_REVIEWER, "review_report")

    if not plan:
        add("MISSING_ACCEPTANCE_CRITERIA", Severity.HIGH,
            "Acceptance criteria are missing.", "technical_lead.acceptance_criteria absent",
            "Return the task to planning and record testable acceptance criteria.")
    if not proposal:
        add("MISSING_IMPLEMENTATION", Severity.HIGH,
            "Implementation proposal is missing.", "specialist_engineer.implementation_proposal absent",
            "Require an implementation proposal before independent acceptance.")
    if not declared:
        add("MISSING_CHANGED_FILE_LIST", Severity.HIGH,
            "The engineer did not declare changed files.", "specialist_engineer.changed_file_list absent",
            "Record the exact intended file list and compare it with workspace evidence.")
    if not test_evidence:
        add("MISSING_TEST_EVIDENCE", Severity.HIGH,
            "QA evidence is missing.", "qa_engineer.test_evidence absent",
            "Run the defined tests and attach reproducible command/output evidence.")
    if not qa_passed:
        add("QA_NOT_PASSED", Severity.HIGH,
            "QA did not report a passing result.", "qa_passed=False",
            "Fix failures and rerun the complete required test set.")
    if not workspace_audit_passed:
        add("WORKSPACE_AUDIT_FAILED", Severity.CRITICAL,
            "The post-run workspace audit failed.", "workspace_audit_passed=False",
            "Quarantine the workspace, investigate unexpected writes, and rebuild from a clean stage.")
    if not review:
        add("MISSING_INDEPENDENT_REVIEW", Severity.HIGH,
            "Independent reviewer report is missing.", "independent_reviewer.review_report absent",
            "Obtain a separate review report before requesting human acceptance.")

    out_of_scope = tuple(path for path in paths
                         if not _within_scope(path, run.spec.allowed_paths))
    if out_of_scope:
        add("OUT_OF_SCOPE_CHANGES", Severity.CRITICAL,
            "Observed changes exceed the task's allowed paths.",
            ", ".join(out_of_scope),
            "Discard or quarantine out-of-scope changes and obtain a newly scoped approval.")

    if declared:
        declared_paths = set()
        for line in declared.splitlines():
            candidate = line.strip().lstrip("-*• ").strip().strip("`")
            if not candidate or candidate.endswith(":"):
                continue
            try:
                declared_paths.add(_safe_observed_path(candidate))
            except AuditInputError:
                # The engineer's prose is untrusted; malformed entries are
                # reported rather than interpreted as filesystem paths.
                add("MALFORMED_DECLARED_PATH", Severity.MEDIUM,
                    "The declared file list contains a malformed path.",
                    candidate[:MAX_EVIDENCE_CHARS],
                    "Provide a plain list of normalized relative paths.")
        undeclared = tuple(path for path in paths if path not in declared_paths)
        if undeclared:
            add("UNDECLARED_CHANGES", Severity.HIGH,
                "Observed changes were not declared by the engineer.",
                ", ".join(undeclared),
                "Reconcile the file manifest and repeat the workspace audit.")

    for item in supplied_security:
        add("SECURITY_" + item.severity.name,
            item.severity, item.title, item.evidence,
            "Resolve the finding and submit fresh evidence for re-audit.")

    findings.sort(key=lambda item: (-int(item.severity), item.code, item.title))
    return AuditReport(run.task_id,
                       not any(item.severity >= Severity.HIGH for item in findings),
                       tuple(findings))
