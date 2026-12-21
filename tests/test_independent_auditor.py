import unittest

from orchestrator.agents import Phase, Role, WorkflowState
from orchestrator.dispatcher import Artifact, TaskRun, create_run
from orchestrator.independent_auditor import (
    AuditInputError, SecurityFinding, Severity, audit_task_run,
)
from orchestrator.task_contract import parse_task


class IndependentAuditorTests(unittest.TestCase):
    def setUp(self):
        spec = parse_task({
            "task": "Implement bounded parser",
            "project": "test-project",
            "allowed_paths": ["src", "tests"],
        })
        base = create_run(spec, "audit-001")
        artifacts = (
            Artifact("a1", "audit-001", Role.TECHNICAL_LEAD, "acceptance_criteria",
                     "Parser rejects invalid input.", Phase.PLANNING),
            Artifact("a2", "audit-001", Role.SPECIALIST_ENGINEER, "implementation_proposal",
                     "Implement parser and validation.", Phase.SPECIALIST_WORK),
            Artifact("a3", "audit-001", Role.SPECIALIST_ENGINEER, "changed_file_list",
                     "- src/parser.py\n- tests/test_parser.py", Phase.SPECIALIST_WORK),
            Artifact("a4", "audit-001", Role.QA_ENGINEER, "test_evidence",
                     "python -m unittest: OK", Phase.QA),
        )
        self.run = TaskRun(base.task_id, base.spec, WorkflowState(
            phase=Phase.INDEPENDENT_REVIEW), base.assignments, artifacts)

    def test_complete_evidence_passes(self):
        report = audit_task_run(
            self.run,
            observed_changed_paths=("src/parser.py", "tests/test_parser.py"),
            qa_passed=True,
            workspace_audit_passed=True,
        )
        self.assertTrue(report.passed)
        self.assertEqual((), report.blockers)

    def test_out_of_scope_change_is_critical_blocker(self):
        report = audit_task_run(
            self.run,
            observed_changed_paths=("src/parser.py", "docs/secret.txt"),
            qa_passed=True,
            workspace_audit_passed=True,
        )
        self.assertFalse(report.passed)
        self.assertEqual(Severity.CRITICAL, report.blockers[0].severity)
        self.assertEqual("OUT_OF_SCOPE_CHANGES", report.blockers[0].code)

    def test_failed_qa_blocks_acceptance(self):
        report = audit_task_run(
            self.run,
            observed_changed_paths=("src/parser.py", "tests/test_parser.py"),
            qa_passed=False,
            workspace_audit_passed=True,
        )
        self.assertFalse(report.passed)
        self.assertIn("QA_NOT_PASSED", {item.code for item in report.blockers})

    def test_high_security_finding_blocks_acceptance(self):
        report = audit_task_run(
            self.run,
            observed_changed_paths=("src/parser.py", "tests/test_parser.py"),
            qa_passed=True,
            workspace_audit_passed=True,
            security_findings=(SecurityFinding(
                Severity.HIGH, "Unvalidated external input", "Input reaches parser unchecked"
            ),),
        )
        self.assertFalse(report.passed)
        self.assertEqual(Severity.HIGH, report.blockers[0].severity)

    def test_missing_qa_evidence_blocks_even_if_boolean_is_true(self):
        artifacts = tuple(item for item in self.run.artifacts
                          if item.kind != "test_evidence")
        run = TaskRun(self.run.task_id, self.run.spec, self.run.workflow,
                      self.run.assignments, artifacts)
        report = audit_task_run(
            run,
            observed_changed_paths=("src/parser.py", "tests/test_parser.py"),
            qa_passed=True,
            workspace_audit_passed=True,
        )
        self.assertFalse(report.passed)
        self.assertIn("MISSING_TEST_EVIDENCE", {item.code for item in report.blockers})

    def test_unsafe_observed_path_is_rejected(self):
        with self.assertRaises(AuditInputError):
            audit_task_run(
                self.run,
                observed_changed_paths=("src/../outside.py",),
                qa_passed=True,
                workspace_audit_passed=True,
            )

    def test_security_finding_rejects_non_string_title(self):
        with self.assertRaises(AuditInputError):
            audit_task_run(
                self.run,
                observed_changed_paths=("src/parser.py",),
                qa_passed=True,
                workspace_audit_passed=True,
                security_findings=(SecurityFinding(Severity.HIGH, None, "evidence"),),
            )

    def test_security_finding_rejects_non_string_evidence(self):
        with self.assertRaises(AuditInputError):
            audit_task_run(
                self.run,
                observed_changed_paths=("src/parser.py",),
                qa_passed=True,
                workspace_audit_passed=True,
                security_findings=(SecurityFinding(Severity.HIGH, "Finding", 123),),
            )

    def test_wildcard_observed_path_is_rejected(self):
        with self.assertRaises(AuditInputError):
            audit_task_run(
                self.run,
                observed_changed_paths=("src/*.py",),
                qa_passed=True,
                workspace_audit_passed=True,
            )

    def test_workspace_audit_failure_is_critical(self):
        report = audit_task_run(
            self.run,
            observed_changed_paths=("src/parser.py", "tests/test_parser.py"),
            qa_passed=True,
            workspace_audit_passed=False,
        )
        self.assertFalse(report.passed)
        self.assertEqual("WORKSPACE_AUDIT_FAILED", report.blockers[0].code)


if __name__ == "__main__":
    unittest.main()
