import unittest
from dataclasses import replace

from orchestrator.agents import Phase, Role, WorkflowState
from orchestrator.audit_handoff import coordinate_independent_audit
from orchestrator.dispatcher import Artifact, TaskRun, create_run
from orchestrator.independent_auditor import AuditFinding, SecurityFinding, Severity
from orchestrator.remediation_cycle import (
    CycleStatus, RemediationError, authorize_remediation_request,
    create_remediation_cycle, record_remediation_result,
)
from orchestrator.task_contract import parse_task


class RemediationCycleTests(unittest.TestCase):
    def setUp(self):
        self.spec = parse_task({
            "task": "Implement strict parser",
            "project": "test",
            "allowed_paths": ["src", "tests"],
        })
        base = create_run(self.spec, "remediate-001")
        artifacts = (
            Artifact("1", "remediate-001", Role.TECHNICAL_LEAD, "acceptance_criteria",
                     "Reject malformed input.", Phase.PLANNING),
            Artifact("2", "remediate-001", Role.SPECIALIST_ENGINEER, "implementation_proposal",
                     "Implement strict parser.", Phase.SPECIALIST_WORK),
            Artifact("3", "remediate-001", Role.SPECIALIST_ENGINEER, "changed_file_list",
                     "- src/parser.py\n- tests/test_parser.py", Phase.SPECIALIST_WORK),
            Artifact("4", "remediate-001", Role.QA_ENGINEER, "test_evidence",
                     "Initial tests executed.", Phase.QA),
        )
        self.run = TaskRun(base.task_id, base.spec,
                           WorkflowState(phase=Phase.INDEPENDENT_REVIEW),
                           base.assignments, artifacts)

    def failed_handoff(self, *, security=False):
        findings = ()
        if security:
            findings = (SecurityFinding(Severity.HIGH, "Input validation gap",
                                        "Untrusted input is not checked."),)
        return coordinate_independent_audit(
            self.run,
            observed_changed_paths=("src/parser.py", "tests/test_parser.py"),
            qa_passed=False,
            workspace_audit_passed=True,
            security_findings=findings,
        )

    def passed_handoff(self):
        return coordinate_independent_audit(
            self.run,
            observed_changed_paths=("src/parser.py", "tests/test_parser.py"),
            qa_passed=True,
            workspace_audit_passed=True,
        )

    def test_remediation_rejects_handoff_with_forged_decision_flag(self):
        handoff = self.failed_handoff()
        forged = replace(handoff, requires_remediation=False)
        with self.assertRaises(RemediationError):
            create_remediation_cycle(spec=self.spec, handoff=forged)

    def test_remediation_rejects_handoff_with_missing_blockers(self):
        handoff = self.failed_handoff()
        forged = replace(handoff, remediation_items=())
        with self.assertRaises(RemediationError):
            create_remediation_cycle(spec=self.spec, handoff=forged)

    def test_remediation_rejects_handoff_with_forged_report_pass(self):
        handoff = self.failed_handoff()
        forged = replace(handoff, report=replace(handoff.report, passed=True))
        with self.assertRaises(RemediationError):
            create_remediation_cycle(spec=self.spec, handoff=forged)

    def test_remediation_rejects_malformed_audit_finding(self):
        handoff = self.failed_handoff()
        malformed_finding = replace(handoff.report.findings[0], severity=99)
        forged_report = replace(
            handoff.report, findings=(malformed_finding,) + handoff.report.findings[1:]
        )
        forged = replace(handoff, report=forged_report)
        with self.assertRaises(RemediationError):
            create_remediation_cycle(spec=self.spec, handoff=forged)

    def test_rejects_more_blocking_findings_than_remediation_limit(self):
        findings = tuple(
            SecurityFinding(Severity.HIGH, f"Finding {index}", "Evidence.")
            for index in range(21)
        )
        handoff = coordinate_independent_audit(
            self.run,
            observed_changed_paths=("src/parser.py", "tests/test_parser.py"),
            qa_passed=True,
            workspace_audit_passed=True,
            security_findings=findings,
        )
        with self.assertRaisesRegex(RemediationError, "No more than 20 blocking findings"):
            create_remediation_cycle(spec=self.spec, handoff=handoff)

    def test_finding_codes_match_the_findings_in_the_prompt(self):
        handoff = self.failed_handoff()
        extra = tuple(
            AuditFinding(
                code=f"EXTRA_{index}",
                severity=Severity.HIGH,
                title=f"Additional blocker {index}",
                evidence="Additional evidence.",
                recommendation="Address this blocker.",
            )
            for index in range(1, 4)
        )
        findings = handoff.remediation_items + extra
        report = replace(handoff.report, findings=findings, passed=False)
        expanded_handoff = replace(
            handoff, report=report, remediation_items=findings,
        )

        request = create_remediation_cycle(
            spec=self.spec, handoff=expanded_handoff,
        ).attempts[-1]

        self.assertEqual(tuple(item.code for item in findings[:3]), request.finding_codes)
        self.assertIn(findings[0].title, request.prompt)
        self.assertNotIn(findings[3].title, request.prompt)
        self.assertIn("1 additional blockers remain", request.prompt)

    def test_creates_scoped_request_with_parent_link(self):
        cycle = create_remediation_cycle(spec=self.spec, handoff=self.failed_handoff())
        self.assertEqual(CycleStatus.NEEDS_AUTHORIZATION, cycle.status)
        request = cycle.attempts[-1]
        self.assertEqual("remediate-001", request.parent_task_id)
        self.assertEqual(("src", "tests"), request.allowed_paths)
        self.assertIn("QA_NOT_PASSED", request.finding_codes)
        self.assertEqual(1, request.attempt)

    def test_authorization_lookup_rejects_tampered_cycle_snapshot(self):
        first = create_remediation_cycle(spec=self.spec, handoff=self.failed_handoff())
        tampered = replace(first, max_attempts=99)
        with self.assertRaises(RemediationError):
            authorize_remediation_request(tampered, first.attempts[-1].remediation_id)

    def test_authorization_lookup_rejects_malformed_attempt_history(self):
        first = create_remediation_cycle(spec=self.spec, handoff=self.failed_handoff())
        malformed = replace(first, attempts=(first.attempts[0], first.attempts[0]))
        with self.assertRaises(RemediationError):
            authorize_remediation_request(malformed, first.attempts[-1].remediation_id)

    def test_exact_request_lookup_requires_matching_id(self):
        cycle = create_remediation_cycle(spec=self.spec, handoff=self.failed_handoff())
        request = cycle.attempts[-1]
        self.assertEqual(request, authorize_remediation_request(cycle, request.remediation_id))
        with self.assertRaises(RemediationError):
            authorize_remediation_request(cycle, "wrong-id")

    def test_failed_reaudit_creates_next_bounded_attempt(self):
        first = create_remediation_cycle(spec=self.spec, handoff=self.failed_handoff(),
                                         max_attempts=2)
        second = record_remediation_result(first, spec=self.spec,
                                           handoff=self.failed_handoff(security=True))
        self.assertEqual(2, second.attempts_used)
        self.assertEqual(CycleStatus.NEEDS_AUTHORIZATION, second.status)
        self.assertIn("SECURITY_HIGH", second.attempts[-1].finding_codes)

    def test_reaudit_of_child_task_keeps_original_parent_link(self):
        first = create_remediation_cycle(spec=self.spec, handoff=self.failed_handoff(),
                                         max_attempts=2)
        child_id = first.attempts[-1].remediation_id
        child_handoff = self.failed_handoff(security=True)
        child_handoff = replace(
            child_handoff,
            task_id=child_id,
            report=replace(child_handoff.report, task_id=child_id),
        )
        second = record_remediation_result(first, spec=self.spec,
                                           handoff=child_handoff)
        self.assertEqual("remediate-001", second.parent_task_id)
        self.assertEqual("remediate-001", second.attempts[-1].parent_task_id)
        self.assertEqual("remediate-001.fix2", second.attempts[-1].remediation_id)

    def test_successful_reaudit_closes_cycle(self):
        first = create_remediation_cycle(spec=self.spec, handoff=self.failed_handoff())
        done = record_remediation_result(first, spec=self.spec,
                                         handoff=self.passed_handoff())
        self.assertEqual(CycleStatus.PASSED, done.status)
        self.assertEqual(1, done.attempts_used)

    def test_exhausted_cycle_does_not_create_more_attempts(self):
        first = create_remediation_cycle(spec=self.spec, handoff=self.failed_handoff(),
                                         max_attempts=1)
        exhausted = record_remediation_result(first, spec=self.spec,
                                              handoff=self.failed_handoff())
        self.assertEqual(CycleStatus.EXHAUSTED, exhausted.status)
        self.assertEqual(1, exhausted.attempts_used)
        with self.assertRaises(RemediationError):
            record_remediation_result(exhausted, spec=self.spec,
                                      handoff=self.failed_handoff())

    def test_scope_cannot_expand_during_remediation(self):
        first = create_remediation_cycle(spec=self.spec, handoff=self.failed_handoff())
        request = first.attempts[-1]
        self.assertEqual(self.spec.allowed_paths, request.allowed_paths)
        self.assertNotIn("docs", request.allowed_paths)

    def test_tampered_attempt_limit_is_rejected(self):
        first = create_remediation_cycle(
            spec=self.spec, handoff=self.failed_handoff(), max_attempts=2
        )
        tampered = replace(first, max_attempts=99)
        with self.assertRaises(RemediationError):
            record_remediation_result(
                tampered, spec=self.spec, handoff=self.failed_handoff()
            )

    def test_non_boolean_audit_result_is_rejected(self):
        first = create_remediation_cycle(spec=self.spec, handoff=self.failed_handoff())
        malformed = replace(first, latest_audit_passed=0)
        with self.assertRaises(RemediationError):
            record_remediation_result(
                malformed, spec=self.spec, handoff=self.failed_handoff()
            )

    def test_malformed_attempt_history_is_rejected(self):
        first = create_remediation_cycle(spec=self.spec, handoff=self.failed_handoff())
        malformed = replace(first, attempts=(first.attempts[0], first.attempts[0]))
        with self.assertRaises(RemediationError):
            record_remediation_result(
                malformed, spec=self.spec, handoff=self.failed_handoff()
            )

    def test_boolean_attempt_number_is_rejected(self):
        first = create_remediation_cycle(spec=self.spec, handoff=self.failed_handoff())
        request = replace(first.attempts[0], attempt=True)
        malformed = replace(first, attempts=(request,))
        with self.assertRaises(RemediationError):
            record_remediation_result(
                malformed, spec=self.spec, handoff=self.failed_handoff()
            )

    def test_authorization_lookup_rejects_traversal_in_stored_scope(self):
        first = create_remediation_cycle(spec=self.spec, handoff=self.failed_handoff())
        request = replace(first.attempts[0], allowed_paths=("src/../.git",))
        malformed = replace(first, attempts=(request,))
        with self.assertRaises(RemediationError):
            authorize_remediation_request(malformed, request.remediation_id)

    def test_authorization_lookup_rejects_oversized_prompt(self):
        first = create_remediation_cycle(spec=self.spec, handoff=self.failed_handoff())
        request = replace(first.attempts[0], prompt="x" * 12_001)
        malformed = replace(first, attempts=(request,))
        with self.assertRaises(RemediationError):
            authorize_remediation_request(malformed, request.remediation_id)

    def test_mutable_or_non_string_path_payload_is_rejected(self):
        first = create_remediation_cycle(spec=self.spec, handoff=self.failed_handoff())
        request = replace(first.attempts[0], allowed_paths=["src", 7])
        malformed = replace(first, attempts=(request,))
        with self.assertRaises(RemediationError):
            record_remediation_result(
                malformed, spec=self.spec, handoff=self.failed_handoff()
            )

    def test_terminal_status_requires_matching_audit_evidence(self):
        first = create_remediation_cycle(spec=self.spec, handoff=self.failed_handoff())
        malformed = replace(first, status=CycleStatus.PASSED)
        with self.assertRaises(RemediationError):
            record_remediation_result(
                malformed, spec=self.spec, handoff=self.failed_handoff()
            )

    def test_scope_expansion_is_rejected_on_next_attempt(self):
        first = create_remediation_cycle(
            spec=self.spec, handoff=self.failed_handoff(), max_attempts=2
        )
        expanded = replace(self.spec, allowed_paths=("src", "tests", "docs"))
        with self.assertRaises(RemediationError):
            record_remediation_result(
                first, spec=expanded, handoff=self.failed_handoff(security=True)
            )

    def test_project_or_task_change_is_rejected_on_next_attempt(self):
        first = create_remediation_cycle(
            spec=self.spec, handoff=self.failed_handoff(), max_attempts=2
        )
        changed_project = replace(self.spec, project="other-project")
        changed_task = replace(self.spec, task="Different task")
        for changed in (changed_project, changed_task):
            with self.subTest(spec=changed), self.assertRaises(RemediationError):
                record_remediation_result(
                    first, spec=changed, handoff=self.failed_handoff(security=True)
                )

    def test_clean_audit_creates_no_remediation_request(self):
        cycle = create_remediation_cycle(spec=self.spec, handoff=self.passed_handoff())
        self.assertEqual(CycleStatus.PASSED, cycle.status)
        self.assertEqual((), cycle.attempts)

    def test_attempt_limit_is_bounded(self):
        with self.assertRaises(RemediationError):
            create_remediation_cycle(spec=self.spec, handoff=self.failed_handoff(),
                                     max_attempts=6)


if __name__ == "__main__":
    unittest.main()
