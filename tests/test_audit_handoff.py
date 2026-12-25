import unittest

from orchestrator.agents import Phase, Role, WorkflowState
from orchestrator.audit_handoff import coordinate_independent_audit
from orchestrator.dispatcher import Artifact, TaskRun, create_run
from orchestrator.task_contract import parse_task


class AuditHandoffTests(unittest.TestCase):
    def setUp(self):
        spec = parse_task({
            "task": "Implement parser",
            "project": "test",
            "allowed_paths": ["src", "tests"],
        })
        base = create_run(spec, "handoff-001")
        artifacts = (
            Artifact("1", "handoff-001", Role.TECHNICAL_LEAD, "acceptance_criteria",
                     "Reject invalid input.", Phase.PLANNING),
            Artifact("2", "handoff-001", Role.SPECIALIST_ENGINEER, "implementation_proposal",
                     "Implement strict parser.", Phase.SPECIALIST_WORK),
            Artifact("3", "handoff-001", Role.SPECIALIST_ENGINEER, "changed_file_list",
                     "- src/parser.py\n- tests/test_parser.py", Phase.SPECIALIST_WORK),
            Artifact("4", "handoff-001", Role.QA_ENGINEER, "test_evidence",
                     "All unit tests passed.", Phase.QA),
        )
        self.run = TaskRun(base.task_id, base.spec,
                           WorkflowState(phase=Phase.INDEPENDENT_REVIEW),
                           base.assignments, artifacts)

    def test_pass_routes_to_human_acceptance_without_advancing(self):
        original_state = self.run.workflow
        result = coordinate_independent_audit(
            self.run,
            observed_changed_paths=("src/parser.py", "tests/test_parser.py"),
            qa_passed=True,
            workspace_audit_passed=True,
        )
        self.assertFalse(result.requires_remediation)
        self.assertEqual("READY_FOR_HUMAN_ACCEPTANCE_REVIEW",
                         result.recommended_action)
        self.assertEqual(original_state, self.run.workflow)

    def test_blocker_routes_to_remediation_without_auto_retry(self):
        original_state = self.run.workflow
        result = coordinate_independent_audit(
            self.run,
            observed_changed_paths=("src/parser.py", "outside/extra.py"),
            qa_passed=True,
            workspace_audit_passed=True,
        )
        self.assertTrue(result.requires_remediation)
        self.assertEqual("BLOCK_AND_REQUEST_REMEDIATION",
                         result.recommended_action)
        self.assertTrue(result.remediation_items)
        self.assertEqual(original_state, self.run.workflow)


if __name__ == "__main__":
    unittest.main()
