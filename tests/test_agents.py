import unittest

from orchestrator.agents import (
    Phase, Role, WorkflowError, WorkflowState, advance, roles_for_task, validate_outputs,
)


class AgentWorkflowTests(unittest.TestCase):
    def test_role_assignment_includes_independent_review(self):
        roles = roles_for_task()
        self.assertEqual(roles[0], Role.COORDINATOR)
        self.assertEqual(roles[-1], Role.INDEPENDENT_REVIEWER)

    def test_optional_security_role_can_be_omitted(self):
        self.assertNotIn(Role.SECURITY_REVIEWER, roles_for_task(needs_security=False))

    def test_plan_cannot_start_specialist_work_without_human_approval(self):
        state = advance(WorkflowState(), Phase.PLANNING)
        with self.assertRaises(WorkflowError):
            advance(state, Phase.SPECIALIST_WORK)

    def test_implementation_requires_separate_human_approval(self):
        state = advance(WorkflowState(), Phase.PLANNING)
        state = advance(state, Phase.SPECIALIST_WORK, human_approval=True)
        with self.assertRaises(WorkflowError):
            advance(state, Phase.QA)
        state = advance(state, Phase.QA, human_approval=True)
        self.assertTrue(state.human_implementation_approved)

    def test_qa_requires_pass_evidence(self):
        state = advance(WorkflowState(), Phase.PLANNING)
        state = advance(state, Phase.SPECIALIST_WORK, human_approval=True)
        state = advance(state, Phase.QA, human_approval=True)
        with self.assertRaises(WorkflowError):
            advance(state, Phase.INDEPENDENT_REVIEW)
        state = advance(state, Phase.INDEPENDENT_REVIEW, qa_passed=True)
        self.assertTrue(state.qa_passed)

    def test_review_and_final_acceptance_are_required(self):
        state = advance(WorkflowState(), Phase.PLANNING)
        state = advance(state, Phase.SPECIALIST_WORK, human_approval=True)
        state = advance(state, Phase.QA, human_approval=True)
        state = advance(state, Phase.INDEPENDENT_REVIEW, qa_passed=True)
        with self.assertRaises(WorkflowError):
            advance(state, Phase.HUMAN_ACCEPTANCE)
        state = advance(state, Phase.HUMAN_ACCEPTANCE, review_passed=True)
        with self.assertRaises(WorkflowError):
            advance(state, Phase.COMPLETE)
        state = advance(state, Phase.COMPLETE, human_approval=True)
        self.assertEqual(state.phase, Phase.COMPLETE)

    def test_cannot_skip_workflow_phases(self):
        with self.assertRaises(WorkflowError):
            advance(WorkflowState(), Phase.QA)

    def test_role_outputs_are_validated(self):
        with self.assertRaises(WorkflowError):
            validate_outputs(Role.TECHNICAL_LEAD, ("technical_plan",))
        self.assertEqual(
            validate_outputs(Role.TECHNICAL_LEAD, ("technical_plan", "acceptance_criteria")),
            ("technical_plan", "acceptance_criteria"),
        )


if __name__ == "__main__":
    unittest.main()
