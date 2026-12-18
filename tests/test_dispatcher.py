import unittest

from orchestrator.agents import Phase, Role, WorkflowError
from orchestrator.dispatcher import (
    DispatchError, advance_run, artifacts_for_role, create_run,
    current_assignments, record_role_outputs,
)
from orchestrator.task_contract import TaskSpec


def spec():
    return TaskSpec("Build a safe feature", "Demo", ("src/module.py",))


class DispatcherTests(unittest.TestCase):
    def test_run_routes_coordinator_then_technical_lead(self):
        run = create_run(spec(), "run-001")
        self.assertEqual(current_assignments(run), (Role.COORDINATOR,))
        run = record_role_outputs(run, Role.COORDINATOR, {
            "task_record": "Scope recorded", "status_report": "Accepted for planning",
        })
        run = advance_run(run, Phase.PLANNING)
        self.assertEqual(current_assignments(run), (Role.TECHNICAL_LEAD,))

    def test_wrong_role_cannot_write_in_current_phase(self):
        run = create_run(spec(), "run-002")
        with self.assertRaises(DispatchError):
            record_role_outputs(run, Role.SPECIALIST_ENGINEER, {
                "implementation_proposal": "x", "changed_file_list": "x",
            })

    def test_role_must_supply_complete_output_contract(self):
        run = advance_run(create_run(spec(), "run-003"), Phase.PLANNING)
        with self.assertRaises(DispatchError):
            record_role_outputs(run, Role.TECHNICAL_LEAD, {"technical_plan": "Plan"})

    def test_unexpected_output_kinds_are_rejected(self):
        run = advance_run(create_run(spec(), "run-extra"), Phase.PLANNING)
        with self.assertRaises(DispatchError):
            record_role_outputs(run, Role.TECHNICAL_LEAD, {
                "technical_plan": "Plan", "acceptance_criteria": "Criteria",
                "unrequested_extra": "Extra",
            })

    def test_outputs_are_recorded_as_immutable_artifacts(self):
        run = advance_run(create_run(spec(), "run-004"), Phase.PLANNING)
        updated = record_role_outputs(run, Role.TECHNICAL_LEAD, {
            "technical_plan": "Plan v1", "acceptance_criteria": "All checks pass",
        })
        self.assertEqual(len(run.artifacts), 0)
        self.assertEqual(len(updated.artifacts), 2)
        self.assertEqual(artifacts_for_role(updated, Role.TECHNICAL_LEAD)[0].content, "Plan v1")

    def test_duplicate_artifact_ids_are_rejected(self):
        run = advance_run(create_run(spec(), "run-005"), Phase.PLANNING)
        run = record_role_outputs(run, Role.TECHNICAL_LEAD, {
            "technical_plan": "Plan", "acceptance_criteria": "Criteria",
        })
        with self.assertRaises(DispatchError):
            record_role_outputs(run, Role.TECHNICAL_LEAD, {
                "technical_plan": "Changed", "acceptance_criteria": "Changed",
            })

    def test_artifact_text_must_be_bounded_and_nonempty(self):
        run = advance_run(create_run(spec(), "run-006"), Phase.PLANNING)
        with self.assertRaises(DispatchError):
            record_role_outputs(run, Role.TECHNICAL_LEAD, {
                "technical_plan": " ", "acceptance_criteria": "Criteria",
            })
        with self.assertRaises(DispatchError):
            record_role_outputs(run, Role.TECHNICAL_LEAD, {
                "technical_plan": "x" * 20_001, "acceptance_criteria": "Criteria",
            })

    def test_task_ids_are_validated(self):
        for task_id in ("../escape", "", "contains spaces"):
            with self.subTest(task_id=task_id), self.assertRaises(DispatchError):
                create_run(spec(), task_id)

    def test_workflow_approval_gates_remain_enforced(self):
        run = advance_run(create_run(spec(), "run-007"), Phase.PLANNING)
        with self.assertRaises(WorkflowError):
            advance_run(run, Phase.SPECIALIST_WORK)
        run = advance_run(run, Phase.SPECIALIST_WORK, human_approval=True)
        self.assertEqual(current_assignments(run), (Role.SPECIALIST_ENGINEER,))


if __name__ == "__main__":
    unittest.main()
