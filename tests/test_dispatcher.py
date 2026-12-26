import unittest

from orchestrator.agents import Phase, Role, WorkflowError
from orchestrator.dispatcher import (
    DispatchError, advance_run, artifacts_for_role, create_run,
    current_assignments, record_role_outputs,
)
from orchestrator.task_contract import TaskSpec


def spec():
    return TaskSpec("Build a safe feature", "Demo", ("src/module.py",))


def start_planning(task_id):
    run = create_run(spec(), task_id)
    run = record_role_outputs(run, Role.COORDINATOR, {
        "task_record": "Scope recorded", "status_report": "Ready for planning",
    })
    return advance_run(run, Phase.PLANNING)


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
        run = start_planning("run-003")
        with self.assertRaises(DispatchError):
            record_role_outputs(run, Role.TECHNICAL_LEAD, {"technical_plan": "Plan"})

    def test_unexpected_output_kinds_are_rejected(self):
        run = start_planning("run-extra")
        with self.assertRaises(DispatchError):
            record_role_outputs(run, Role.TECHNICAL_LEAD, {
                "technical_plan": "Plan", "acceptance_criteria": "Criteria",
                "unrequested_extra": "Extra",
            })

    def test_rejects_incomplete_role_output_set_in_persisted_history(self):
        from dataclasses import replace
        run = start_planning("run-partial-role-output")
        tampered = replace(run, artifacts=run.artifacts[:-1])
        with self.assertRaises(DispatchError):
            record_role_outputs(tampered, Role.TECHNICAL_LEAD, {
                "technical_plan": "Plan", "acceptance_criteria": "Criteria",
            })

    def test_outputs_are_recorded_as_immutable_artifacts(self):
        run = start_planning("run-004")
        updated = record_role_outputs(run, Role.TECHNICAL_LEAD, {
            "technical_plan": "Plan v1", "acceptance_criteria": "All checks pass",
        })
        self.assertEqual(len(run.artifacts), 2)
        self.assertEqual(len(updated.artifacts), 4)
        self.assertEqual(artifacts_for_role(updated, Role.TECHNICAL_LEAD)[0].content, "Plan v1")

    def test_duplicate_artifact_ids_are_rejected(self):
        run = start_planning("run-005")
        run = record_role_outputs(run, Role.TECHNICAL_LEAD, {
            "technical_plan": "Plan", "acceptance_criteria": "Criteria",
        })
        with self.assertRaises(DispatchError):
            record_role_outputs(run, Role.TECHNICAL_LEAD, {
                "technical_plan": "Changed", "acceptance_criteria": "Changed",
            })

    def test_artifact_text_must_be_bounded_and_nonempty(self):
        run = start_planning("run-006")
        with self.assertRaises(DispatchError):
            record_role_outputs(run, Role.TECHNICAL_LEAD, {
                "technical_plan": " ", "acceptance_criteria": "Criteria",
            })
        with self.assertRaises(DispatchError):
            record_role_outputs(run, Role.TECHNICAL_LEAD, {
                "technical_plan": "x" * 20_001, "acceptance_criteria": "Criteria",
            })

    def test_handoff_is_blocked_until_current_role_outputs_exist(self):
        run = create_run(spec(), "run-handoff")
        with self.assertRaises(DispatchError):
            advance_run(run, Phase.PLANNING)

    def test_task_ids_are_validated(self):
        for task_id in ("../escape", "", "contains spaces"):
            with self.subTest(task_id=task_id), self.assertRaises(DispatchError):
                create_run(spec(), task_id)


    def test_rejects_artifact_from_another_task(self):
        from dataclasses import replace
        run = start_planning("run-forged-task")
        forged = replace(run.artifacts[0], task_id="other-task")
        tampered = replace(run, artifacts=(forged,) + run.artifacts[1:])
        with self.assertRaises(DispatchError):
            record_role_outputs(tampered, Role.TECHNICAL_LEAD, {
                "technical_plan": "Plan", "acceptance_criteria": "Criteria",
            })

    def test_rejects_artifact_with_unassigned_role_or_phase(self):
        from dataclasses import replace
        run = start_planning("run-forged-phase")
        forged = replace(run.artifacts[0], phase=Phase.SPECIALIST_WORK)
        tampered = replace(run, artifacts=(forged,) + run.artifacts[1:])
        with self.assertRaises(DispatchError):
            advance_run(tampered, Phase.SPECIALIST_WORK, human_approval=True)

    def test_rejects_duplicate_or_unknown_artifact_kinds_in_history(self):
        from dataclasses import replace
        run = start_planning("run-forged-kind")
        forged = replace(run.artifacts[0], kind="unrecognized_output")
        tampered = replace(run, artifacts=(forged,) + run.artifacts[1:])
        with self.assertRaises(DispatchError):
            record_role_outputs(tampered, Role.TECHNICAL_LEAD, {
                "technical_plan": "Plan", "acceptance_criteria": "Criteria",
            })

    def test_rejects_mutable_artifact_history(self):
        from dataclasses import replace
        run = start_planning("run-mutable-history")
        tampered = replace(run, artifacts=list(run.artifacts))
        with self.assertRaises(DispatchError):
            advance_run(tampered, Phase.SPECIALIST_WORK, human_approval=True)

    def test_rejects_forged_workflow_history(self):
        from dataclasses import replace
        run = start_planning("run-forged-history")
        tampered = replace(run, workflow=replace(
            run.workflow, history=("intake", "specialist_work")
        ))
        with self.assertRaises(DispatchError):
            advance_run(tampered, Phase.SPECIALIST_WORK, human_approval=True)


    def test_rejects_tampered_task_scope_before_handoff(self):
        from dataclasses import replace
        run = start_planning("run-forged-scope")
        forged_spec = replace(run.spec, allowed_paths=("src/../secrets",))
        tampered = replace(run, spec=forged_spec)
        with self.assertRaises(DispatchError):
            record_role_outputs(tampered, Role.TECHNICAL_LEAD, {
                "technical_plan": "Plan", "acceptance_criteria": "Criteria",
            })

    def test_rejects_noncanonical_mutable_task_paths(self):
        from dataclasses import replace
        run = start_planning("run-mutable-paths")
        forged_spec = replace(run.spec, allowed_paths=["src/module.py"])
        tampered = replace(run, spec=forged_spec)
        with self.assertRaises(DispatchError):
            advance_run(tampered, Phase.SPECIALIST_WORK, human_approval=True)

    def test_workflow_approval_gates_remain_enforced(self):
        run = start_planning("run-007")
        run = record_role_outputs(run, Role.TECHNICAL_LEAD, {
            "technical_plan": "Plan", "acceptance_criteria": "Criteria",
        })
        with self.assertRaises(WorkflowError):
            advance_run(run, Phase.SPECIALIST_WORK)
        run = advance_run(run, Phase.SPECIALIST_WORK, human_approval=True)
        self.assertEqual(current_assignments(run), (Role.SPECIALIST_ENGINEER,))


if __name__ == "__main__":
    unittest.main()
