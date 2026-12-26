import unittest
from dataclasses import replace

from orchestrator.agent_execution_manager import AgentExecutionError
from orchestrator.agents import Phase, Role
from orchestrator.dispatcher import Assignment, create_run
from orchestrator.task_contract import TaskSpec
from orchestrator.team_coordinator import execute_active_team


class TeamCoordinatorTests(unittest.TestCase):
    def setUp(self):
        self.run = create_run(
            TaskSpec(
                task="Implement bounded validation.",
                project="AI Developer",
                allowed_paths=("orchestrator/validation.py",),
            ),
            "team-001",
        )

    @staticmethod
    def coordinator_runner(request):
        return {
            "task_record": "Scope checked.",
            "status_report": "Ready for technical planning.",
        }

    def test_runs_all_active_roles_in_assignment_order(self):
        report = execute_active_team(
            self.run, {Role.COORDINATOR: self.coordinator_runner}
        )
        self.assertEqual(report.completed_roles, (Role.COORDINATOR,))
        self.assertEqual(report.artifact_count, 2)
        self.assertEqual(len(report.run.artifacts), 2)
        self.assertEqual(len(self.run.artifacts), 0)

    def test_missing_active_runner_fails_before_any_provider_call(self):
        calls = []
        # Put a second role in the current phase to exercise the all-runner
        # preflight. The normal workflow assigns only the coordinator to intake.
        multi_role_run = replace(
            self.run,
            assignments=self.run.assignments + (
                Assignment(Role.TECHNICAL_LEAD, Phase.INTAKE),
            ),
        )
        with self.assertRaises(AgentExecutionError):
            execute_active_team(
                multi_role_run,
                {Role.COORDINATOR: lambda req: calls.append(req)},
            )
        self.assertEqual(calls, [])

    def test_failed_agent_returns_no_partial_run(self):
        calls = []
        def failing(request):
            calls.append(request)
            raise TimeoutError("provider unavailable")
        with self.assertRaises(AgentExecutionError):
            execute_active_team(self.run, {Role.COORDINATOR: failing})
        self.assertEqual(len(calls), 1)
        self.assertEqual(self.run.artifacts, ())

    def test_rejects_empty_phase(self):
        completed = type(self.run)(
            task_id=self.run.task_id,
            spec=self.run.spec,
            workflow=type(self.run.workflow)(
                phase=__import__("orchestrator.agents", fromlist=["Phase"]).Phase.COMPLETE,
                history=("intake", "complete"),
            ),
            assignments=self.run.assignments,
            artifacts=self.run.artifacts,
        )
        with self.assertRaises(AgentExecutionError):
            execute_active_team(completed, {})


if __name__ == "__main__":
    unittest.main()
