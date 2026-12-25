import unittest

from orchestrator.agent_execution_manager import (
    AgentExecutionError,
    build_agent_request,
    execute_current_agent,
)
from orchestrator.agents import Role
from orchestrator.dispatcher import create_run
from orchestrator.task_contract import TaskSpec


class AgentExecutionManagerTests(unittest.TestCase):
    def setUp(self):
        self.spec = TaskSpec(
            task="Add a safe validation function.",
            project="FurniturePro-AI-Developer",
            allowed_paths=("orchestrator/validation.py",),
        )
        self.run = create_run(self.spec, "run-001")

    def test_builds_scoped_request_for_active_role(self):
        request = build_agent_request(self.run, Role.COORDINATOR)
        self.assertEqual(request.task_id, "run-001")
        self.assertEqual(request.role, Role.COORDINATOR)
        self.assertEqual(request.phase, "intake")
        self.assertEqual(request.prior_artifacts, ())

    def test_rejects_role_outside_current_phase(self):
        with self.assertRaises(AgentExecutionError):
            build_agent_request(self.run, Role.SPECIALIST_ENGINEER)

    def test_executes_one_role_and_records_contract_outputs(self):
        def runner(request):
            self.assertEqual(request.role, Role.COORDINATOR)
            return {
                "task_record": "Validated task scope.",
                "status_report": "Ready for planning.",
            }
        updated = execute_current_agent(self.run, Role.COORDINATOR, runner)
        self.assertEqual(len(updated.artifacts), 2)
        self.assertEqual(len(self.run.artifacts), 0)

    def test_malformed_provider_output_does_not_mutate_original_run(self):
        with self.assertRaises(AgentExecutionError):
            execute_current_agent(
                self.run, Role.COORDINATOR,
                lambda request: {"unexpected": "not a valid contract"},
            )
        self.assertEqual(self.run.artifacts, ())

    def test_provider_failure_is_reported_without_retry(self):
        calls = []
        def runner(request):
            calls.append(request)
            raise TimeoutError("provider timeout")
        with self.assertRaises(AgentExecutionError):
            execute_current_agent(self.run, Role.COORDINATOR, runner)
        self.assertEqual(len(calls), 1)


if __name__ == "__main__":
    unittest.main()
