import unittest
from dataclasses import replace
from unittest.mock import patch

from orchestrator.docker_execution import execute_prepared_docker_command
from orchestrator.docker_sandbox import DockerSandboxInvocation, build_docker_invocation
from orchestrator.sandbox import build_sandbox_plan
from orchestrator.task_contract import TaskSpec
from orchestrator.process_supervisor import ProcessResult
from orchestrator.sandbox import SandboxPlan


class DockerExecutionTests(unittest.TestCase):
    def setUp(self):
        self.image = "registry.example/sandbox@sha256:" + "a" * 64
        self.spec = TaskSpec("Run isolated tests", "AI Developer", ("tests/test_app.py",))
        self.plan = build_sandbox_plan(
            self.spec, "task-1", ("python", "-m", "unittest", "discover"), (),
            timeout_seconds=30, memory_mb=256,
        )
        self.invocation = build_docker_invocation(
            self.spec, self.plan, "/workspace/job", self.image,
        )

    def test_passes_exact_prepared_argv_and_policy_limits_to_supervisor(self):
        expected = ProcessResult(0, b"ok", b"", 2, False, False, False)
        launcher = lambda argv: None
        with patch("orchestrator.docker_execution.supervise_process", return_value=expected) as run:
            report = execute_prepared_docker_command(self.invocation, self.plan, launcher)
        run.assert_called_once_with(
            self.invocation.argv, launcher,
            timeout_seconds=30, output_limit_bytes=1_000_000,
        )
        self.assertEqual(report.result, expected)
        self.assertEqual(len(report.command_fingerprint), 64)

    def test_rejects_hand_constructed_invocation_before_launch(self):
        bad = DockerSandboxInvocation(
            argv=("sh", "-c", "echo unsafe"), image=self.image, execution_id="forged-test",
            workspace_mount="readonly", writable_mounts=(),
            workspace_root="/workspace/job", cpu_count=1, pids_limit=64,
        )
        with patch("orchestrator.docker_execution.supervise_process") as run:
            with self.assertRaises(ValueError):
                execute_prepared_docker_command(bad, self.plan, lambda argv: None)
        run.assert_not_called()


    def test_rejects_plan_with_increased_timeout_before_launch(self):
        forged_plan = replace(self.plan, timeout_seconds=600)
        with patch("orchestrator.docker_execution.supervise_process") as run:
            with self.assertRaises(ValueError):
                execute_prepared_docker_command(self.invocation, forged_plan, lambda argv: None)
        run.assert_not_called()

    def test_rejects_plan_with_increased_output_limit_before_launch(self):
        forged_plan = replace(self.plan, output_limit_bytes=10_000_000)
        with patch("orchestrator.docker_execution.supervise_process") as run:
            with self.assertRaises(ValueError):
                execute_prepared_docker_command(self.invocation, forged_plan, lambda argv: None)
        run.assert_not_called()


if __name__ == "__main__":
    unittest.main()
