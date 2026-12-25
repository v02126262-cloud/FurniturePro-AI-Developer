import unittest
from unittest.mock import patch

from orchestrator.docker_execution import execute_prepared_docker_command
from orchestrator.docker_sandbox import DockerSandboxInvocation
from orchestrator.process_supervisor import ProcessResult
from orchestrator.sandbox import SandboxPlan


class DockerExecutionTests(unittest.TestCase):
    def setUp(self):
        self.image = "registry.example/sandbox@sha256:" + "a" * 64
        self.invocation = DockerSandboxInvocation(
            argv=("docker", "run", "--pull=never", self.image, "python", "-m", "unittest"),
            image=self.image,
            workspace_mount="readonly",
            writable_mounts=(),
            workspace_root="/workspace/job",
            cpu_count=1,
            pids_limit=64,
        )
        self.plan = SandboxPlan(
            task_id="task-1",
            argv=("python", "-m", "unittest", "discover"),
            write_paths=(),
            timeout_seconds=30,
            memory_mb=256,
            output_limit_bytes=4096,
            file_limit=10,
            file_size_limit_bytes=1024,
        )

    def test_passes_exact_prepared_argv_and_policy_limits_to_supervisor(self):
        expected = ProcessResult(0, b"ok", b"", 2, False, False, False)
        launcher = lambda argv: None
        with patch("orchestrator.docker_execution.supervise_process", return_value=expected) as run:
            report = execute_prepared_docker_command(self.invocation, self.plan, launcher)
        run.assert_called_once_with(
            self.invocation.argv, launcher,
            timeout_seconds=30, output_limit_bytes=4096,
        )
        self.assertEqual(report.result, expected)
        self.assertEqual(len(report.command_fingerprint), 64)

    def test_rejects_non_docker_or_unpinned_invocation_before_launch(self):
        bad = DockerSandboxInvocation(
            argv=("sh", "-c", "echo unsafe"), image=self.image,
            workspace_mount="readonly", writable_mounts=(),
            workspace_root="/workspace/job", cpu_count=1, pids_limit=64,
        )
        with patch("orchestrator.docker_execution.supervise_process") as run:
            with self.assertRaises(ValueError):
                execute_prepared_docker_command(bad, self.plan, lambda argv: None)
        run.assert_not_called()


if __name__ == "__main__":
    unittest.main()
