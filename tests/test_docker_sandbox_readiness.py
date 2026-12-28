import unittest
from unittest.mock import patch

from orchestrator.docker_preflight import DockerPreflightReport
from orchestrator.docker_sandbox import build_docker_invocation
from orchestrator.sandbox import build_sandbox_plan
from orchestrator.task_contract import TaskSpec
from orchestrator.docker_sandbox_readiness import prepare_docker_sandbox


class DockerSandboxReadinessTests(unittest.TestCase):
    def test_preflight_runs_before_invocation_is_built(self):
        report = DockerPreflightReport(
            daemon_id="PINNED", server_version="27.5.1",
            image_digest="registry.example/sandbox@sha256:" + "a" * 64,
            rootless=True, image_preloaded=True,
        )
        spec = TaskSpec("Run isolated tests", "AI Developer", ("tests/test_app.py",))
        plan = build_sandbox_plan(
            spec, "readiness-test", ("python", "-m", "unittest"), (),
            timeout_seconds=30, memory_mb=128,
        )
        invocation = build_docker_invocation(
            spec, plan, "/workspace/job", report.image_digest,
            execution_id="readiness-attempt-4",
        )
        with patch(
            "orchestrator.docker_sandbox_readiness.verify_docker_host",
            return_value=report,
        ) as preflight, patch(
            "orchestrator.docker_sandbox_readiness.build_docker_invocation",
            return_value=invocation,
        ) as build:
            result = prepare_docker_sandbox(
                object(), expected_daemon_id="PINNED", spec=object(),
                plan=object(), workspace_root="/workspace/job",
                image_digest=report.image_digest, execution_id="readiness-attempt-4",
            )
        preflight.assert_called_once()
        build.assert_called_once()
        self.assertEqual(result.preflight, report)
        self.assertEqual(result.invocation, invocation)

    def test_preflight_failure_prevents_command_construction(self):
        with patch(
            "orchestrator.docker_sandbox_readiness.verify_docker_host",
            side_effect=RuntimeError("untrusted daemon"),
        ), patch(
            "orchestrator.docker_sandbox_readiness.build_docker_invocation"
        ) as build:
            with self.assertRaises(RuntimeError):
                prepare_docker_sandbox(
                    object(), expected_daemon_id="PINNED", spec=object(),
                    plan=object(), workspace_root="/workspace/job",
                    image_digest="registry.example/sandbox@sha256:" + "a" * 64,
                )
        build.assert_not_called()


if __name__ == "__main__":
    unittest.main()
