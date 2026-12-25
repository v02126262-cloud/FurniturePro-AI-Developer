import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from orchestrator.approvals import ApprovalStage, SQLiteApprovalLedger
from orchestrator.authorized_sandbox_execution import (
    AuthorizedSandboxExecutionError, execute_authorized_sandbox_session,
)
from orchestrator.docker_container_lifecycle import DockerCliBackend, DockerContainerReport
from orchestrator.sandbox import build_sandbox_plan
from orchestrator.sandbox_session import prepare_sandbox_session
from orchestrator.task_contract import TaskSpec
from orchestrator.subprocess_adapter import PosixSubprocessLauncher


class FakeReadOnlyDockerProbe:
    def __init__(self, docker_host, image_digest):
        self.docker_host = docker_host
        self.image_digest = image_digest

    def daemon_info(self):
        return {
            "ID": "rootless-daemon-001",
            "ServerVersion": "27.0.0",
            "SecurityOptions": ["name=rootless"],
        }

    def inspect_image(self, immutable_reference):
        if immutable_reference != self.image_digest:
            raise AssertionError("Unexpected image reference.")
        return {"RepoDigests": [self.image_digest]}


class AuthorizedSandboxExecutionTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.source = self.root / "source"
        (self.source / "src").mkdir(parents=True)
        (self.source / "src" / "app.py").write_text("print('safe')\n", encoding="utf-8")
        self.spec = TaskSpec("Run a bounded check", "AI Developer", ("src/app.py",))
        self.plan = build_sandbox_plan(
            self.spec, "approved-sandbox-001", ("python", "-m", "unittest"),
            (), timeout_seconds=30, memory_mb=128,
        )
        self.image = "registry.example/ai-sandbox@sha256:" + "a" * 64
        self.socket = "unix:///run/user/1000/docker.sock"
        self.probe = FakeReadOnlyDockerProbe(self.socket, self.image)
        launcher = PosixSubprocessLauncher(
            allowed_executables=("/usr/bin/docker",),
            cwd=str(self.root),
            environment={"DOCKER_HOST": self.socket},
        )
        self.backend = DockerCliBackend(launcher)
        self.ledger = SQLiteApprovalLedger(str(self.root / "approvals.sqlite"))

    def tearDown(self):
        self.ledger.close()
        self.temp.cleanup()

    def prepare_approved_session(self):
        session = prepare_sandbox_session(
            self.spec, self.plan, str(self.source), self.image,
        )
        self.ledger.record_decision(
            self.plan.task_id, ApprovalStage.SANDBOX_EXECUTION,
            "human-reviewer", session.manifest.approval_fingerprint, True,
        )
        return session

    @patch("orchestrator.authorized_sandbox_execution.execute_docker_container")
    def test_exact_approval_same_daemon_socket_and_post_run_audit_are_required(self, execute):
        execute.return_value = DockerContainerReport(
            "b" * 64, 0, b"", b"", 0, False, False, False, True,
        )
        with self.prepare_approved_session() as session:
            report = execute_authorized_sandbox_session(
                session, self.spec, self.ledger, self.probe,
                expected_daemon_id="rootless-daemon-001", backend=self.backend,
            )
        execute.assert_called_once()
        self.assertTrue(report.preflight.rootless)
        self.assertTrue(report.preflight.image_preloaded)
        self.assertEqual(report.container.exit_code, 0)
        self.assertEqual(report.workspace_audit.changed_files, ())

    @patch("orchestrator.authorized_sandbox_execution.execute_docker_container")
    def test_missing_approval_fails_before_any_container_execution(self, execute):
        with prepare_sandbox_session(
            self.spec, self.plan, str(self.source), self.image,
        ) as session:
            with self.assertRaises(AuthorizedSandboxExecutionError):
                execute_authorized_sandbox_session(
                    session, self.spec, self.ledger, self.probe,
                    expected_daemon_id="rootless-daemon-001", backend=self.backend,
                )
        execute.assert_not_called()

    @patch("orchestrator.authorized_sandbox_execution.execute_docker_container")
    def test_preflight_probe_and_cli_socket_must_be_identical(self, execute):
        wrong_probe = FakeReadOnlyDockerProbe(
            "unix:///run/user/1001/docker.sock", self.image,
        )
        with self.prepare_approved_session() as session:
            with self.assertRaises(AuthorizedSandboxExecutionError):
                execute_authorized_sandbox_session(
                    session, self.spec, self.ledger, wrong_probe,
                    expected_daemon_id="rootless-daemon-001", backend=self.backend,
                )
        execute.assert_not_called()

    @patch("orchestrator.authorized_sandbox_execution.execute_docker_container")
    def test_approval_revoked_during_preflight_blocks_docker_dispatch(self, execute):
        with self.prepare_approved_session() as session:
            class RevokingProbe(FakeReadOnlyDockerProbe):
                def daemon_info(inner_self):
                    self.ledger.record_decision(
                        self.plan.task_id, ApprovalStage.SANDBOX_EXECUTION,
                        "human-reviewer", session.manifest.approval_fingerprint,
                        False,
                    )
                    return super(RevokingProbe, inner_self).daemon_info()

            probe = RevokingProbe(self.socket, self.image)
            with self.assertRaises(AuthorizedSandboxExecutionError):
                execute_authorized_sandbox_session(
                    session, self.spec, self.ledger, probe,
                    expected_daemon_id="rootless-daemon-001", backend=self.backend,
                )
        execute.assert_not_called()

    @patch("orchestrator.authorized_sandbox_execution.execute_docker_container")
    def test_relative_docker_executable_is_rejected_for_production_execution(self, execute):
        unpinned = DockerCliBackend(
            lambda argv: None, docker_executable="docker", docker_host=self.socket,
        )
        with self.prepare_approved_session() as session:
            with self.assertRaises(AuthorizedSandboxExecutionError):
                execute_authorized_sandbox_session(
                    session, self.spec, self.ledger, self.probe,
                    expected_daemon_id="rootless-daemon-001", backend=unpinned,
                )
        execute.assert_not_called()


if __name__ == "__main__":
    unittest.main()
