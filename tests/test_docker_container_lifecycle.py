import tempfile
import unittest
from unittest.mock import patch

from orchestrator.docker_container_lifecycle import (
    DockerCleanupError,
    DockerCliBackend,
    DockerContainerTimeout,
    DockerLifecycleError,
    execute_docker_container,
)
from orchestrator.docker_sandbox import DockerSandboxInvocation
from orchestrator.process_supervisor import ProcessResult
from orchestrator.subprocess_adapter import PosixSubprocessLauncher


class FakeBackend:
    def __init__(self):
        self.calls = []
        self.fail = None
        self.wait_timeout = False
        self.exit_code = 0

    def _call(self, name, *args):
        self.calls.append((name, *args))
        if self.fail == name:
            raise RuntimeError(name + " failed")

    def create(self, invocation, timeout_seconds):
        self._call("create", timeout_seconds)
        return "a" * 64

    def start(self, container_id, timeout_seconds):
        self._call("start", container_id, timeout_seconds)

    def wait(self, container_id, timeout_seconds):
        self._call("wait", container_id, timeout_seconds)
        if self.wait_timeout:
            raise DockerContainerTimeout("expired")
        return self.exit_code

    def logs(self, container_id, timeout_seconds, output_limit_bytes):
        self._call("logs", container_id, timeout_seconds, output_limit_bytes)
        return ProcessResult(0, b"stdout", b"stderr", 12, False, False, False)

    def stop(self, container_id, timeout_seconds):
        self._call("stop", container_id, timeout_seconds)

    def remove(self, container_id, timeout_seconds):
        self._call("remove", container_id, timeout_seconds)


class DockerCliBackendTests(unittest.TestCase):
    def setUp(self):
        self.invocation = DockerSandboxInvocation(
            argv=("docker", "run", "--rm", "--pull=never", "image@sha256:" + "a" * 64, "python"),
            image="image@sha256:" + "a" * 64, workspace_mount="ro",
            writable_mounts=(), workspace_root="/srv/work", cpu_count=1, pids_limit=64,
        )
        self.backend = DockerCliBackend(lambda argv: None)

    @patch("orchestrator.docker_container_lifecycle.supervise_process")
    def test_create_converts_run_to_create_and_removes_auto_remove(self, supervise):
        supervise.return_value = ProcessResult(0, b"a" * 64, b"", 64, False, False, False)
        self.assertEqual(self.backend.create(self.invocation, 5), "a" * 64)
        self.assertEqual(supervise.call_args.args[0], (
            "docker", "create", "--pull=never", "image@sha256:" + "a" * 64, "python",
        ))

    @patch("orchestrator.docker_container_lifecycle.supervise_process")
    def test_create_preserves_rm_argument_after_image(self, supervise):
        image = "image@sha256:" + "a" * 64
        invocation = DockerSandboxInvocation(
            argv=("docker", "run", "--rm", "--pull=never", image, "python", "--rm", "script.py"),
            image=image, workspace_mount="ro", writable_mounts=(),
            workspace_root="/srv/work", cpu_count=1, pids_limit=64,
        )
        supervise.return_value = ProcessResult(0, b"a" * 64, b"", 64, False, False, False)
        self.assertEqual(self.backend.create(invocation, 5), "a" * 64)
        self.assertEqual(
            supervise.call_args.args[0],
            ("docker", "create", "--pull=never", image, "python", "--rm", "script.py"),
        )

    @patch("orchestrator.docker_container_lifecycle.supervise_process")
    def test_explicit_executable_and_unix_socket_are_pinned_on_every_cli_call(self, supervise):
        supervise.return_value = ProcessResult(0, b"", b"", 0, False, False, False)
        backend = DockerCliBackend(
            lambda argv: None,
            docker_executable="/usr/bin/docker",
            docker_host="unix:///run/user/1000/docker.sock",
        )
        backend.start("a" * 64, 5)
        self.assertEqual(
            supervise.call_args.args[0],
            ("/usr/bin/docker", "--host", "unix:///run/user/1000/docker.sock",
             "start", "a" * 64),
        )

    def test_posix_launcher_requires_explicit_pinned_local_socket(self):
        with tempfile.TemporaryDirectory() as directory:
            launcher = PosixSubprocessLauncher(
                allowed_executables=("/usr/bin/docker",), cwd=directory,
            )
            with self.assertRaisesRegex(ValueError, "pinned local Docker Unix socket"):
                DockerCliBackend(launcher)

            pinned = PosixSubprocessLauncher(
                allowed_executables=("/usr/bin/docker",), cwd=directory,
                environment={"DOCKER_HOST": "unix:///run/user/1000/docker.sock"},
            )
            backend = DockerCliBackend(pinned)
            self.assertEqual(backend.docker_executable, "/usr/bin/docker")
            self.assertEqual(backend.docker_host, "unix:///run/user/1000/docker.sock")

    def test_posix_launcher_rejects_remote_or_ambiguous_docker_socket(self):
        with tempfile.TemporaryDirectory() as directory:
            launcher = PosixSubprocessLauncher(
                allowed_executables=("/usr/bin/docker",), cwd=directory,
            )
            for endpoint in (
                "tcp://127.0.0.1:2375",
                "unix:///tmp/../docker.sock",
                "unix:///tmp/docker.sock,other",
            ):
                with self.subTest(endpoint=endpoint):
                    with self.assertRaises(ValueError):
                        DockerCliBackend(
                            launcher, docker_host=endpoint,
                        )

    @patch("orchestrator.docker_container_lifecycle.supervise_process")
    def test_logs_preserves_bounded_partial_output_after_output_limit(self, supervise):
        expected = ProcessResult(-15, b"partial", b"", 7, False, True, True)
        supervise.return_value = expected
        self.assertEqual(self.backend.logs("a" * 64, 5, 7), expected)

    @patch("orchestrator.docker_container_lifecycle.supervise_process")
    def test_logs_rejects_nonzero_exit_without_output_limit(self, supervise):
        supervise.return_value = ProcessResult(1, b"", b"", 0, False, False, False)
        with self.assertRaises(DockerLifecycleError):
            self.backend.logs("a" * 64, 5, 7)


class DockerContainerLifecycleTests(unittest.TestCase):
    def setUp(self):
        image = "registry.example/sandbox@sha256:" + "a" * 64
        self.invocation = DockerSandboxInvocation(
            argv=("docker", "run", "--rm", "--pull=never", image, "python", "-m", "unittest"),
            image=image, workspace_mount="readonly", writable_mounts=(),
            workspace_root="/srv/work", cpu_count=1, pids_limit=64,
        )
        self.backend = FakeBackend()

    def run_lifecycle(self):
        return execute_docker_container(
            self.invocation, self.backend,
            timeout_seconds=30, output_limit_bytes=1024,
        )

    def test_successful_lifecycle_removes_container(self):
        report = self.run_lifecycle()
        self.assertEqual(report.container_id, "a" * 64)
        self.assertEqual(report.exit_code, 0)
        self.assertEqual(report.stdout, b"stdout")
        self.assertTrue(report.removed)
        self.assertEqual([x[0] for x in self.backend.calls],
                         ["create", "start", "wait", "logs", "remove"])

    def test_nonzero_container_exit_is_reported_and_removed(self):
        self.backend.exit_code = 7
        report = self.run_lifecycle()
        self.assertEqual(report.exit_code, 7)
        self.assertEqual(self.backend.calls[-1][0], "remove")

    def test_timeout_stops_then_removes_container(self):
        self.backend.wait_timeout = True
        with self.assertRaises(DockerContainerTimeout):
            self.run_lifecycle()
        self.assertEqual([x[0] for x in self.backend.calls],
                         ["create", "start", "wait", "stop", "remove"])

    def test_start_failure_still_removes_created_container(self):
        self.backend.fail = "start"
        with self.assertRaises(DockerLifecycleError):
            self.run_lifecycle()
        self.assertEqual([x[0] for x in self.backend.calls], ["create", "start", "stop", "remove"])

    def test_wait_failure_still_stops_and_removes(self):
        self.backend.fail = "wait"
        with self.assertRaises(DockerLifecycleError):
            self.run_lifecycle()
        self.assertEqual([x[0] for x in self.backend.calls],
                         ["create", "start", "wait", "stop", "remove"])

    def test_stop_failure_is_a_hard_cleanup_error_and_remove_is_still_attempted(self):
        self.backend.wait_timeout = True
        self.backend.fail = "stop"
        with self.assertRaises(DockerCleanupError):
            self.run_lifecycle()
        self.assertEqual(self.backend.calls[-1][0], "remove")

    def test_remove_failure_is_a_hard_cleanup_error(self):
        self.backend.fail = "remove"
        with self.assertRaises(DockerCleanupError):
            self.run_lifecycle()

    def test_invalid_container_id_fails_closed(self):
        self.backend.create = lambda invocation, timeout: "not-an-id"
        with self.assertRaises(DockerLifecycleError):
            self.run_lifecycle()
        self.assertEqual(len(self.backend.calls), 1)

    def test_invalid_backend_result_is_rejected(self):
        self.backend.exit_code = True
        with self.assertRaises(DockerLifecycleError):
            self.run_lifecycle()
        self.assertEqual(self.backend.calls[-1][0], "remove")

    def test_rejects_bad_limits_before_backend_calls(self):
        with self.assertRaises(ValueError):
            execute_docker_container(
                self.invocation, self.backend,
                timeout_seconds=0, output_limit_bytes=1024,
            )
        self.assertEqual(self.backend.calls, [])


if __name__ == "__main__":
    unittest.main()
