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

    def test_constructor_rejects_boolean_cleanup_limits(self):
        for timeout, output_limit in ((True, 4096), (False, 4096), (10, True), (10, False)):
            with self.subTest(timeout=timeout, output_limit=output_limit):
                with self.assertRaises(ValueError):
                    DockerCliBackend(lambda argv: None,
                                     cleanup_timeout_seconds=timeout,
                                     cleanup_output_limit_bytes=output_limit)

    def test_constructor_rejects_fractional_cleanup_output_limit(self):
        with self.assertRaises(ValueError):
            DockerCliBackend(lambda argv: None, cleanup_output_limit_bytes=1.5)

    def test_constructor_accepts_valid_numeric_cleanup_limits(self):
        backend = DockerCliBackend(lambda argv: None,
                                   cleanup_timeout_seconds=0.5,
                                   cleanup_output_limit_bytes=1024)
        self.assertEqual(backend._cleanup_timeout, 0.5)
        self.assertEqual(backend._cleanup_output_limit, 1024)

    @patch("orchestrator.docker_container_lifecycle.supervise_process")
    def test_create_converts_run_to_create_and_removes_auto_remove(self, supervise):
        supervise.return_value = ProcessResult(0, b"a" * 64, b"", 64, False, False, False)
        self.assertEqual(self.backend.create(self.invocation, 5), "a" * 64)
        self.assertEqual(supervise.call_args.args[0], (
            "docker", "create", "--pull=never", "image@sha256:" + "a" * 64, "python",
        ))

    @patch("orchestrator.docker_container_lifecycle.supervise_process")
    def test_every_lifecycle_operation_rejects_noncanonical_ids_before_cli(self, supervise):
        operations = (
            lambda value: self.backend.start(value, 5),
            lambda value: self.backend.wait(value, 5),
            lambda value: self.backend.logs(value, 5, 1024),
            lambda value: self.backend.stop(value, 5),
            lambda value: self.backend.remove(value, 5),
        )
        invalid_ids = ("--help", "container-name", "a" * 63, "A" * 64, None, 7)
        for operation in operations:
            for container_id in invalid_ids:
                with self.subTest(operation=operation, container_id=container_id):
                    with self.assertRaises(DockerLifecycleError):
                        operation(container_id)
        supervise.assert_not_called()

    @patch("orchestrator.docker_container_lifecycle.supervise_process")
    def test_create_preserves_rm_token_in_application_arguments(self, supervise):
        image = "registry.example/sandbox@sha256:" + "a" * 64
        invocation = DockerSandboxInvocation(
            argv=("docker", "run", "--rm", "--pull=never", image, "python", "--rm", "script.py"),
            image=image, workspace_mount="ro", writable_mounts=(),
            workspace_root="/srv/work", cpu_count=1, pids_limit=64,
        )
        supervise.return_value = ProcessResult(0, b"a" * 64, b"", 64, False, False, False)
        self.backend.create(invocation, 5)
        self.assertEqual(
            supervise.call_args.args[0],
            ("docker", "create", "--pull=never", image, "python", "--rm", "script.py"),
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

    def test_invalid_container_id_fails_closed_without_using_it_for_cleanup(self):
        self.backend.create = lambda invocation, timeout: "not-an-id"
        with self.assertRaises(DockerLifecycleError):
            self.run_lifecycle()
        self.assertEqual(self.backend.calls, [])

    def test_non_string_container_id_fails_closed_without_cleanup_attempt(self):
        self.backend.create = lambda invocation, timeout: object()
        with self.assertRaises(DockerLifecycleError):
            self.run_lifecycle()
        self.assertEqual(self.backend.calls, [])

    def test_invalid_backend_result_is_rejected(self):
        self.backend.exit_code = True
        with self.assertRaises(DockerLifecycleError):
            self.run_lifecycle()
        self.assertEqual(self.backend.calls[-1][0], "remove")

    def test_rejects_bad_limits_before_backend_calls(self):
        invalid_limits = (
            {"timeout_seconds": 0, "output_limit_bytes": 1024},
            {"timeout_seconds": 30, "output_limit_bytes": 1.5},
            {"timeout_seconds": 30, "output_limit_bytes": True},
        )
        for limits in invalid_limits:
            with self.subTest(limits=limits), self.assertRaises(ValueError):
                execute_docker_container(
                    self.invocation, self.backend, **limits,
                )
        self.assertEqual(self.backend.calls, [])


if __name__ == "__main__":
    unittest.main()
