import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from orchestrator.docker_container_lifecycle import (
    DockerCleanupError,
    DockerCliBackend,
    DockerContainerTimeout,
    DockerLifecycleError,
    execute_docker_container,
)
from orchestrator.docker_sandbox import DockerSandboxInvocation, build_docker_invocation
from orchestrator.docker_create_intent_journal import SQLiteDockerCreateIntentJournal
from orchestrator.sandbox import build_sandbox_plan
from orchestrator.task_contract import TaskSpec
from orchestrator.process_supervisor import ProcessCancelled, ProcessResult


def make_invocation(command=("python", "-m", "unittest")):
    image = "registry.example/sandbox@sha256:" + "a" * 64
    spec = TaskSpec("Run isolated tests", "AI Developer", ("tests/test_app.py",))
    plan = build_sandbox_plan(
        spec, "docker-test", command, (), timeout_seconds=30, memory_mb=128,
    )
    return build_docker_invocation(spec, plan, "/srv/work", image)


class FakeDockerCliLauncher:
    allowed_executables = ("/usr/bin/docker",)
    docker_endpoint = "unix:///run/user/1000/docker.sock"

    def __call__(self, argv):
        return None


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
        self.invocation = make_invocation()
        self.backend = DockerCliBackend(FakeDockerCliLauncher())

    def test_cli_backend_requires_allowlisted_executable(self):
        with self.assertRaises(TypeError):
            DockerCliBackend(lambda argv: None)

    def test_cli_backend_rejects_boolean_cleanup_timeout(self):
        with self.assertRaises(ValueError):
            DockerCliBackend(
                FakeDockerCliLauncher(), cleanup_timeout_seconds=True,
            )

    def test_cli_backend_rejects_non_finite_cleanup_timeout(self):
        for value in (float("nan"), float("inf"), float("-inf"), 10 ** 1000):
            with self.subTest(value=value), self.assertRaises(ValueError):
                DockerCliBackend(
                    FakeDockerCliLauncher(), cleanup_timeout_seconds=value,
                )

    def test_cli_backend_requires_integer_output_limit(self):
        for value in (True, 1.5, "1024"):
            with self.subTest(value=value), self.assertRaises(ValueError):
                DockerCliBackend(
                    FakeDockerCliLauncher(), cleanup_output_limit_bytes=value,
                )

    @patch("orchestrator.docker_container_lifecycle.supervise_process")
    def test_backend_lifecycle_methods_reject_option_like_container_ids(self, supervise):
        calls = (
            lambda: self.backend.start("--force", 5),
            lambda: self.backend.wait("--force", 5),
            lambda: self.backend.logs("--force", 5, 1024),
            lambda: self.backend.stop("--force", 5),
            lambda: self.backend.remove("--force", 5),
        )
        for call in calls:
            with self.subTest(call=call), self.assertRaises(DockerLifecycleError):
                call()
        supervise.assert_not_called()

    @patch("orchestrator.docker_container_lifecycle.supervise_process")
    def test_create_rejects_hand_constructed_invocation_before_subprocess(self, supervise):
        forged = DockerSandboxInvocation(
            argv=("docker", "run", "--privileged", "image", "sh"),
            image="image", execution_id="forged-test", workspace_mount="rw", writable_mounts=(),
            workspace_root="/srv/work", cpu_count=1, pids_limit=64,
        )
        with self.assertRaises(ValueError):
            self.backend.create(forged, 5)
        supervise.assert_not_called()

    @patch("orchestrator.docker_container_lifecycle.supervise_process")
    def test_create_converts_run_to_create_and_removes_auto_remove(self, supervise):
        supervise.return_value = ProcessResult(0, b"a" * 64, b"", 64, False, False, False)
        self.assertEqual(self.backend.create(self.invocation, 5), "a" * 64)
        self.assertEqual(
            supervise.call_args.args[0],
            ("/usr/bin/docker", "create", *self.invocation.argv[3:]),
        )

    @patch("orchestrator.docker_container_lifecycle.supervise_process")
    def test_create_preserves_rm_argument_after_image(self, supervise):
        invocation = make_invocation(("python", "-m", "unittest", "--rm", "script.py"))
        supervise.return_value = ProcessResult(0, b"a" * 64, b"", 64, False, False, False)
        self.assertEqual(self.backend.create(invocation, 5), "a" * 64)
        self.assertEqual(
            supervise.call_args.args[0],
            ("/usr/bin/docker", "create", *invocation.argv[3:]),
        )

    @patch("orchestrator.docker_container_lifecycle.supervise_process")
    def test_remove_uses_non_force_exact_container_id(self, supervise):
        supervise.return_value = ProcessResult(0, b"", b"", 0, False, False, False)
        self.backend.remove("a" * 64, 5)
        self.assertEqual(
            supervise.call_args.args[0],
            ("/usr/bin/docker", "rm", "a" * 64),
        )
        self.assertNotIn("--force", supervise.call_args.args[0])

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
        self.invocation = make_invocation()
        self.backend = FakeBackend()

    def run_lifecycle(self):
        return execute_docker_container(
            self.invocation, self.backend,
            timeout_seconds=30, output_limit_bytes=1_000_000,
        )

    def test_lifecycle_rejects_hand_constructed_invocation_before_backend(self):
        forged = DockerSandboxInvocation(
            argv=("docker", "run", "--privileged", "image", "sh"),
            image="image", execution_id="forged-test", workspace_mount="rw", writable_mounts=(),
            workspace_root="/srv/work", cpu_count=1, pids_limit=64,
        )
        with self.assertRaises(ValueError):
            execute_docker_container(
                forged, self.backend, timeout_seconds=30, output_limit_bytes=1_000_000,
            )
        self.assertEqual(self.backend.calls, [])

    def test_rejects_increased_timeout_before_backend(self):
        with self.assertRaises(ValueError):
            execute_docker_container(
                self.invocation, self.backend,
                timeout_seconds=600, output_limit_bytes=1_000_000,
            )
        self.assertEqual(self.backend.calls, [])

    def test_rejects_increased_output_limit_before_backend(self):
        with self.assertRaises(ValueError):
            execute_docker_container(
                self.invocation, self.backend,
                timeout_seconds=30, output_limit_bytes=10_000_000,
            )
        self.assertEqual(self.backend.calls, [])

    def test_preexisting_cancellation_prevents_container_creation(self):
        self.backend.cancel_requested = True
        with self.assertRaises(ProcessCancelled):
            self.run_lifecycle()
        self.assertEqual(self.backend.calls, [])


    def test_create_callbacks_bind_container_before_start(self):
        with tempfile.TemporaryDirectory() as directory:
            with SQLiteDockerCreateIntentJournal(Path(directory) / "intent.sqlite") as journal:
                callbacks = {
                    "before": lambda: journal.begin_create(
                        self.invocation.execution_id, "daemon-A", 1, now_epoch=100,
                    ),
                    "after": lambda container_id: journal.bind_container(
                        self.invocation.execution_id, "daemon-A", 1, container_id,
                        now_epoch=101, evidence="create_response",
                    ),
                }
                report = execute_docker_container(
                    self.invocation, self.backend, timeout_seconds=30,
                    output_limit_bytes=1_000_000,
                    before_create=callbacks["before"], after_create=callbacks["after"],
                )
                self.assertEqual(report.container_id, "a" * 64)
                self.assertEqual(journal.get(self.invocation.execution_id).state, "bound")
                self.assertEqual(
                    [event.event_type for event in journal.events(self.invocation.execution_id)],
                    ["create_intent", "container_bound"],
                )
                self.assertEqual(
                    [call[0] for call in self.backend.calls],
                    ["create", "start", "wait", "logs", "remove"],
                )

    def test_create_response_lost_marks_intent_ambiguous_and_does_not_retry_or_cleanup(self):
        with tempfile.TemporaryDirectory() as directory:
            with SQLiteDockerCreateIntentJournal(Path(directory) / "intent.sqlite") as journal:
                def create_then_lose_response(invocation, timeout):
                    self.backend.calls.append(("create", timeout))
                    raise TimeoutError("response lost after daemon mutation")

                self.backend.create = create_then_lose_response
                with self.assertRaises(DockerLifecycleError):
                    execute_docker_container(
                        self.invocation, self.backend, timeout_seconds=30,
                        output_limit_bytes=1_000_000,
                        before_create=lambda: journal.begin_create(
                            self.invocation.execution_id, "daemon-A", 1, now_epoch=100,
                        ),
                        on_create_uncertain=lambda reason: journal.mark_ambiguous(
                            self.invocation.execution_id, "daemon-A", 1,
                            now_epoch=101, reason=reason,
                        ),
                    )
                self.assertEqual(journal.get(self.invocation.execution_id).state, "ambiguous")
                self.assertEqual(
                    [event.event_type for event in journal.events(self.invocation.execution_id)],
                    ["create_intent", "create_ambiguous"],
                )
                self.assertEqual([call[0] for call in self.backend.calls], ["create"])

    def test_failed_durable_binding_leaves_created_container_untouched(self):
        def fail_binding(container_id):
            raise RuntimeError("journal unavailable")

        with self.assertRaises(DockerLifecycleError):
            execute_docker_container(
                self.invocation, self.backend, timeout_seconds=30,
                output_limit_bytes=1_000_000, after_create=fail_binding,
            )
        self.assertEqual([call[0] for call in self.backend.calls], ["create"])

    def test_intent_callback_failure_prevents_docker_mutation(self):
        def fail_intent():
            raise RuntimeError("journal unavailable")

        with self.assertRaises(DockerLifecycleError):
            execute_docker_container(
                self.invocation, self.backend, timeout_seconds=30,
                output_limit_bytes=1_000_000, before_create=fail_intent,
            )
        self.assertEqual(self.backend.calls, [])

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

    def test_cancellation_after_create_prevents_start_and_cleans_container(self):
        original_create = self.backend.create
        def create_then_cancel(invocation, timeout):
            container_id = original_create(invocation, timeout)
            self.backend.cancel_requested = True
            return container_id
        self.backend.create = create_then_cancel
        with self.assertRaises(ProcessCancelled):
            self.run_lifecycle()
        self.assertEqual([x[0] for x in self.backend.calls],
                         ["create", "stop", "remove"])

    def test_supervisor_cancellation_stops_then_removes_container(self):
        self.backend.wait = lambda container_id, timeout: (_ for _ in ()).throw(
            ProcessCancelled("cancelled")
        )
        with self.assertRaises(ProcessCancelled):
            self.run_lifecycle()
        self.assertEqual([x[0] for x in self.backend.calls],
                         ["create", "start", "stop", "remove"])

    def test_wait_failure_still_stops_and_removes(self):
        self.backend.fail = "wait"
        with self.assertRaises(DockerLifecycleError):
            self.run_lifecycle()
        self.assertEqual([x[0] for x in self.backend.calls],
                         ["create", "start", "wait", "stop", "remove"])

    def test_stop_failure_is_a_hard_cleanup_error_and_container_is_left_for_reconciliation(self):
        self.backend.wait_timeout = True
        self.backend.fail = "stop"
        with self.assertRaises(DockerCleanupError):
            self.run_lifecycle()
        self.assertEqual([x[0] for x in self.backend.calls],
                         ["create", "start", "wait", "stop"])

    def test_remove_failure_is_a_hard_cleanup_error(self):
        self.backend.fail = "remove"
        with self.assertRaises(DockerCleanupError):
            self.run_lifecycle()

    def test_invalid_container_id_fails_closed_without_cleanup_of_untrusted_id(self):
        self.backend.create = lambda invocation, timeout: "not-an-id"
        with self.assertRaises(DockerLifecycleError):
            self.run_lifecycle()
        # The returned ID is untrusted, so no stop/remove command may use it.
        self.assertEqual(self.backend.calls, [])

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
