import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier
from dataclasses import replace
from pathlib import Path
from unittest.mock import patch

from orchestrator.docker_container_lifecycle import (
    DockerCleanupError,
    DockerCliBackend,
    DockerContainerTimeout,
    DockerCreateRecoveryRequired,
    DockerLifecycleError,
    execute_docker_container,
)
from orchestrator.docker_sandbox import (
    DockerSandboxInvocation, DockerExecutionIdentity, docker_invocation_fingerprint,
)
from orchestrator.docker_create_attempt_journal import (
    DockerCreateIntent, SQLiteDockerCreateAttemptJournal,
)
from orchestrator.process_supervisor import ProcessResult
from orchestrator.docker_endpoint import DockerDaemonEndpoint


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
        class FakePinnedLauncher:
            docker_endpoint = DockerDaemonEndpoint("/tmp/furniturepro-test-docker.sock")
            def __call__(self, argv):
                raise AssertionError("CLI launcher must remain mocked in these tests")
        class FakeReadOnlyProbe:
            endpoint = FakePinnedLauncher.docker_endpoint
        self.launcher = FakePinnedLauncher()
        self.probe = FakeReadOnlyProbe()
        self.backend = DockerCliBackend(self.launcher, read_only_probe=self.probe)


    def test_cli_backend_rejects_launcher_without_pinned_endpoint(self):
        with self.assertRaises(TypeError):
            DockerCliBackend(lambda argv: None, read_only_probe=object())


    def test_cli_backend_rejects_mismatched_probe_endpoint(self):
        class OtherProbe:
            endpoint = DockerDaemonEndpoint("/tmp/other-docker.sock")
        with self.assertRaises(TypeError):
            DockerCliBackend(self.launcher, read_only_probe=OtherProbe())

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


class DockerCreateAttemptLifecycleIntegrationTests(unittest.TestCase):
    def setUp(self):
        image = "registry.example/sandbox@sha256:" + "a" * 64
        self.invocation = DockerSandboxInvocation(
            argv=("docker", "run", "--rm", "--pull=never", image, "python"),
            image=image, workspace_mount="readonly", writable_mounts=(),
            workspace_root="/srv/work", cpu_count=1, pids_limit=64,
            execution_identity=DockerExecutionIdentity("task-1", "worker-a", 2, 4),
            create_attempt_id="d" * 32,
        )
        self.intent = DockerCreateIntent(
            attempt_id="d" * 32, daemon_id="pinned-daemon",
            execution_id="task-1", task_id="task-1", worker_id="worker-a",
            lease_generation=2, worker_registration_generation=4,
            invocation_fingerprint=docker_invocation_fingerprint(self.invocation), created_at=100,
        )

    def test_intent_is_committed_before_backend_create(self):
        with tempfile.TemporaryDirectory() as temp:
            with SQLiteDockerCreateAttemptJournal(Path(temp) / "attempt.sqlite") as journal:
                class InspectingBackend(FakeBackend):
                    def create(inner_self, invocation, timeout_seconds):
                        row = journal._db.execute(
                            "SELECT attempt_id FROM docker_create_attempts"
                        ).fetchone()
                        if row is None:
                            raise AssertionError("Docker create ran before durable intent commit")
                        return super(InspectingBackend, inner_self).create(invocation, timeout_seconds)

                backend = InspectingBackend()
                report = execute_docker_container(
                    self.invocation, backend, timeout_seconds=30,
                    output_limit_bytes=1024, create_attempt_journal=journal,
                    create_attempt_intent=self.intent,
                )
                self.assertEqual(report.container_id, "a" * 64)
                self.assertEqual(
                    journal._db.execute("SELECT COUNT(*) FROM docker_create_attempts").fetchone()[0],
                    1,
                )

    def test_create_timeout_invokes_read_only_recovery_and_never_mutates_container(self):
        from datetime import datetime, timezone
        from orchestrator.docker_create_attempt_recovery import (
            ATTEMPT_LABEL, LEASE_GENERATION_LABEL, TASK_LABEL,
            WORKER_GENERATION_LABEL, WORKER_LABEL,
        )

        container_id = "a" * 64
        created = 110
        labels = {
            "com.furniturepro.ai-developer.managed": "true",
            "com.furniturepro.ai-developer.namespace": "worker-sandbox-v1",
            "com.furniturepro.ai-developer.execution-id": "task-1",
            ATTEMPT_LABEL: self.intent.attempt_id,
            TASK_LABEL: self.intent.task_id,
            WORKER_LABEL: self.intent.worker_id,
            LEASE_GENERATION_LABEL: str(self.intent.lease_generation),
            WORKER_GENERATION_LABEL: str(self.intent.worker_registration_generation),
        }
        created_iso = datetime.fromtimestamp(created, tz=timezone.utc).isoformat().replace("+00:00", "Z")

        class ReadOnlyProbe:
            def daemon_info(self):
                return {"ID": self_outer.intent.daemon_id}
            def list_containers(self, *, all_containers=True, limit=100):
                return ({
                    "Id": container_id, "State": "created", "Created": created,
                    "Labels": labels,
                },)
            def inspect_container(self, exact_id):
                if exact_id != container_id:
                    raise AssertionError("recovery must inspect the exact full ID")
                return {
                    "Id": container_id, "Created": created_iso,
                    "State": {"Status": "created"}, "Config": {"Labels": labels},
                }

        self_outer = self
        class TimeoutBackend(FakeBackend):
            def create(inner_self, invocation, timeout_seconds):
                inner_self._call("create", timeout_seconds)
                raise DockerContainerTimeout("CLI lost the created container ID")

        with tempfile.TemporaryDirectory() as temp:
            with SQLiteDockerCreateAttemptJournal(Path(temp) / "attempt.sqlite") as journal:
                backend = TimeoutBackend()
                with self.assertRaises(DockerContainerTimeout):
                    execute_docker_container(
                        self.invocation, backend, timeout_seconds=30,
                        output_limit_bytes=1024, create_attempt_journal=journal,
                        create_attempt_intent=self.intent,
                    )

                # A later invocation must reconcile the durable attempt without
                # calling backend.create a second time.
                with self.assertRaises(DockerCreateRecoveryRequired) as raised:
                    execute_docker_container(
                        self.invocation, backend, timeout_seconds=30,
                        output_limit_bytes=1024, create_attempt_journal=journal,
                        create_attempt_intent=self.intent,
                        create_attempt_recovery_probe=ReadOnlyProbe(),
                        create_attempt_recovery_now_epoch=200,
                    )
                self.assertEqual(raised.exception.resolution.status, "matched")
                self.assertEqual(raised.exception.resolution.container_id, container_id)

                # Repeated reconciliation reuses the immutable resolution and
                # still never reaches the Docker backend.
                with self.assertRaises(DockerCreateRecoveryRequired) as repeated:
                    execute_docker_container(
                        self.invocation, backend, timeout_seconds=30,
                        output_limit_bytes=1024, create_attempt_journal=journal,
                        create_attempt_intent=self.intent,
                        create_attempt_recovery_probe=ReadOnlyProbe(),
                        create_attempt_recovery_now_epoch=201,
                    )
                self.assertEqual(repeated.exception.resolution, raised.exception.resolution)
                self.assertEqual([call[0] for call in backend.calls], ["create"])
                self.assertEqual(journal.get_resolution(self.intent.attempt_id).status, "matched")

    def test_create_timeout_leaves_durable_intent_and_never_guesses_cleanup_id(self):
        with tempfile.TemporaryDirectory() as temp:
            with SQLiteDockerCreateAttemptJournal(Path(temp) / "attempt.sqlite") as journal:
                class TimeoutBackend(FakeBackend):
                    def create(inner_self, invocation, timeout_seconds):
                        inner_self._call("create", timeout_seconds)
                        raise DockerContainerTimeout("create timed out before returning ID")

                backend = TimeoutBackend()
                with self.assertRaises(DockerContainerTimeout):
                    execute_docker_container(
                        self.invocation, backend, timeout_seconds=30,
                        output_limit_bytes=1024, create_attempt_journal=journal,
                        create_attempt_intent=self.intent,
                    )
                self.assertEqual([call[0] for call in backend.calls], ["create"])
                row = journal._db.execute(
                    "SELECT attempt_id,daemon_id,lease_generation "
                    "FROM docker_create_attempts WHERE attempt_id=?",
                    (self.intent.attempt_id,),
                ).fetchone()
                self.assertEqual(tuple(row), (self.intent.attempt_id, "pinned-daemon", 2))

    def test_existing_create_attempt_blocks_duplicate_backend_create(self):
        with tempfile.TemporaryDirectory() as temp:
            with SQLiteDockerCreateAttemptJournal(Path(temp) / "attempt.sqlite") as journal:
                class TimeoutBackend(FakeBackend):
                    def create(inner_self, invocation, timeout_seconds):
                        inner_self._call("create", timeout_seconds)
                        raise DockerContainerTimeout("create timed out before returning ID")

                backend = TimeoutBackend()
                with self.assertRaises(DockerContainerTimeout):
                    execute_docker_container(
                        self.invocation, backend, timeout_seconds=30,
                        output_limit_bytes=1024, create_attempt_journal=journal,
                        create_attempt_intent=self.intent,
                    )

                with self.assertRaisesRegex(
                    DockerLifecycleError, "duplicate Docker create is blocked"
                ):
                    execute_docker_container(
                        self.invocation, backend, timeout_seconds=30,
                        output_limit_bytes=1024, create_attempt_journal=journal,
                        create_attempt_intent=self.intent,
                    )

                self.assertEqual([call[0] for call in backend.calls], ["create"])
                self.assertIsNone(journal.get_resolution(self.intent.attempt_id))

    def test_mismatched_invocation_fingerprint_is_rejected_before_backend_create(self):
        with tempfile.TemporaryDirectory() as temp:
            with SQLiteDockerCreateAttemptJournal(Path(temp) / "attempt.sqlite") as journal:
                backend = FakeBackend()
                changed = replace(self.invocation, argv=self.invocation.argv + ("--different",))
                with self.assertRaises(DockerLifecycleError):
                    execute_docker_container(
                        changed, backend, timeout_seconds=30,
                        output_limit_bytes=1024, create_attempt_journal=journal,
                        create_attempt_intent=self.intent,
                    )
                self.assertEqual(backend.calls, [])
                self.assertEqual(
                    journal._db.execute("SELECT COUNT(*) FROM docker_create_attempts").fetchone()[0],
                    0,
                )

    def test_mismatched_intent_is_rejected_before_backend_create(self):
        with tempfile.TemporaryDirectory() as temp:
            with SQLiteDockerCreateAttemptJournal(Path(temp) / "attempt.sqlite") as journal:
                backend = FakeBackend()
                bad_intent = replace(self.intent, attempt_id="f" * 32)
                with self.assertRaises(DockerLifecycleError):
                    execute_docker_container(
                        self.invocation, backend, timeout_seconds=30,
                        output_limit_bytes=1024, create_attempt_journal=journal,
                        create_attempt_intent=bad_intent,
                    )
                self.assertEqual(backend.calls, [])
                self.assertEqual(
                    journal._db.execute("SELECT COUNT(*) FROM docker_create_attempts").fetchone()[0],
                    0,
                )


    def test_create_recovery_survives_journal_close_and_reopen(self):
        from datetime import datetime, timezone
        from orchestrator.docker_create_attempt_recovery import (
            ATTEMPT_LABEL, LEASE_GENERATION_LABEL, TASK_LABEL,
            WORKER_GENERATION_LABEL, WORKER_LABEL,
        )

        container_id = "a" * 64
        created = 110
        labels = {
            "com.furniturepro.ai-developer.managed": "true",
            "com.furniturepro.ai-developer.namespace": "worker-sandbox-v1",
            "com.furniturepro.ai-developer.execution-id": "task-1",
            ATTEMPT_LABEL: self.intent.attempt_id,
            TASK_LABEL: self.intent.task_id,
            WORKER_LABEL: self.intent.worker_id,
            LEASE_GENERATION_LABEL: str(self.intent.lease_generation),
            WORKER_GENERATION_LABEL: str(self.intent.worker_registration_generation),
        }
        created_iso = datetime.fromtimestamp(
            created, tz=timezone.utc
        ).isoformat().replace("+00:00", "Z")
        self_outer = self

        class ReadOnlyProbe:
            def daemon_info(inner_self):
                return {"ID": self_outer.intent.daemon_id}

            def list_containers(inner_self, *, all_containers=True, limit=100):
                return ({
                    "Id": container_id, "State": "created", "Created": created,
                    "Labels": labels,
                },)

            def inspect_container(inner_self, exact_id):
                if exact_id != container_id:
                    raise AssertionError("recovery must inspect the exact full ID")
                return {
                    "Id": container_id, "Created": created_iso,
                    "State": {"Status": "created"}, "Config": {"Labels": labels},
                }

        class TimeoutBackend(FakeBackend):
            def create(inner_self, invocation, timeout_seconds):
                inner_self._call("create", timeout_seconds)
                raise DockerContainerTimeout("CLI lost the created container ID")

        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / "attempt.sqlite"
            backend = TimeoutBackend()
            with SQLiteDockerCreateAttemptJournal(path) as journal:
                with self.assertRaises(DockerContainerTimeout):
                    execute_docker_container(
                        self.invocation, backend, timeout_seconds=30,
                        output_limit_bytes=1024, create_attempt_journal=journal,
                        create_attempt_intent=self.intent,
                    )

            # Simulate process restart: discard the connection and reopen the
            # durable journal before attempting read-only reconciliation.
            with SQLiteDockerCreateAttemptJournal(path) as reopened:
                self.assertEqual(reopened.get_intent(self.intent.attempt_id), self.intent)
                with self.assertRaises(DockerCreateRecoveryRequired) as raised:
                    execute_docker_container(
                        self.invocation, backend, timeout_seconds=30,
                        output_limit_bytes=1024, create_attempt_journal=reopened,
                        create_attempt_intent=self.intent,
                        create_attempt_recovery_probe=ReadOnlyProbe(),
                        create_attempt_recovery_now_epoch=200,
                    )
                self.assertEqual(raised.exception.resolution.status, "matched")
                self.assertEqual(raised.exception.resolution.container_id, container_id)
                self.assertEqual([call[0] for call in backend.calls], ["create"])


    def test_recovery_after_crash_between_intent_commit_and_backend_create(self):
        class EmptyReadOnlyProbe:
            def daemon_info(inner_self):
                return {"ID": self.intent.daemon_id}

            def list_containers(inner_self, *, all_containers=True, limit=100):
                return ()

            def inspect_container(inner_self, exact_id):
                raise AssertionError("empty inventory must not inspect a container")

        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / "attempt.sqlite"
            # Simulate the process stopping immediately after durable intent
            # commit and before the first backend.create call.
            with SQLiteDockerCreateAttemptJournal(path) as journal:
                self.assertTrue(journal.record_intent(self.intent))

            backend = FakeBackend()
            with SQLiteDockerCreateAttemptJournal(path) as reopened:
                with self.assertRaises(DockerCreateRecoveryRequired) as raised:
                    execute_docker_container(
                        self.invocation, backend, timeout_seconds=30,
                        output_limit_bytes=1024, create_attempt_journal=reopened,
                        create_attempt_intent=self.intent,
                        create_attempt_recovery_probe=EmptyReadOnlyProbe(),
                        create_attempt_recovery_now_epoch=200,
                    )
                self.assertEqual(raised.exception.resolution.status, "not_found")
                self.assertEqual(backend.calls, [])
                self.assertEqual(reopened.get_intent(self.intent.attempt_id), self.intent)


    def test_two_process_recovery_probes_reconcile_same_attempt_without_create(self):
        class ConcurrentEmptyProbe:
            def daemon_info(inner_self):
                return {"ID": self.intent.daemon_id}

            def list_containers(inner_self, *, all_containers=True, limit=100):
                # Hold both lifecycle calls until each has observed no persisted
                # resolution, exercising the concurrent first-writer path.
                rendezvous.wait(timeout=10)
                return ()

            def inspect_container(inner_self, exact_id):
                raise AssertionError("empty inventory must not inspect a container")

        def reconcile(journal_path):
            with SQLiteDockerCreateAttemptJournal(journal_path) as journal:
                backend = FakeBackend()
                try:
                    execute_docker_container(
                        self.invocation, backend, timeout_seconds=30,
                        output_limit_bytes=1024, create_attempt_journal=journal,
                        create_attempt_intent=self.intent,
                        create_attempt_recovery_probe=ConcurrentEmptyProbe(),
                        create_attempt_recovery_now_epoch=200,
                    )
                except DockerCreateRecoveryRequired as exc:
                    return exc.resolution, backend.calls
                self.fail("recovery must stop before any lifecycle operation")

        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / "attempt.sqlite"
            with SQLiteDockerCreateAttemptJournal(path) as journal:
                self.assertTrue(journal.record_intent(self.intent))

            rendezvous = Barrier(2)
            with ThreadPoolExecutor(max_workers=2) as pool:
                outcomes = list(pool.map(reconcile, (path, path)))

            first, second = outcomes
            self.assertEqual(first[0].status, "not_found")
            self.assertEqual(second[0].status, "not_found")
            self.assertEqual(first[0], second[0])
            self.assertEqual(first[1], [])
            self.assertEqual(second[1], [])
            with SQLiteDockerCreateAttemptJournal(path) as reopened:
                self.assertEqual(reopened.get_resolution(self.intent.attempt_id), first[0])


if __name__ == "__main__":
    unittest.main()
