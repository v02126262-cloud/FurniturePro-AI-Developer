import os
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from orchestrator.worker_child import WorkerChildError
from orchestrator.process_supervisor import ProcessCancelled
from orchestrator.subprocess_launcher import PosixSubprocessLauncher
from orchestrator.worker_process_client import (
    run_supervised_worker_child,
    run_trusted_postgresql_openrouter_child,
    run_trusted_yandex_lockbox_postgresql_openrouter_child,
)
from orchestrator.worker_process_spec import WorkerProcessSpec


@unittest.skipUnless(os.name == "posix", "POSIX process-group adapter only")
class WorkerProcessClientTests(unittest.TestCase):
    def make_spec(self, *, output_limit_bytes=1024):
        return WorkerProcessSpec(
            worker_id="worker-test-1",
            backend="sqlite",
            sqlite_database_path="/tmp/furniture-worker-test.sqlite",
            provider_id="test-provider",
            model_id="test-model",
            api_key_env="WORKER_TEST_API_KEY",
            output_limit_bytes=output_limit_bytes,
        )

    def make_launcher(self, directory):
        return PosixSubprocessLauncher(
            cwd=directory,
            environment={"PATH": "/usr/bin:/bin"},
        )

    def child_code(self, *, worker_id="worker-test-1", status="ok"):
        return (
            "import json,struct,sys; "
            "request=sys.stdin.buffer.read(); "
            "size=struct.unpack('!I',request[:4])[0]; "
            "spec=json.loads(request[4:4+size]); "
            f"response={{'version':1,'worker_id':{worker_id!r},'status':{status!r},"
            "'result':{'accepted':True}} if " + repr(status) + " == 'ok' else "
            f"{{'version':1,'worker_id':{worker_id!r},'status':'error','error_code':'runtime_failed'}}; "
            "payload=json.dumps(response,separators=(',',':')).encode(); "
            "sys.stdout.buffer.write(struct.pack('!I',len(payload))+payload)"
        )

    def test_trusted_postgresql_launcher_keeps_dsn_out_of_spec_and_argv(self):
        spec = WorkerProcessSpec(
            worker_id="pg-worker-test",
            backend="postgresql",
            provider_id="openrouter",
            model_id="openai/gpt-oss-120b:free",
            api_key_env="OPENROUTER_API_KEY",
            database_url_env="WORKER_DATABASE_URL",
            output_limit_bytes=1024,
        )
        dsn = "postgresql://worker:db-secret@db.example/app"
        captured = {}

        class FakeLauncher:
            def __init__(self, *, cwd, environment):
                captured["cwd"] = cwd
                captured["environment"] = environment

        expected = object()
        with patch("orchestrator.worker_process_client.PosixSubprocessLauncher", FakeLauncher), patch(
            "orchestrator.worker_process_client.current_linux_parent_thread_identity",
            return_value=(1234, 5678),
        ), patch(
            "orchestrator.worker_process_client.run_supervised_worker_child",
            return_value=expected,
        ) as run:
            result = run_trusted_postgresql_openrouter_child(
                spec, "api-secret", dsn,
                cwd=str(Path(__file__).resolve().parents[1]),
            )
        self.assertIs(result, expected)
        argv = run.call_args.args[1]
        self.assertNotIn(dsn, argv)
        self.assertNotIn(dsn, spec.to_json())
        self.assertEqual(
            set(captured["environment"]),
            {
                "OPENROUTER_API_KEY", "WORKER_DATABASE_URL",
                "_FURNITUREPRO_PARENT_PID", "_FURNITUREPRO_PARENT_TID",
                "_FURNITUREPRO_PARENT_STARTTIME",
            },
        )
        self.assertEqual(captured["environment"]["WORKER_DATABASE_URL"], dsn)
        self.assertNotIn("UNRELATED_SECRET", captured["environment"])

    def test_yandex_lockbox_launcher_passes_only_non_secret_references(self):
        spec = WorkerProcessSpec(
            worker_id="pg-lockbox-worker-test",
            backend="postgresql",
            provider_id="openrouter",
            model_id="openai/gpt-oss-120b:free",
            api_key_env="OPENROUTER_API_KEY",
            database_url_env="WORKER_DATABASE_URL",
            output_limit_bytes=1024,
        )
        captured = {}

        class FakeLauncher:
            def __init__(self, *, cwd, environment):
                captured["cwd"] = cwd
                captured["environment"] = environment

        expected = object()
        with patch(
            "orchestrator.worker_process_client.PosixSubprocessLauncher",
            FakeLauncher,
        ), patch(
            "orchestrator.worker_process_client.current_linux_parent_thread_identity",
            return_value=(1234, 5678),
        ), patch(
            "orchestrator.worker_process_client.run_supervised_worker_child",
            return_value=expected,
        ) as run:
            result = run_trusted_yandex_lockbox_postgresql_openrouter_child(
                spec,
                "lockbox-secret-123",
                lockbox_version_id="lockbox-version-456",
                cwd=str(Path(__file__).resolve().parents[1]),
            )

        self.assertIs(result, expected)
        environment = captured["environment"]
        self.assertEqual(
            set(environment),
            {
                "FURNITUREPRO_YANDEX_LOCKBOX_SECRET_ID",
                "FURNITUREPRO_YANDEX_LOCKBOX_VERSION_ID",
                "_FURNITUREPRO_PARENT_PID",
                "_FURNITUREPRO_PARENT_TID",
                "_FURNITUREPRO_PARENT_STARTTIME",
            },
        )
        self.assertEqual(
            environment["FURNITUREPRO_YANDEX_LOCKBOX_SECRET_ID"],
            "lockbox-secret-123",
        )
        self.assertEqual(
            environment["FURNITUREPRO_YANDEX_LOCKBOX_VERSION_ID"],
            "lockbox-version-456",
        )
        self.assertNotIn("OPENROUTER_API_KEY", environment)
        self.assertNotIn("WORKER_DATABASE_URL", environment)
        argv = run.call_args.args[1]
        self.assertNotIn("lockbox-secret-123", argv)
        self.assertNotIn("lockbox-version-456", argv)
        self.assertNotIn("lockbox-secret-123", spec.to_json())
        self.assertNotIn("lockbox-version-456", spec.to_json())

    def test_yandex_lockbox_launcher_rejects_invalid_references_before_launch(self):
        spec = WorkerProcessSpec(
            worker_id="pg-lockbox-worker-test",
            backend="postgresql",
            provider_id="openrouter",
            model_id="openai/gpt-oss-120b:free",
            api_key_env="OPENROUTER_API_KEY",
            database_url_env="WORKER_DATABASE_URL",
            output_limit_bytes=1024,
        )
        with patch(
            "orchestrator.worker_process_client.PosixSubprocessLauncher"
        ) as launcher, patch(
            "orchestrator.worker_process_client.run_supervised_worker_child"
        ) as run:
            for secret_id, version_id in (
                ("../another-secret", "version-123"),
                ("secret-123", "../another-version"),
                ("", None),
            ):
                with self.subTest(secret_id=secret_id, version_id=version_id):
                    with self.assertRaises(WorkerChildError):
                        run_trusted_yandex_lockbox_postgresql_openrouter_child(
                            spec,
                            secret_id,
                            lockbox_version_id=version_id,
                            cwd=str(Path(__file__).resolve().parents[1]),
                        )
        launcher.assert_not_called()
        run.assert_not_called()

    def test_yandex_lockbox_launcher_can_follow_current_version_only_when_unpinned(self):
        spec = WorkerProcessSpec(
            worker_id="pg-lockbox-worker-test",
            backend="postgresql",
            provider_id="openrouter",
            model_id="openai/gpt-oss-120b:free",
            api_key_env="OPENROUTER_API_KEY",
            database_url_env="WORKER_DATABASE_URL",
            output_limit_bytes=1024,
        )
        captured = {}

        class FakeLauncher:
            def __init__(self, *, cwd, environment):
                captured["environment"] = environment

        with patch(
            "orchestrator.worker_process_client.PosixSubprocessLauncher",
            FakeLauncher,
        ), patch(
            "orchestrator.worker_process_client.current_linux_parent_thread_identity",
            return_value=(1234, 5678),
        ), patch(
            "orchestrator.worker_process_client.run_supervised_worker_child",
            return_value=object(),
        ):
            run_trusted_yandex_lockbox_postgresql_openrouter_child(
                spec,
                "lockbox-secret-123",
                cwd=str(Path(__file__).resolve().parents[1]),
            )
        self.assertEqual(
            captured["environment"]["FURNITUREPRO_YANDEX_LOCKBOX_SECRET_ID"],
            "lockbox-secret-123",
        )
        self.assertNotIn(
            "FURNITUREPRO_YANDEX_LOCKBOX_VERSION_ID",
            captured["environment"],
        )

    def test_trusted_postgresql_launcher_rejects_bad_dsn_before_launch(self):
        spec = WorkerProcessSpec(
            worker_id="pg-worker-test",
            backend="postgresql",
            provider_id="openrouter",
            model_id="openai/gpt-oss-120b:free",
            api_key_env="OPENROUTER_API_KEY",
            database_url_env="WORKER_DATABASE_URL",
            output_limit_bytes=1024,
        )
        with patch("orchestrator.worker_process_client.run_supervised_worker_child") as run:
            with self.assertRaises(WorkerChildError):
                run_trusted_postgresql_openrouter_child(
                    spec, "api-secret", "https://not-postgres.invalid/db",
                    cwd=str(Path(__file__).resolve().parents[1]),
                )
        run.assert_not_called()

    def test_runs_full_supervised_ipc_roundtrip(self):
        with tempfile.TemporaryDirectory() as directory:
            result = run_supervised_worker_child(
                self.make_spec(),
                (sys.executable, "-c", self.child_code()),
                self.make_launcher(directory),
                output_limit_bytes=2048,
            )
        self.assertEqual(result.response.worker_id, "worker-test-1")
        self.assertEqual(result.response.status, "ok")
        self.assertEqual(result.response.result, {"accepted": True})
        self.assertEqual(result.process.exit_code, 0)
        self.assertFalse(result.process.timed_out)
        self.assertFalse(result.process.output_limited)

    def test_rejects_child_error_envelope_as_failed_execution(self):
        with tempfile.TemporaryDirectory() as directory:
            with self.assertRaisesRegex(WorkerChildError, "execution failure"):
                run_supervised_worker_child(
                    self.make_spec(),
                    (sys.executable, "-c", self.child_code(status="error")),
                    self.make_launcher(directory),
                    output_limit_bytes=2048,
                )

    def test_rejects_response_for_another_worker(self):
        with tempfile.TemporaryDirectory() as directory:
            with self.assertRaises(WorkerChildError):
                run_supervised_worker_child(
                    self.make_spec(),
                    (sys.executable, "-c", self.child_code(worker_id="other-worker")),
                    self.make_launcher(directory),
                    output_limit_bytes=2048,
                )

    def test_rejects_nonzero_child_exit_without_exposing_stderr(self):
        with tempfile.TemporaryDirectory() as directory:
            code = "import sys; sys.stderr.write('private diagnostic'); sys.exit(7)"
            with self.assertRaisesRegex(WorkerChildError, "exited unsuccessfully"):
                run_supervised_worker_child(
                    self.make_spec(),
                    (sys.executable, "-c", code),
                    self.make_launcher(directory),
                    output_limit_bytes=2048,
                )

    def test_timeout_is_enforced_by_parent_supervisor(self):
        with tempfile.TemporaryDirectory() as directory:
            with self.assertRaisesRegex(WorkerChildError, "wall-clock deadline"):
                run_supervised_worker_child(
                    self.make_spec(),
                    (sys.executable, "-c", "import time; time.sleep(10)"),
                    self.make_launcher(directory),
                    output_limit_bytes=2048,
                    timeout_seconds=0.05,
                    termination_grace_seconds=0.1,
                    poll_interval_seconds=0.01,
                )

    def test_rejects_output_cap_smaller_than_declared_response_limit(self):
        with tempfile.TemporaryDirectory() as directory:
            with self.assertRaises(ValueError):
                run_supervised_worker_child(
                    self.make_spec(output_limit_bytes=2048),
                    (sys.executable, "-c", "pass"),
                    self.make_launcher(directory),
                    output_limit_bytes=2048,
                )

    def test_explicit_parent_timeout_cannot_exceed_worker_spec_deadline(self):
        called = []
        spec = self.make_spec()
        spec = WorkerProcessSpec(
            worker_id=spec.worker_id,
            backend=spec.backend,
            sqlite_database_path=spec.sqlite_database_path,
            provider_id=spec.provider_id,
            model_id=spec.model_id,
            api_key_env=spec.api_key_env,
            execution_timeout_seconds=30,
            output_limit_bytes=spec.output_limit_bytes,
        )
        with self.assertRaisesRegex(ValueError, "worker spec deadline"):
            run_supervised_worker_child(
                spec,
                (sys.executable, "-c", "pass"),
                lambda argv: called.append(argv),
                output_limit_bytes=2048,
                timeout_seconds=31,
            )
        self.assertEqual(called, [])

    def test_parent_cancellation_is_propagated_after_process_group_cleanup(self):
        with tempfile.TemporaryDirectory() as directory:
            with self.assertRaises(ProcessCancelled):
                run_supervised_worker_child(
                    self.make_spec(),
                    (sys.executable, "-c", "import time; time.sleep(10)"),
                    self.make_launcher(directory),
                    output_limit_bytes=2048,
                    cancel_check=lambda: True,
                    termination_grace_seconds=0.1,
                    poll_interval_seconds=0.01,
                )

    def test_invalid_configuration_is_rejected_before_launch(self):
        called = []
        with self.assertRaises(ValueError):
            run_supervised_worker_child(
                self.make_spec(),
                (sys.executable, "-c", "pass"),
                lambda argv: called.append(argv),
                output_limit_bytes=2048,
                timeout_seconds=0,
            )
        self.assertEqual(called, [])


if __name__ == "__main__":
    unittest.main()
