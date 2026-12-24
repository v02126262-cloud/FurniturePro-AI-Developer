import io
import os
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from orchestrator.worker_child import WorkerChildError, decode_worker_child_frame, write_ipc_frame
from orchestrator.worker_child_entry import _connect_postgresql
from orchestrator.worker_child_entry import main
from orchestrator.worker_process_spec import WorkerProcessSpec


class WorkerChildEntryTests(unittest.TestCase):
    def test_postgresql_connector_enforces_verify_full_before_connecting(self):
        invalid_dsns = (
            "postgresql://worker@db.example/app",
            "postgresql://worker@db.example/app?sslmode=disable",
            "postgresql://worker@db.example/app?sslmode=require",
            "postgresql://worker@db.example/app?sslmode=verify-ca",
            "postgresql://worker@db.example/app?sslmode=verify-full&sslmode=disable",
            "postgresql://worker@db.example/app?%73slmode=verify-full&sslmode=verify-full",
        )
        calls = []
        fake_driver = SimpleNamespace(
            connect=lambda *args, **kwargs: calls.append((args, kwargs)) or object()
        )
        with patch.dict("sys.modules", {"psycopg": fake_driver}):
            for dsn in invalid_dsns:
                with self.subTest(dsn=dsn):
                    with self.assertRaises(WorkerChildError):
                        _connect_postgresql(dsn)
        # Rejected DSNs must fail before importing/using libpq's connector.
        self.assertEqual(calls, [])

        dsn = "postgresql://worker@db.example/app?sslmode=verify-full"
        with patch.dict("sys.modules", {"psycopg": fake_driver}):
            connection = _connect_postgresql(dsn)
        self.assertIsNotNone(connection)
        self.assertEqual(len(calls), 1)
        self.assertEqual(calls[0][0], (dsn,))
        self.assertEqual(calls[0][1]["connect_timeout"], 10)
        self.assertEqual(calls[0][1]["application_name"], "furniturepro-worker-child")

    def test_fixed_entrypoint_allowlists_postgresql_dsn_for_trusted_runtime_only(self):
        captured = {}
        def fake_serve(input_stream, output_stream, **kwargs):
            captured.update(kwargs)

        with patch("orchestrator.worker_child_entry.install_linux_parent_death_signal"), patch(
            "orchestrator.worker_child.serve_worker_child", side_effect=fake_serve
        ), patch.dict(
            os.environ,
            {
                "OPENROUTER_API_KEY": "provider-secret",
                "WORKER_DATABASE_URL": "postgresql://worker:db-secret@db.example/app?sslmode=verify-full",
                "UNRELATED_SECRET": "must-not-pass",
            },
            clear=True,
        ):
            self.assertEqual(main(), 0)
        self.assertEqual(
            captured["allowed_environment_names"],
            ("OPENROUTER_API_KEY", "WORKER_DATABASE_URL"),
        )
        self.assertEqual(
            set(captured["environment"]),
            {"OPENROUTER_API_KEY", "WORKER_DATABASE_URL"},
        )
        self.assertEqual(
            captured["runtime_factory"].__name__, "run_trusted_worker_runtime"
        )
        self.assertTrue(callable(captured["postgresql_connect"]))
        self.assertNotIn("UNRELATED_SECRET", captured["environment"])

    def test_fixed_entrypoint_runs_one_sqlite_runtime_request_with_minimal_environment(self):
        with tempfile.TemporaryDirectory() as directory:
            spec = WorkerProcessSpec(
                worker_id="entrypoint-worker",
                backend="sqlite",
                sqlite_database_path=str(Path(directory) / "worker.sqlite3"),
                provider_id="openrouter",
                model_id="openai/gpt-oss-120b:free",
                api_key_env="OPENROUTER_API_KEY",
                max_iterations=1,
                execution_timeout_seconds=10,
                output_limit_bytes=4096,
            )
            request = io.BytesIO()
            write_ipc_frame(request, spec.to_json().encode("utf-8"), max_bytes=16_384)
            output = io.BytesIO()
            fake_stdin = SimpleNamespace(buffer=io.BytesIO(request.getvalue()))
            fake_stdout = SimpleNamespace(buffer=output)
            with patch.object(__import__("sys"), "stdin", fake_stdin), patch.object(
                __import__("sys"), "stdout", fake_stdout
            ), patch.dict(
                os.environ,
                {"OPENROUTER_API_KEY": "entrypoint-secret", "UNRELATED_SECRET": "must-not-pass",
                 "_FURNITUREPRO_PARENT_PID": str(os.getpid())},
                clear=True,
            ), patch("orchestrator.worker_child_entry.install_linux_parent_death_signal"):
                self.assertEqual(main(), 0)
            response = decode_worker_child_frame(
                output.getvalue(),
                expected_worker_id="entrypoint-worker",
                max_bytes=4096,
            )
            self.assertEqual(response.status, "ok")
            self.assertEqual(response.result["iterations"], 1)
            self.assertNotIn(b"entrypoint-secret", output.getvalue())
            self.assertNotIn(b"must-not-pass", output.getvalue())


    def test_postgresql_probe_failure_exits_without_leaking_dsn_or_traceback(self):
        dsn = "postgresql://worker:probe-secret@db.example/app?sslmode=verify-full"
        spec = WorkerProcessSpec(
            worker_id="entrypoint-pg-probe-failure",
            backend="postgresql",
            provider_id="openrouter",
            model_id="openai/gpt-oss-120b:free",
            api_key_env="OPENROUTER_API_KEY",
            database_url_env="WORKER_DATABASE_URL",
            output_limit_bytes=4096,
        )
        request = io.BytesIO()
        write_ipc_frame(request, spec.to_json().encode("utf-8"), max_bytes=16_384)
        output = io.BytesIO()
        stderr = io.StringIO()
        fake_stdin = SimpleNamespace(buffer=io.BytesIO(request.getvalue()))
        fake_stdout = SimpleNamespace(buffer=output)

        with patch.object(__import__("sys"), "stdin", fake_stdin), patch.object(
            __import__("sys"), "stdout", fake_stdout
        ), patch.object(__import__("sys"), "stderr", stderr), patch.dict(
            os.environ,
            {
                "OPENROUTER_API_KEY": "provider-secret",
                "WORKER_DATABASE_URL": dsn,
                "_FURNITUREPRO_PARENT_PID": str(os.getpid()),
            },
            clear=True,
        ), patch("orchestrator.worker_child_entry.install_linux_parent_death_signal"), patch(
            "orchestrator.worker_child_entry._connect_postgresql",
            side_effect=RuntimeError(f"connection failed for {dsn}"),
        ):
            self.assertEqual(main(), 2)

        self.assertEqual(output.getvalue(), b"")
        self.assertEqual(stderr.getvalue(), "")
        self.assertNotIn(dsn, stderr.getvalue())
        self.assertNotIn("probe-secret", stderr.getvalue())


    def test_fixed_entrypoint_loads_only_allowlisted_values_from_yandex_lockbox(self):
        captured = {}

        def fake_serve(input_stream, output_stream, **kwargs):
            captured.update(kwargs)

        lockbox_values = {
            "OPENROUTER_API_KEY": "lockbox-provider-secret",
            "WORKER_DATABASE_URL": (
                "postgresql://worker:lockbox-db-secret@db.example/app?sslmode=verify-full"
            ),
        }
        with patch("orchestrator.worker_child_entry.install_linux_parent_death_signal"), patch(
            "orchestrator.worker_child.serve_worker_child", side_effect=fake_serve
        ), patch(
            "orchestrator.yandex_lockbox.load_yandex_lockbox_secrets",
            return_value=lockbox_values,
        ) as load_secrets, patch.dict(
            os.environ,
            {
                "FURNITUREPRO_YANDEX_LOCKBOX_SECRET_ID": "lockbox-secret-123",
                "FURNITUREPRO_YANDEX_LOCKBOX_VERSION_ID": "version-123",
                "UNRELATED_SECRET": "must-not-pass",
            },
            clear=True,
        ):
            self.assertEqual(main(), 0)

        load_secrets.assert_called_once_with(
            "lockbox-secret-123",
            version_id="version-123",
        )
        self.assertEqual(captured["environment"], lockbox_values)
        self.assertEqual(
            captured["allowed_environment_names"],
            ("OPENROUTER_API_KEY", "WORKER_DATABASE_URL"),
        )
        self.assertNotIn(
            "FURNITUREPRO_YANDEX_LOCKBOX_SECRET_ID",
            captured["environment"],
        )
        self.assertNotIn("UNRELATED_SECRET", captured["environment"])

    def test_lockbox_mode_fails_closed_without_falling_back_to_direct_environment_secrets(self):
        serve_calls = []
        with patch("orchestrator.worker_child_entry.install_linux_parent_death_signal"), patch(
            "orchestrator.worker_child.serve_worker_child",
            side_effect=lambda *args, **kwargs: serve_calls.append(True),
        ), patch(
            "orchestrator.yandex_lockbox.load_yandex_lockbox_secrets"
        ) as load_secrets, patch.dict(
            os.environ,
            {
                "FURNITUREPRO_YANDEX_LOCKBOX_SECRET_ID": "lockbox-secret-123",
                "OPENROUTER_API_KEY": "environment-secret-must-not-be-used",
                "WORKER_DATABASE_URL": "postgresql://worker@db.example/app?sslmode=verify-full",
            },
            clear=True,
        ):
            self.assertEqual(main(), 2)

        load_secrets.assert_not_called()
        self.assertEqual(serve_calls, [])

    def test_lockbox_version_reference_requires_a_secret_id(self):
        serve_calls = []
        with patch("orchestrator.worker_child_entry.install_linux_parent_death_signal"), patch(
            "orchestrator.worker_child.serve_worker_child",
            side_effect=lambda *args, **kwargs: serve_calls.append(True),
        ), patch.dict(
            os.environ,
            {"FURNITUREPRO_YANDEX_LOCKBOX_VERSION_ID": "version-123"},
            clear=True,
        ):
            self.assertEqual(main(), 2)
        self.assertEqual(serve_calls, [])


if __name__ == "__main__":
    unittest.main()
