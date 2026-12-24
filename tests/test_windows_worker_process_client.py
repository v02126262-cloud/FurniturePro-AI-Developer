import os
from pathlib import Path
import unittest
from unittest.mock import patch

from orchestrator.worker_process_spec import WorkerProcessSpec
from orchestrator.windows_worker_process_client import (
    run_trusted_postgresql_openrouter_windows_child,
    run_trusted_sqlite_openrouter_windows_child,
)


@unittest.skipUnless(os.name == "nt", "requires the Windows worker launcher")
class TrustedWindowsWorkerClientTests(unittest.TestCase):
    def spec(self, backend):
        values = {
            "worker_id": "worker-win",
            "backend": backend,
            "provider_id": "openrouter",
            "model_id": "openai/gpt-oss-120b:free",
            "api_key_env": "OPENROUTER_API_KEY",
            "execution_timeout_seconds": 30,
            "output_limit_bytes": 4096,
        }
        if backend == "sqlite":
            values["sqlite_database_path"] = str(Path.cwd() / "worker.sqlite")
        else:
            values["database_url_env"] = "WORKER_DATABASE_URL"
        return WorkerProcessSpec(**values)

    @patch("orchestrator.windows_worker_process_client.run_supervised_worker_child")
    @patch("orchestrator.windows_worker_process_client.WindowsSubprocessLauncher")
    def test_sqlite_uses_fixed_entrypoint_and_minimal_job_object_environment(
        self, launcher_factory, run_child
    ):
        expected = object()
        run_child.return_value = expected
        result = run_trusted_sqlite_openrouter_windows_child(
            self.spec("sqlite"), "unit-test-key",
            cwd=str(Path(__file__).resolve().parents[1]),
        )
        self.assertIs(result, expected)
        launcher_factory.assert_called_once()
        kwargs = launcher_factory.call_args.kwargs
        self.assertEqual(kwargs["cwd"], str(Path(__file__).resolve().parents[1]))
        env = kwargs["environment"]
        self.assertEqual(env["OPENROUTER_API_KEY"], "unit-test-key")
        self.assertNotIn("WORKER_DATABASE_URL", env)
        self.assertLessEqual(set(env), {"SYSTEMROOT", "WINDIR", "PATH", "TEMP", "TMP", "OPENROUTER_API_KEY"})
        argv = run_child.call_args.args[1]
        self.assertEqual(argv[1:], ("-m", "orchestrator.worker_child_entry"))
        self.assertNotIn("unit-test-key", argv)

    @patch("orchestrator.windows_worker_process_client.run_supervised_worker_child")
    @patch("orchestrator.windows_worker_process_client.WindowsSubprocessLauncher")
    def test_postgresql_dsn_is_only_in_allowlisted_child_environment(
        self, launcher_factory, run_child
    ):
        dsn = "postgresql://worker:secret@db.example/app"
        run_trusted_postgresql_openrouter_windows_child(
            self.spec("postgresql"), "unit-test-key", dsn,
            cwd=str(Path(__file__).resolve().parents[1]),
        )
        env = launcher_factory.call_args.kwargs["environment"]
        self.assertEqual(env["WORKER_DATABASE_URL"], dsn)
        self.assertEqual(env["OPENROUTER_API_KEY"], "unit-test-key")
        argv = run_child.call_args.args[1]
        self.assertNotIn("secret", repr(argv))
        serialized_spec = run_child.call_args.args[0].to_json()
        self.assertNotIn("secret", serialized_spec)
