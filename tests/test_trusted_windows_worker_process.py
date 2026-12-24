"""Real Windows child-process integration for the trusted SQLite worker runtime."""
import os
import tempfile
import unittest
from pathlib import Path

from orchestrator.windows_worker_process_client import (
    run_trusted_sqlite_openrouter_windows_child,
)
from orchestrator.worker_process_spec import WorkerProcessSpec


@unittest.skipUnless(os.name == "nt", "requires the native Windows Job Object backend")
class TrustedWindowsWorkerProcessIntegrationTests(unittest.TestCase):
    def test_windows_job_object_child_runs_bootstrap_and_one_idle_sqlite_iteration(self):
        with tempfile.TemporaryDirectory() as directory:
            database_path = str(Path(directory) / "worker.sqlite3")
            spec = WorkerProcessSpec(
                worker_id="windows-runtime-smoke",
                backend="sqlite",
                sqlite_database_path=database_path,
                provider_id="openrouter",
                model_id="openai/gpt-oss-120b:free",
                api_key_env="OPENROUTER_API_KEY",
                max_iterations=1,
                lease_seconds=900,
                execution_timeout_seconds=45,
                output_limit_bytes=8192,
            )

            result = run_trusted_sqlite_openrouter_windows_child(
                spec,
                "offline-integration-placeholder-key",
                cwd=str(Path(__file__).resolve().parents[1]),
                termination_grace_seconds=1.0,
                poll_interval_seconds=0.05,
            )

            self.assertEqual(result.response.status, "ok")
            self.assertEqual(result.response.worker_id, spec.worker_id)
            self.assertEqual(result.response.result["iterations"], 1)
            self.assertEqual(result.response.result["executed"], 0)
            self.assertEqual(result.response.result["idle"], 1)
            self.assertEqual(result.process.exit_code, 0)
            self.assertFalse(result.process.timed_out)
            self.assertFalse(result.process.output_limited)
            self.assertTrue(Path(database_path).is_file())


if __name__ == "__main__":
    unittest.main()
