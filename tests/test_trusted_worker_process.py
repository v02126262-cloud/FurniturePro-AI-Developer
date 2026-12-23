import os
import tempfile
import unittest
from pathlib import Path

from orchestrator.process_supervisor import ProcessCancelled
from orchestrator.worker_child import WorkerChildError
from orchestrator.worker_process_client import (
    run_trusted_sqlite_openrouter_child,
)
from orchestrator.worker_process_spec import WorkerProcessSpec


@unittest.skipUnless(os.name == "posix", "trusted child launcher is POSIX-only")
class TrustedWorkerProcessIntegrationTests(unittest.TestCase):
    def test_parent_launcher_child_entrypoint_runtime_and_response_roundtrip(self):
        with tempfile.TemporaryDirectory() as directory:
            spec = WorkerProcessSpec(
                worker_id="supervised-runtime",
                backend="sqlite",
                sqlite_database_path=str(Path(directory) / "worker.sqlite3"),
                provider_id="openrouter",
                model_id="openai/gpt-oss-120b:free",
                api_key_env="OPENROUTER_API_KEY",
                max_iterations=1,
                execution_timeout_seconds=15,
                output_limit_bytes=4096,
            )
            result = run_trusted_sqlite_openrouter_child(
                spec,
                "integration-test-secret",
                cwd=str(Path(__file__).resolve().parents[1]),
            )
            self.assertEqual(result.response.status, "ok")
            self.assertEqual(result.response.worker_id, "supervised-runtime")
            self.assertEqual(result.response.result["iterations"], 1)
            self.assertEqual(result.response.result["idle"], 1)
            self.assertEqual(result.process.exit_code, 0)
            self.assertFalse(result.process.timed_out)
            self.assertFalse(result.process.output_limited)

    def test_parent_cancellation_stops_trusted_child_process_group(self):
        with tempfile.TemporaryDirectory() as directory:
            spec = WorkerProcessSpec(
                worker_id="cancelled-supervised-runtime",
                backend="sqlite",
                sqlite_database_path=str(Path(directory) / "worker.sqlite3"),
                provider_id="openrouter",
                model_id="openai/gpt-oss-120b:free",
                api_key_env="OPENROUTER_API_KEY",
                max_iterations=10,
                execution_timeout_seconds=15,
                output_limit_bytes=4096,
            )
            with self.assertRaises(ProcessCancelled):
                run_trusted_sqlite_openrouter_child(
                    spec,
                    "integration-test-secret",
                    cwd=str(Path(__file__).resolve().parents[1]),
                    cancel_check=lambda: True,
                    termination_grace_seconds=0.2,
                    poll_interval_seconds=0.01,
                )

    def test_rejects_non_free_or_non_openrouter_spec_before_launch(self):
        with tempfile.TemporaryDirectory() as directory:
            spec = WorkerProcessSpec(
                worker_id="invalid-profile",
                backend="sqlite",
                sqlite_database_path=str(Path(directory) / "worker.sqlite3"),
                provider_id="openrouter",
                model_id="openai/gpt-oss-120b",
                api_key_env="OPENROUTER_API_KEY",
                output_limit_bytes=4096,
            )
            with self.assertRaises(WorkerChildError):
                run_trusted_sqlite_openrouter_child(
                    spec,
                    "test-secret",
                    cwd=str(Path(__file__).resolve().parents[1]),
                )


if __name__ == "__main__":
    unittest.main()
