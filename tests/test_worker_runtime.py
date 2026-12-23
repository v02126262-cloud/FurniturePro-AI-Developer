import sqlite3
import tempfile
import unittest
from pathlib import Path

from orchestrator.provider_execution import ProviderExecutionContext
from orchestrator.worker_process_spec import WorkerProcessSpec
from orchestrator.worker_runtime import run_trusted_sqlite_worker_runtime


class TrustedWorkerRuntimeTests(unittest.TestCase):
    def make_spec(self, path, **overrides):
        values = {
            "worker_id": "trusted-child",
            "backend": "sqlite",
            "sqlite_database_path": str(path),
            "provider_id": "openrouter",
            "model_id": "openai/gpt-oss-120b:free",
            "api_key_env": "OPENROUTER_API_KEY",
            "max_iterations": 1,
            "execution_timeout_seconds": 10,
            "output_limit_bytes": 4096,
        }
        values.update(overrides)
        return WorkerProcessSpec(**values)

    def test_runs_existing_worker_loop_with_child_owned_sqlite_database(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "worker.sqlite3"
            anchor = sqlite3.connect(path)
            spec = self.make_spec(path)
            result = run_trusted_sqlite_worker_runtime(
                spec,
                anchor,
                "test-child-secret",
                ProviderExecutionContext.start(10),
            )
            self.assertEqual(result["worker_id"], "trusted-child")
            self.assertEqual(result["iterations"], 1)
            self.assertEqual(result["idle"], 1)
            self.assertEqual(result["executed"], 0)
            self.assertEqual(result["stop_reason"], "iteration_limit")
            anchor.close()

    def test_rejects_child_connection_to_different_database_before_opening_ledgers(self):
        with tempfile.TemporaryDirectory() as directory:
            expected_path = Path(directory) / "expected.sqlite3"
            other_path = Path(directory) / "other.sqlite3"
            anchor = sqlite3.connect(other_path)
            spec = self.make_spec(expected_path)
            with self.assertRaisesRegex(ValueError, "does not match"):
                run_trusted_sqlite_worker_runtime(
                    spec, anchor, "test-secret", ProviderExecutionContext.start(10)
                )
            tables = anchor.execute(
                "SELECT name FROM sqlite_master WHERE type='table'"
            ).fetchall()
            self.assertEqual(tables, [])
            anchor.close()

    def test_rejects_in_memory_child_connection(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "worker.sqlite3"
            anchor = sqlite3.connect(":memory:")
            spec = self.make_spec(path)
            with self.assertRaisesRegex(ValueError, "does not match"):
                run_trusted_sqlite_worker_runtime(
                    spec, anchor, "test-secret", ProviderExecutionContext.start(10)
                )
            tables = anchor.execute(
                "SELECT name FROM sqlite_master WHERE type='table'"
            ).fetchall()
            self.assertEqual(tables, [])
            anchor.close()

    def test_rejects_unregistered_provider_before_opening_ledgers(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "worker.sqlite3"
            anchor = sqlite3.connect(path)
            spec = self.make_spec(path, provider_id="untrusted-provider")
            with self.assertRaises(ValueError):
                run_trusted_sqlite_worker_runtime(
                    spec, anchor, "test-secret", ProviderExecutionContext.start(10)
                )
            tables = anchor.execute(
                "SELECT name FROM sqlite_master WHERE type='table'"
            ).fetchall()
            self.assertEqual(tables, [])
            anchor.close()

    def test_rejects_non_free_model_before_opening_ledgers(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "worker.sqlite3"
            anchor = sqlite3.connect(path)
            spec = self.make_spec(path, model_id="openai/gpt-oss-120b")
            with self.assertRaises(ValueError):
                run_trusted_sqlite_worker_runtime(
                    spec, anchor, "test-secret", ProviderExecutionContext.start(10)
                )
            tables = anchor.execute(
                "SELECT name FROM sqlite_master WHERE type='table'"
            ).fetchall()
            self.assertEqual(tables, [])
            anchor.close()


if __name__ == "__main__":
    unittest.main()
