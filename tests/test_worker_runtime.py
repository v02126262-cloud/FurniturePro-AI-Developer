import sqlite3
import tempfile
import unittest
from types import SimpleNamespace
from unittest.mock import patch
from pathlib import Path

from orchestrator.provider_execution import ProviderExecutionContext
from orchestrator.worker_process_spec import WorkerProcessSpec
from orchestrator.worker_runtime import run_trusted_sqlite_worker_runtime, run_trusted_postgresql_worker_runtime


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

    def test_trusted_postgresql_runtime_wires_all_adapters_to_one_factory(self):
        spec = WorkerProcessSpec(
            worker_id="trusted-pg-child",
            backend="postgresql",
            provider_id="openrouter",
            model_id="openai/gpt-oss-120b:free",
            api_key_env="OPENROUTER_API_KEY",
            database_url_env="WORKER_DATABASE_URL",
            max_iterations=2,
            execution_timeout_seconds=10,
            output_limit_bytes=4096,
        )
        def factory():
            raise AssertionError("The mocked loop must not open a real connection.")
        factory.close = lambda: None
        context = ProviderExecutionContext.start(10)
        report = SimpleNamespace(
            worker_id="trusted-pg-child",
            iterations=2,
            executed=0,
            idle=2,
            blocked=0,
            retry_scheduled=0,
            stop_reason="iteration_limit",
        )
        with patch("orchestrator.worker_runtime.run_postgresql_worker_loop", return_value=report) as loop:
            result = run_trusted_postgresql_worker_runtime(
                spec, factory, "test-secret", context
            )
        self.assertEqual(result["worker_id"], "trusted-pg-child")
        self.assertEqual(result["iterations"], 2)
        kwargs = loop.call_args.kwargs
        self.assertIs(kwargs["connection_factory"], factory)
        self.assertEqual(kwargs["max_iterations"], 2)
        gateway = loop.call_args.args[1]
        self.assertEqual(gateway.config.provider_id, "openrouter")
        self.assertTrue(gateway.config.require_verified_free_tier)
        self.assertEqual(gateway.config.max_requests_per_day, 40)

    def test_trusted_postgresql_runtime_rejects_noncanonical_secret_names(self):
        spec = WorkerProcessSpec(
            worker_id="trusted-pg-child",
            backend="postgresql",
            provider_id="openrouter",
            model_id="openai/gpt-oss-120b:free",
            api_key_env="OTHER_API_KEY",
            database_url_env="WORKER_DATABASE_URL",
        )
        factory = lambda: None
        factory.close = lambda: None
        with self.assertRaisesRegex(ValueError, "trusted profile"):
            run_trusted_postgresql_worker_runtime(
                spec, factory, "test-secret", ProviderExecutionContext.start(10)
            )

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
