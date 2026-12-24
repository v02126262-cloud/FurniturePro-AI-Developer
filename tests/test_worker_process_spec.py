import json
import tempfile
import unittest
from pathlib import Path

from orchestrator.worker_process_spec import (
    WorkerProcessSpec, WorkerProcessSpecError,
)


class WorkerProcessSpecTests(unittest.TestCase):
    def sqlite_spec(self, **overrides):
        values = {
            "worker_id": "worker-a",
            "backend": "sqlite",
            "sqlite_database_path": str(Path(tempfile.gettempdir()) / "worker.sqlite3"),
            "provider_id": "openrouter",
            "model_id": "openai/gpt-oss-120b",
            "api_key_env": "OPENROUTER_API_KEY",
        }
        values.update(overrides)
        return WorkerProcessSpec(**values)

    def test_round_trip_is_canonical_and_contains_only_secret_references(self):
        spec = self.sqlite_spec()
        encoded = spec.to_json()
        self.assertEqual(WorkerProcessSpec.from_json(encoded), spec)
        self.assertEqual(json.dumps(json.loads(encoded), sort_keys=True, separators=(",", ":")), encoded)
        self.assertIn("OPENROUTER_API_KEY", encoded)
        self.assertNotIn("secret-value", encoded)

    def test_allows_only_the_free_model_suffix(self):
        accepted = self.sqlite_spec(model_id="openai/gpt-oss-120b:free")
        self.assertTrue(accepted.model_id.endswith(":free"))
        for model_id in (
            "openai/gpt-oss-120b:paid",
            "openai/gpt-oss-120b:free:other",
            "openai/gpt-oss-120b:",
        ):
            with self.subTest(model_id=model_id), self.assertRaises(WorkerProcessSpecError):
                self.sqlite_spec(model_id=model_id)

    def test_postgresql_spec_references_dsn_environment_name_only(self):
        spec = WorkerProcessSpec(
            worker_id="pg-worker",
            backend="postgresql",
            database_url_env="WORKER_DATABASE_URL",
            provider_id="openrouter",
            model_id="model-x",
            api_key_env="OPENROUTER_API_KEY",
        )
        restored = WorkerProcessSpec.from_json(spec.to_json())
        self.assertEqual(restored, spec)
        self.assertNotIn("postgresql://", spec.to_json())

    def test_rejects_sqlite_uri_and_relative_path(self):
        for path in ("relative/db.sqlite", "file:/tmp/db.sqlite?mode=ro"):
            with self.subTest(path=path), self.assertRaises(WorkerProcessSpecError):
                self.sqlite_spec(sqlite_database_path=path)

    def test_backend_fields_must_not_be_mixed(self):
        with self.assertRaises(WorkerProcessSpecError):
            self.sqlite_spec(database_url_env="DATABASE_URL")
        with self.assertRaises(WorkerProcessSpecError):
            WorkerProcessSpec(
                worker_id="pg-worker", backend="postgresql",
                sqlite_database_path="/tmp/db.sqlite",
                provider_id="provider", model_id="model",
                api_key_env="API_KEY", database_url_env="DATABASE_URL",
            )

    def test_rejects_secret_values_instead_of_environment_variable_names(self):
        with self.assertRaises(WorkerProcessSpecError):
            self.sqlite_spec(api_key_env="actual-secret-value")
        with self.assertRaises(WorkerProcessSpecError):
            WorkerProcessSpec(
                worker_id="pg-worker", backend="postgresql",
                provider_id="provider", model_id="model",
                api_key_env="API_KEY", database_url_env="postgresql://user:pass@host/db",
            )

    def test_rejects_unknown_fields_and_unsupported_version(self):
        data = json.loads(self.sqlite_spec().to_json())
        data["shell_command"] = "unsafe"
        with self.assertRaises(WorkerProcessSpecError):
            WorkerProcessSpec.from_json(json.dumps(data))
        data.pop("shell_command")
        data["version"] = 999
        with self.assertRaises(WorkerProcessSpecError):
            WorkerProcessSpec.from_json(json.dumps(data))
        data["version"] = 1.0
        with self.assertRaises(WorkerProcessSpecError):
            WorkerProcessSpec.from_json(json.dumps(data))

    def test_rejects_duplicate_json_keys(self):
        with self.assertRaises(WorkerProcessSpecError):
            WorkerProcessSpec.from_json(
                '{"version":1,"version":1,"worker_id":"w","backend":"sqlite",'
                '"sqlite_database_path":"/tmp/db","provider_id":"p",'
                '"model_id":"m","api_key_env":"API_KEY"}'
            )

    def test_rejects_boolean_and_out_of_range_limits(self):
        for kwargs in (
            {"max_iterations": True},
            {"max_iterations": 100001},
            {"lease_seconds": 29},
            {"execution_timeout_seconds": 86401},
            {"output_limit_bytes": 0},
        ):
            with self.subTest(kwargs=kwargs), self.assertRaises(WorkerProcessSpecError):
                self.sqlite_spec(**kwargs)

    def test_rejects_oversized_or_non_utf8_payload(self):
        with self.assertRaises(WorkerProcessSpecError):
            WorkerProcessSpec.from_json(" " * 16_385)
        with self.assertRaises(WorkerProcessSpecError):
            WorkerProcessSpec.from_json(b"\xff")
        with self.assertRaises(WorkerProcessSpecError):
            WorkerProcessSpec.from_json("\ud800")


if __name__ == "__main__":
    unittest.main()
