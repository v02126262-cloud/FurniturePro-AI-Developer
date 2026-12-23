import io
import json
import struct
import sqlite3
import tempfile
import unittest
from pathlib import Path

from orchestrator.worker_child import (
    WorkerChildError, read_ipc_frame, run_worker_child, serve_worker_child,
    write_ipc_frame,
)
from orchestrator.worker_process_spec import WorkerProcessSpec


class FakeConnection:
    def __init__(self):
        self.closed = False
        self.statements = []

    def execute(self, sql):
        self.statements.append(sql)

    def close(self):
        self.closed = True


class WorkerChildBootstrapTests(unittest.TestCase):
    def sqlite_spec(self, **overrides):
        values = {
            "worker_id": "worker-child-a",
            "backend": "sqlite",
            "sqlite_database_path": "/tmp/worker-child.sqlite3",
            "provider_id": "openrouter",
            "model_id": "openai/gpt-oss-120b",
            "api_key_env": "OPENROUTER_API_KEY",
            "output_limit_bytes": 1024,
        }
        values.update(overrides)
        return WorkerProcessSpec(**values)

    def test_child_opens_fresh_sqlite_connection_and_closes_it(self):
        spec = self.sqlite_spec()
        connection = FakeConnection()
        seen = {}

        def connect(path, **kwargs):
            seen["path"] = path
            seen["kwargs"] = kwargs
            return connection

        def runtime(received_spec, db, api_key, context):
            self.assertEqual(received_spec, spec)
            self.assertIs(db, connection)
            self.assertEqual(api_key, "test-secret")
            context.raise_if_cancelled()
            return {"iterations": 1, "outcome": "idle"}

        outcome = run_worker_child(
            spec.to_json(),
            environment={"OPENROUTER_API_KEY": "test-secret", "UNRELATED": "ignored"},
            allowed_environment_names=("OPENROUTER_API_KEY",),
            runtime_factory=runtime,
            sqlite_connect=connect,
        )
        self.assertEqual(outcome.status, "ok")
        self.assertEqual(seen["path"], spec.sqlite_database_path)
        self.assertEqual(seen["kwargs"]["timeout"], 5.0)
        self.assertTrue(connection.closed)
        self.assertEqual(connection.statements, [
            "PRAGMA foreign_keys=ON", "PRAGMA busy_timeout=5000"
        ])
        envelope = json.loads(outcome.payload)
        self.assertEqual(envelope["result"]["outcome"], "idle")
        self.assertNotIn(b"test-secret", outcome.payload)

    def test_secret_name_must_be_in_explicit_allowlist_before_connection(self):
        spec = self.sqlite_spec()
        opened = []
        with self.assertRaises(WorkerChildError):
            run_worker_child(
                spec.to_json(),
                environment={"OPENROUTER_API_KEY": "secret"},
                allowed_environment_names=(),
                runtime_factory=lambda *args: {},
                sqlite_connect=lambda *args, **kwargs: opened.append(True),
            )
        self.assertEqual(opened, [])

    def test_missing_secret_fails_before_database_connection(self):
        spec = self.sqlite_spec()
        opened = []
        with self.assertRaises(WorkerChildError):
            run_worker_child(
                spec.to_json(),
                environment={},
                allowed_environment_names=("OPENROUTER_API_KEY",),
                runtime_factory=lambda *args: {},
                sqlite_connect=lambda *args, **kwargs: opened.append(True),
            )
        self.assertEqual(opened, [])

    def test_postgresql_dsn_is_resolved_only_by_name_and_connection_is_child_owned(self):
        spec = WorkerProcessSpec(
            worker_id="pg-child",
            backend="postgresql",
            provider_id="openrouter",
            model_id="model-x",
            api_key_env="OPENROUTER_API_KEY",
            database_url_env="WORKER_DATABASE_URL",
            output_limit_bytes=1024,
        )
        connection = FakeConnection()
        received = []
        outcome = run_worker_child(
            spec.to_json(),
            environment={
                "OPENROUTER_API_KEY": "key-secret",
                "WORKER_DATABASE_URL": "postgresql://worker:pass@db.example/app",
            },
            allowed_environment_names=("OPENROUTER_API_KEY", "WORKER_DATABASE_URL"),
            runtime_factory=lambda spec, db, key, context: {"ok": key == "key-secret", "dsn": "postgresql://worker:pass@db.example/app", "credential": "pass"},
            postgresql_connect=lambda dsn: (received.append(dsn) or connection),
        )
        self.assertEqual(outcome.status, "ok")
        self.assertEqual(received, ["postgresql://worker:pass@db.example/app"])
        self.assertTrue(connection.closed)
        self.assertNotIn(b"pass@", outcome.payload)
        self.assertNotIn(b"key-secret", outcome.payload)
        returned = json.loads(outcome.payload)["result"]
        self.assertEqual(returned["credential"], "[REDACTED]")
        self.assertEqual(returned["dsn"], "[REDACTED]")

    def test_postgresql_requires_valid_dsn_and_connector(self):
        spec = WorkerProcessSpec(
            worker_id="pg-child",
            backend="postgresql",
            provider_id="provider",
            model_id="model",
            api_key_env="API_KEY",
            database_url_env="DATABASE_URL",
        )
        with self.assertRaises(WorkerChildError):
            run_worker_child(
                spec.to_json(),
                environment={"API_KEY": "key", "DATABASE_URL": "not-a-url"},
                allowed_environment_names=("API_KEY", "DATABASE_URL"),
                runtime_factory=lambda *args: {},
                postgresql_connect=lambda dsn: FakeConnection(),
            )
        with self.assertRaises(WorkerChildError):
            run_worker_child(
                spec.to_json(),
                environment={"API_KEY": "key", "DATABASE_URL": "postgresql://u:p@h/db"},
                allowed_environment_names=("API_KEY", "DATABASE_URL"),
                runtime_factory=lambda *args: {},
            )

    def test_runtime_exception_does_not_leak_exception_or_secret(self):
        spec = self.sqlite_spec()
        connection = FakeConnection()

        def runtime(*args):
            raise RuntimeError("request failed with token test-secret")

        outcome = run_worker_child(
            spec.to_json(),
            environment={"OPENROUTER_API_KEY": "test-secret"},
            allowed_environment_names=("OPENROUTER_API_KEY",),
            runtime_factory=runtime,
            sqlite_connect=lambda *args, **kwargs: connection,
        )
        self.assertEqual(outcome.status, "error")
        self.assertNotIn(b"test-secret", outcome.payload)
        self.assertNotIn(b"request failed", outcome.payload)
        self.assertEqual(json.loads(outcome.payload)["error_code"], "worker_failed")
        self.assertTrue(connection.closed)

    def test_oversized_result_is_replaced_with_bounded_error_envelope(self):
        spec = self.sqlite_spec(output_limit_bytes=1024)
        connection = FakeConnection()
        outcome = run_worker_child(
            spec.to_json(),
            environment={"OPENROUTER_API_KEY": "secret"},
            allowed_environment_names=("OPENROUTER_API_KEY",),
            runtime_factory=lambda *args: {"payload": "x" * 5000},
            sqlite_connect=lambda *args, **kwargs: connection,
        )
        self.assertEqual(outcome.status, "error")
        self.assertLessEqual(len(outcome.payload), 1024)
        self.assertEqual(json.loads(outcome.payload)["error_code"], "result_rejected")

    def test_redacts_non_ascii_secret_from_nested_result_values_and_keys(self):
        spec = self.sqlite_spec()
        connection = FakeConnection()
        outcome = run_worker_child(
            spec.to_json(),
            environment={"OPENROUTER_API_KEY": "ключ-секрет"},
            allowed_environment_names=("OPENROUTER_API_KEY",),
            runtime_factory=lambda *args: {
                "nested": ["ключ-секрет", {"ключ-секрет": "visible"}]
            },
            sqlite_connect=lambda *args, **kwargs: connection,
        )
        self.assertEqual(outcome.status, "ok")
        self.assertNotIn("ключ-секрет".encode("utf-8"), outcome.payload)
        result = json.loads(outcome.payload)["result"]
        self.assertEqual(result["nested"][0], "[REDACTED]")
        self.assertIn("[REDACTED]", result["nested"][1])

    def test_ipc_frame_round_trip_and_exact_single_message_boundary(self):
        output = io.BytesIO()
        write_ipc_frame(output, b'{"version":1}', max_bytes=1024)
        framed = output.getvalue()
        self.assertEqual(struct.unpack("!I", framed[:4])[0], len(b'{"version":1}'))
        self.assertEqual(read_ipc_frame(io.BytesIO(framed), max_bytes=1024), b'{"version":1}')
        with self.assertRaises(WorkerChildError):
            read_ipc_frame(io.BytesIO(framed + b"extra"), max_bytes=1024)

    def test_ipc_frame_rejects_truncation_and_oversized_lengths(self):
        with self.assertRaises(WorkerChildError):
            read_ipc_frame(io.BytesIO(b"\x00\x00"), max_bytes=1024)
        with self.assertRaises(WorkerChildError):
            read_ipc_frame(io.BytesIO(struct.pack("!I", 5) + b"ab"), max_bytes=1024)
        with self.assertRaises(WorkerChildError):
            read_ipc_frame(io.BytesIO(struct.pack("!I", 2048) + b"x" * 2048), max_bytes=1024)

    def test_serve_worker_child_reads_one_request_and_writes_one_bounded_response(self):
        spec = self.sqlite_spec()
        request = spec.to_json().encode("utf-8")
        incoming = io.BytesIO(struct.pack("!I", len(request)) + request)
        outgoing = io.BytesIO()
        connection = FakeConnection()
        outcome = serve_worker_child(
            incoming,
            outgoing,
            environment={"OPENROUTER_API_KEY": "test-secret"},
            allowed_environment_names=("OPENROUTER_API_KEY",),
            runtime_factory=lambda received, db, key, context: {"worker": received.worker_id},
            sqlite_connect=lambda *args, **kwargs: connection,
        )
        framed = outgoing.getvalue()
        size = struct.unpack("!I", framed[:4])[0]
        self.assertEqual(size, len(framed) - 4)
        self.assertEqual(json.loads(framed[4:])["result"]["worker"], spec.worker_id)
        self.assertEqual(outcome.status, "ok")
        self.assertTrue(connection.closed)

    def test_rejects_non_tuple_allowlist(self):
        spec = self.sqlite_spec()
        with self.assertRaises(WorkerChildError):
            run_worker_child(
                spec.to_json(),
                environment={"OPENROUTER_API_KEY": "secret"},
                allowed_environment_names=["OPENROUTER_API_KEY"],
                runtime_factory=lambda *args: {},
                sqlite_connect=lambda *args, **kwargs: FakeConnection(),
            )


if __name__ == "__main__":
    unittest.main()
