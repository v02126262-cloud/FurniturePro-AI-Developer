import io
import json
import struct
import sqlite3
import tempfile
import unittest
from unittest.mock import patch
from pathlib import Path

from orchestrator.worker_child import (
    WorkerChildError, decode_worker_child_frame, read_ipc_frame, run_worker_child,
    serve_worker_child, write_ipc_frame,
)
from orchestrator.worker_process_spec import WorkerProcessSpec


class FakeConnection:
    def __init__(self):
        self.closed = False
        self.statements = []

    def execute(self, sql):
        self.statements.append(sql)

    def cursor(self):
        return object()

    def close(self):
        self.closed = True


class WorkerChildBootstrapTests(unittest.TestCase):
    def sqlite_spec(self, **overrides):
        values = {
            "worker_id": "worker-child-a",
            "backend": "sqlite",
            "sqlite_database_path": str(Path(tempfile.gettempdir()) / "worker-child.sqlite3"),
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
                "WORKER_DATABASE_URL": "postgresql://worker:pass@db.example/app?sslmode=verify-full",
            },
            allowed_environment_names=("OPENROUTER_API_KEY", "WORKER_DATABASE_URL"),
            runtime_factory=lambda spec, db, key, context: {"ok": key == "key-secret", "dsn": "postgresql://worker:pass@db.example/app?sslmode=verify-full", "credential": "pass"},
            postgresql_connect=lambda dsn: (received.append(dsn) or connection),
        )
        self.assertEqual(outcome.status, "ok")
        self.assertEqual(received, ["postgresql://worker:pass@db.example/app?sslmode=verify-full"])
        self.assertTrue(connection.closed)
        self.assertNotIn(b"pass@", outcome.payload)
        self.assertNotIn(b"key-secret", outcome.payload)
        returned = json.loads(outcome.payload)["result"]
        self.assertEqual(returned["credential"], "[REDACTED]")
        self.assertEqual(returned["dsn"], "[REDACTED]")

    def test_postgresql_runtime_receives_factory_not_dsn_and_can_reconnect(self):
        spec = WorkerProcessSpec(
            worker_id="pg-factory-child",
            backend="postgresql",
            provider_id="openrouter",
            model_id="openai/gpt-oss-120b:free",
            api_key_env="OPENROUTER_API_KEY",
            database_url_env="WORKER_DATABASE_URL",
            output_limit_bytes=1024,
        )
        created = []
        dsn = "postgresql://worker:secret@db.example/app?sslmode=verify-full"

        def connect(value):
            self.assertEqual(value, dsn)
            connection = FakeConnection()
            created.append(connection)
            return connection

        def runtime(received_spec, factory, api_key, context):
            self.assertEqual(received_spec, spec)
            self.assertTrue(callable(factory))
            self.assertFalse(isinstance(factory, str))
            first = factory()
            second = factory()
            first.close()
            second.close()
            return {"reconnected": True}

        outcome = run_worker_child(
            spec.to_json(),
            environment={"OPENROUTER_API_KEY": "api-secret", "WORKER_DATABASE_URL": dsn},
            allowed_environment_names=("OPENROUTER_API_KEY", "WORKER_DATABASE_URL"),
            runtime_factory=runtime,
            postgresql_connect=connect,
        )
        self.assertEqual(outcome.status, "ok")
        self.assertEqual(len(created), 3)  # startup probe plus two independent sessions
        self.assertTrue(all(connection.closed for connection in created))
        self.assertNotIn(dsn.encode(), outcome.payload)
        self.assertNotIn(b"secret", outcome.payload)

    def test_postgresql_factory_rejects_autocommit_on_reconnect_and_closes_session(self):
        spec = WorkerProcessSpec(
            worker_id="pg-autocommit-reconnect-child",
            backend="postgresql",
            provider_id="openrouter",
            model_id="model-x",
            api_key_env="OPENROUTER_API_KEY",
            database_url_env="WORKER_DATABASE_URL",
        )
        probe = FakeConnection()
        invalid_session = FakeConnection()
        invalid_session.autocommit = True
        created = []

        def connect(_dsn):
            connection = probe if not created else invalid_session
            created.append(connection)
            return connection

        runtime_called = []

        def runtime(_spec, factory, _api_key, _context):
            runtime_called.append(True)
            factory()

        outcome = run_worker_child(
            spec.to_json(),
            environment={
                "OPENROUTER_API_KEY": "key",
                "WORKER_DATABASE_URL": "postgresql://worker@db.example/app?sslmode=verify-full",
            },
            allowed_environment_names=("OPENROUTER_API_KEY", "WORKER_DATABASE_URL"),
            runtime_factory=runtime,
            postgresql_connect=connect,
        )
        self.assertEqual(outcome.status, "error")
        self.assertEqual(json.loads(outcome.payload)["error_code"], "worker_failed")
        self.assertEqual(len(created), 2)
        self.assertTrue(probe.closed)
        self.assertTrue(invalid_session.closed)
        self.assertEqual(runtime_called, [True])

    def test_postgresql_factory_closes_session_when_connection_property_raises(self):
        spec = WorkerProcessSpec(
            worker_id="pg-property-failure-child",
            backend="postgresql",
            provider_id="openrouter",
            model_id="model-x",
            api_key_env="OPENROUTER_API_KEY",
            database_url_env="WORKER_DATABASE_URL",
        )
        probe = FakeConnection()

        class BrokenConnection(FakeConnection):
            @property
            def autocommit(self):
                raise RuntimeError("connection state unavailable")

        broken = BrokenConnection()
        created = []

        def connect(_dsn):
            connection = probe if not created else broken
            created.append(connection)
            return connection

        def runtime(_spec, factory, _api_key, _context):
            factory()

        outcome = run_worker_child(
            spec.to_json(),
            environment={
                "OPENROUTER_API_KEY": "key",
                "WORKER_DATABASE_URL": "postgresql://worker@db.example/app?sslmode=verify-full",
            },
            allowed_environment_names=("OPENROUTER_API_KEY", "WORKER_DATABASE_URL"),
            runtime_factory=runtime,
            postgresql_connect=connect,
        )
        self.assertEqual(outcome.status, "error")
        self.assertEqual(json.loads(outcome.payload)["error_code"], "worker_failed")
        self.assertTrue(probe.closed)
        self.assertTrue(broken.closed)

    def test_postgresql_factory_is_closed_after_runtime_failure(self):
        spec = WorkerProcessSpec(
            worker_id="pg-factory-close-child",
            backend="postgresql",
            provider_id="openrouter",
            model_id="model-x",
            api_key_env="OPENROUTER_API_KEY",
            database_url_env="WORKER_DATABASE_URL",
        )
        created = []
        retained = []

        def connect(_dsn):
            connection = FakeConnection()
            created.append(connection)
            return connection

        def runtime(_spec, factory, _api_key, _context):
            retained.append(factory)
            session = factory()
            session.close()
            raise RuntimeError("intentional runtime failure")

        outcome = run_worker_child(
            spec.to_json(),
            environment={
                "OPENROUTER_API_KEY": "key",
                "WORKER_DATABASE_URL": "postgresql://worker@db.example/app?sslmode=verify-full",
            },
            allowed_environment_names=("OPENROUTER_API_KEY", "WORKER_DATABASE_URL"),
            runtime_factory=runtime,
            postgresql_connect=connect,
        )
        self.assertEqual(outcome.status, "error")
        self.assertEqual(json.loads(outcome.payload)["error_code"], "worker_failed")
        self.assertEqual(len(created), 2)  # probe plus one runtime session
        self.assertTrue(all(connection.closed for connection in created))
        with self.assertRaises(WorkerChildError):
            retained[0]()
        self.assertEqual(len(created), 2)

    def test_postgresql_factory_rejects_autocommit_and_closes_probe(self):
        spec = WorkerProcessSpec(
            worker_id="pg-autocommit-child",
            backend="postgresql",
            provider_id="openrouter",
            model_id="model-x",
            api_key_env="OPENROUTER_API_KEY",
            database_url_env="WORKER_DATABASE_URL",
        )
        connection = FakeConnection()
        connection.autocommit = True
        runtime_called = []
        with self.assertRaises(WorkerChildError):
            run_worker_child(
                spec.to_json(),
                environment={"OPENROUTER_API_KEY": "key", "WORKER_DATABASE_URL": "postgresql://worker@db.example/app?sslmode=verify-full"},
                allowed_environment_names=("OPENROUTER_API_KEY", "WORKER_DATABASE_URL"),
                runtime_factory=lambda *args: runtime_called.append(True),
                postgresql_connect=lambda dsn: connection,
            )
        self.assertTrue(connection.closed)
        self.assertEqual(runtime_called, [])

    def test_postgresql_query_credentials_are_redacted_in_raw_and_decoded_forms(self):
        spec = WorkerProcessSpec(
            worker_id="pg-query-secret",
            backend="postgresql",
            provider_id="openrouter",
            model_id="model-x",
            api_key_env="OPENROUTER_API_KEY",
            database_url_env="WORKER_DATABASE_URL",
            output_limit_bytes=2048,
        )
        dsn = "postgresql://worker@db.example/app?sslmode=verify-full?password=p%40ssword&sslpassword=ssl%2Bsecret"
        connection = FakeConnection()
        outcome = run_worker_child(
            spec.to_json(),
            environment={
                "OPENROUTER_API_KEY": "api-secret",
                "WORKER_DATABASE_URL": dsn,
            },
            allowed_environment_names=("OPENROUTER_API_KEY", "WORKER_DATABASE_URL"),
            runtime_factory=lambda *args: {
                "raw_password": "p%40ssword",
                "decoded_password": "p@ssword",
                "ssl_password": "ssl+secret",
            },
            postgresql_connect=lambda value: connection,
        )
        self.assertEqual(outcome.status, "ok")
        result = json.loads(outcome.payload)["result"]
        self.assertEqual(result["raw_password"], "[REDACTED]")
        self.assertEqual(result["decoded_password"], "[REDACTED]")
        self.assertEqual(result["ssl_password"], "[REDACTED]")
        self.assertTrue(connection.closed)

    def test_postgresql_probe_connection_failure_fails_before_runtime(self):
        spec = WorkerProcessSpec(
            worker_id="pg-probe-connect-failure-child",
            backend="postgresql",
            provider_id="openrouter",
            model_id="model-x",
            api_key_env="OPENROUTER_API_KEY",
            database_url_env="WORKER_DATABASE_URL",
        )
        runtime_called = []

        def connect(_dsn):
            raise RuntimeError("database temporarily unavailable")

        with self.assertRaisesRegex(RuntimeError, "database temporarily unavailable"):
            run_worker_child(
                spec.to_json(),
                environment={
                    "OPENROUTER_API_KEY": "key",
                    "WORKER_DATABASE_URL": "postgresql://worker@db.example/app?sslmode=verify-full",
                },
                allowed_environment_names=("OPENROUTER_API_KEY", "WORKER_DATABASE_URL"),
                runtime_factory=lambda *args: runtime_called.append(True),
                postgresql_connect=connect,
            )
        self.assertEqual(runtime_called, [])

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
                environment={"API_KEY": "key", "DATABASE_URL": "postgresql://u:p@h/db?sslmode=verify-full"},
                allowed_environment_names=("API_KEY", "DATABASE_URL"),
                runtime_factory=lambda *args: {},
            )

    def test_postgresql_rejects_missing_weak_and_ambiguous_tls_modes_before_connect(self):
        spec = WorkerProcessSpec(
            worker_id="pg-tls-rejection",
            backend="postgresql",
            provider_id="openrouter",
            model_id="model-x",
            api_key_env="OPENROUTER_API_KEY",
            database_url_env="WORKER_DATABASE_URL",
        )
        invalid_dsns = (
            "postgresql://worker@db.example/app?sslmode=verify-full",
            "postgresql://worker@db.example/app?sslmode=verify-full?sslmode=disable",
            "postgresql://worker@db.example/app?sslmode=verify-full?sslmode=allow",
            "postgresql://worker@db.example/app?sslmode=verify-full?sslmode=prefer",
            "postgresql://worker@db.example/app?sslmode=verify-full?sslmode=require",
            "postgresql://worker@db.example/app?sslmode=verify-full?sslmode=verify-ca",
            "postgresql://worker@db.example/app?sslmode=verify-full?sslmode=verify-full&sslmode=disable",
            "postgresql://worker@db.example/app?sslmode=verify-full?%73slmode=verify-full&sslmode=verify-full",
        )
        for dsn in invalid_dsns:
            with self.subTest(dsn=dsn):
                connect_calls = []
                with self.assertRaises(WorkerChildError):
                    run_worker_child(
                        spec.to_json(),
                        environment={"OPENROUTER_API_KEY": "key", "WORKER_DATABASE_URL": dsn},
                        allowed_environment_names=("OPENROUTER_API_KEY", "WORKER_DATABASE_URL"),
                        runtime_factory=lambda *args: self.fail("runtime must not start"),
                        postgresql_connect=lambda value: connect_calls.append(value),
                    )
                self.assertEqual(connect_calls, [])

    def test_execution_context_start_failure_still_closes_database_connection(self):
        spec = self.sqlite_spec()
        connection = FakeConnection()
        with patch(
            "orchestrator.worker_child.ProviderExecutionContext.start",
            side_effect=RuntimeError("context startup failed"),
        ):
            outcome = run_worker_child(
                spec.to_json(),
                environment={"OPENROUTER_API_KEY": "test-secret"},
                allowed_environment_names=("OPENROUTER_API_KEY",),
                runtime_factory=lambda *args: {},
                sqlite_connect=lambda *args, **kwargs: connection,
            )
        self.assertEqual(outcome.status, "error")
        self.assertEqual(json.loads(outcome.payload)["error_code"], "worker_failed")
        self.assertTrue(connection.closed)

    def test_sqlite_pragma_failure_closes_connection(self):
        spec = self.sqlite_spec()

        class FailingPragmaConnection(FakeConnection):
            def execute(self, sql):
                self.statements.append(sql)
                if sql == "PRAGMA busy_timeout=5000":
                    raise RuntimeError("busy timeout setup failed")

        connection = FailingPragmaConnection()
        with self.assertRaisesRegex(RuntimeError, "busy timeout setup failed"):
            run_worker_child(
                spec.to_json(),
                environment={"OPENROUTER_API_KEY": "test-secret"},
                allowed_environment_names=("OPENROUTER_API_KEY",),
                runtime_factory=lambda *args: {},
                sqlite_connect=lambda *args, **kwargs: connection,
            )
        self.assertTrue(connection.closed)
        self.assertEqual(
            connection.statements,
            ["PRAGMA foreign_keys=ON", "PRAGMA busy_timeout=5000"],
        )

    def test_sqlite_pragma_failure_is_not_masked_by_close_failure(self):
        spec = self.sqlite_spec()

        class FailingCleanupConnection(FakeConnection):
            def execute(self, sql):
                self.statements.append(sql)
                if sql == "PRAGMA busy_timeout=5000":
                    raise RuntimeError("primary pragma failure")

            def close(self):
                self.closed = True
                raise RuntimeError("secondary close failure")

        connection = FailingCleanupConnection()
        with self.assertRaisesRegex(RuntimeError, "primary pragma failure"):
            run_worker_child(
                spec.to_json(),
                environment={"OPENROUTER_API_KEY": "test-secret"},
                allowed_environment_names=("OPENROUTER_API_KEY",),
                runtime_factory=lambda *args: {},
                sqlite_connect=lambda *args, **kwargs: connection,
            )
        self.assertTrue(connection.closed)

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

    def test_database_close_failure_turns_success_into_error_outcome(self):
        spec = self.sqlite_spec()
        connection = FakeConnection()

        def failing_close():
            connection.closed = True
            raise RuntimeError("database close failed")

        connection.close = failing_close
        outcome = run_worker_child(
            spec.to_json(),
            environment={"OPENROUTER_API_KEY": "test-secret"},
            allowed_environment_names=("OPENROUTER_API_KEY",),
            runtime_factory=lambda *args: {"completed": True},
            sqlite_connect=lambda *args, **kwargs: connection,
        )
        self.assertTrue(connection.closed)
        self.assertEqual(outcome.status, "error")
        self.assertEqual(
            json.loads(outcome.payload)["error_code"], "database_cleanup_failed"
        )

    def test_database_close_failure_does_not_replace_runtime_failure(self):
        spec = self.sqlite_spec()
        connection = FakeConnection()

        def failing_close():
            connection.closed = True
            raise RuntimeError("database close failed")

        connection.close = failing_close
        outcome = run_worker_child(
            spec.to_json(),
            environment={"OPENROUTER_API_KEY": "test-secret"},
            allowed_environment_names=("OPENROUTER_API_KEY",),
            runtime_factory=lambda *args: (_ for _ in ()).throw(
                RuntimeError("primary runtime failure")
            ),
            sqlite_connect=lambda *args, **kwargs: connection,
        )
        self.assertTrue(connection.closed)
        self.assertEqual(outcome.status, "error")
        self.assertEqual(json.loads(outcome.payload)["error_code"], "worker_failed")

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

    def _response_frame(self, envelope_bytes):
        return struct.pack("!I", len(envelope_bytes)) + envelope_bytes

    def test_parent_decoder_accepts_success_and_error_envelopes(self):
        success = self._response_frame(
            b'{"version":1,"worker_id":"worker-child-a","status":"ok","result":{"n":3}}'
        )
        decoded = decode_worker_child_frame(
            success, expected_worker_id="worker-child-a", max_bytes=1024
        )
        self.assertEqual(decoded.status, "ok")
        self.assertEqual(decoded.result, {"n": 3})
        failure = self._response_frame(
            b'{"version":1,"worker_id":"worker-child-a","status":"error","error_code":"worker_failed"}'
        )
        decoded_error = decode_worker_child_frame(
            failure, expected_worker_id="worker-child-a", max_bytes=1024
        )
        self.assertEqual(decoded_error.status, "error")
        self.assertEqual(decoded_error.error_code, "worker_failed")

    def test_parent_decoder_rejects_wrong_identity_version_and_extra_fields(self):
        payloads = (
            b'{"version":1,"worker_id":"other","status":"ok","result":null}',
            b'{"version":true,"worker_id":"worker-child-a","status":"ok","result":null}',
            b'{"version":2,"worker_id":"worker-child-a","status":"ok","result":null}',
            b'{"version":1.0,"worker_id":"worker-child-a","status":"ok","result":null}',
            b'{"version":1,"worker_id":"worker-child-a","status":"ok","result":null,"extra":1}',
        )
        for payload in payloads:
            with self.subTest(payload=payload):
                with self.assertRaises(WorkerChildError):
                    decode_worker_child_frame(
                        self._response_frame(payload),
                        expected_worker_id="worker-child-a", max_bytes=1024,
                    )

    def test_parent_decoder_rejects_duplicate_keys_invalid_json_and_trailing_frame(self):
        duplicate = b'{"version":1,"version":1,"worker_id":"worker-child-a","status":"ok","result":null}'
        invalid = b'{"version":1,"worker_id":"worker-child-a","status":"ok","result":NaN}'
        valid = self._response_frame(
            b'{"version":1,"worker_id":"worker-child-a","status":"ok","result":null}'
        )
        for frame in (
            self._response_frame(duplicate),
            self._response_frame(invalid),
            valid + b"extra",
        ):
            with self.subTest(frame=frame):
                with self.assertRaises(WorkerChildError):
                    decode_worker_child_frame(
                        frame, expected_worker_id="worker-child-a", max_bytes=1024
                    )

    def test_parent_decoder_rejects_invalid_error_code_and_oversized_frame(self):
        invalid_error = self._response_frame(
            b'{"version":1,"worker_id":"worker-child-a","status":"error","error_code":"Bad Code"}'
        )
        with self.assertRaises(WorkerChildError):
            decode_worker_child_frame(
                invalid_error, expected_worker_id="worker-child-a", max_bytes=1024
            )
        oversized = struct.pack("!I", 1025) + b"x" * 1025
        with self.assertRaises(WorkerChildError):
            decode_worker_child_frame(
                oversized, expected_worker_id="worker-child-a", max_bytes=1024
            )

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
