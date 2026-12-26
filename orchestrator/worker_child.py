"""Bounded child bootstrap for a supervised worker process.

The parent sends only a serialized WorkerProcessSpec over IPC. The child
resolves the two explicitly named secrets from an operator-provided allowlist,
opens its own SQLite connection or private PostgreSQL connection factory, and emits one bounded JSON result envelope.
This module does not launch a process or inherit the parent's runtime objects.
"""
from __future__ import annotations

from dataclasses import dataclass
import io
import json
import re
import sqlite3
import struct
from typing import BinaryIO, Callable, Mapping
from urllib.parse import parse_qsl, unquote, urlsplit

from .provider_execution import ProviderExecutionContext
from .worker_process_spec import WorkerProcessSpec, WorkerProcessSpecError

_PROTOCOL_VERSION = 1
_ENV_NAME = re.compile(r"^[A-Z_][A-Z0-9_]{0,127}$")
_MAX_API_KEY_BYTES = 16_384
_MAX_DATABASE_URL_BYTES = 8_192
_MAX_RESULT_FRAME_BYTES = 16_777_216


class WorkerChildError(RuntimeError):
    """Raised when child bootstrap input or its trusted configuration is unsafe."""


@dataclass(frozen=True)
class WorkerChildOutcome:
    """Bounded protocol response; payload is safe to write to the IPC channel."""

    payload: bytes
    status: str
    worker_id: str



@dataclass(frozen=True)
class WorkerChildResponse:
    """Validated parent-side view of one child response envelope."""

    worker_id: str
    status: str
    result: object = None
    error_code: str | None = None


def _unique_json_object(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in result:
            raise WorkerChildError("Worker response contains duplicate JSON keys.")
        result[key] = value
    return result


def _reject_json_constant(value: str) -> object:
    raise WorkerChildError("Worker response contains a non-standard JSON value.")


def decode_worker_child_frame(
    frame: bytes,
    *,
    expected_worker_id: str,
    max_bytes: int,
) -> WorkerChildResponse:
    """Decode and validate exactly one bounded child response frame."""
    if not isinstance(expected_worker_id, str) or not expected_worker_id.strip():
        raise ValueError("expected_worker_id must be non-empty text.")
    if (isinstance(max_bytes, bool) or not isinstance(max_bytes, int)
            or not 1 <= max_bytes <= _MAX_RESULT_FRAME_BYTES):
        raise ValueError("max_bytes is outside the IPC frame limit.")
    if not isinstance(frame, bytes):
        raise WorkerChildError("Worker response frame must be bytes.")
    payload = read_ipc_frame(io.BytesIO(frame), max_bytes=max_bytes)
    try:
        envelope = json.loads(
            payload.decode("utf-8", errors="strict"),
            object_pairs_hook=_unique_json_object,
            parse_constant=_reject_json_constant,
        )
    except WorkerChildError:
        raise
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise WorkerChildError("Worker response is not valid UTF-8 JSON.") from exc
    if not isinstance(envelope, dict):
        raise WorkerChildError("Worker response envelope must be a JSON object.")
    status = envelope.get("status")
    if status == "ok":
        expected_fields = {"version", "worker_id", "status", "result"}
    elif status == "error":
        expected_fields = {"version", "worker_id", "status", "error_code"}
    else:
        raise WorkerChildError("Worker response status is unsupported.")
    if set(envelope) != expected_fields:
        raise WorkerChildError("Worker response envelope fields do not match its status.")
    version = envelope.get("version")
    if type(version) is not int or version != _PROTOCOL_VERSION:
        raise WorkerChildError("Worker response protocol version is unsupported.")
    worker_id = envelope.get("worker_id")
    if worker_id != expected_worker_id:
        raise WorkerChildError("Worker response identity does not match the launched worker.")
    if status == "ok":
        return WorkerChildResponse(worker_id=worker_id, status="ok", result=envelope["result"])
    error_code = envelope.get("error_code")
    if not isinstance(error_code, str) or not re.fullmatch(r"[a-z][a-z0-9_]{0,63}", error_code):
        raise WorkerChildError("Worker response error code is invalid.")
    return WorkerChildResponse(worker_id=worker_id, status="error", error_code=error_code)

def _bounded_secret(environment: Mapping[str, str], name: str, limit: int) -> str:
    value = environment.get(name)
    if not isinstance(value, str) or not value or "\x00" in value:
        raise WorkerChildError("A required child secret is unavailable.")
    try:
        size = len(value.encode("utf-8", errors="strict"))
    except UnicodeEncodeError as exc:
        raise WorkerChildError("A required child secret is malformed.") from exc
    if size > limit:
        raise WorkerChildError("A required child secret exceeds its configured limit.")
    return value


def _validate_database_url(value: str) -> None:
    if len(value.encode("utf-8")) > _MAX_DATABASE_URL_BYTES:
        raise WorkerChildError("Database connection reference exceeds its configured limit.")
    try:
        parsed = urlsplit(value)
        valid = (
            parsed.scheme in {"postgres", "postgresql"}
            and bool(parsed.hostname)
            and parsed.path not in {"", "/"}
            and not parsed.fragment
        )
        # Force parsing of the port here; malformed ports raise ValueError.
        _ = parsed.port
        query_pairs = parse_qsl(parsed.query, keep_blank_values=True)
    except ValueError as exc:
        raise WorkerChildError("Database connection reference is malformed.") from exc
    if not valid:
        raise WorkerChildError("PostgreSQL requires a valid database URL.")
    # Treat case variants and percent-encoded parameter names as sslmode too.
    # This rejects ambiguous libpq connection strings before any socket opens.
    ssl_modes = [value for key, value in query_pairs if key.lower() == "sslmode"]
    if ssl_modes != ["verify-full"]:
        raise WorkerChildError(
            "PostgreSQL worker connections require exactly one sslmode=verify-full parameter."
        )


def _resolve_child_secrets(
    spec: WorkerProcessSpec,
    environment: Mapping[str, str],
    allowed_environment_names: tuple[str, ...],
) -> tuple[str, str | None]:
    if not isinstance(environment, Mapping):
        raise WorkerChildError("Child environment must be a mapping.")
    if not isinstance(allowed_environment_names, tuple):
        raise WorkerChildError("Secret allowlist must be an immutable tuple.")
    allowed: set[str] = set()
    for name in allowed_environment_names:
        if not isinstance(name, str) or not _ENV_NAME.fullmatch(name):
            raise WorkerChildError("Secret allowlist contains an invalid name.")
        if name in allowed:
            raise WorkerChildError("Secret allowlist contains duplicate names.")
        allowed.add(name)
    required = {spec.api_key_env}
    if spec.database_url_env is not None:
        required.add(spec.database_url_env)
    if not required.issubset(allowed):
        raise WorkerChildError("Worker spec requests a secret outside the explicit allowlist.")

    api_key = _bounded_secret(environment, spec.api_key_env, _MAX_API_KEY_BYTES)
    database_url = None
    if spec.database_url_env is not None:
        database_url = _bounded_secret(
            environment, spec.database_url_env, _MAX_DATABASE_URL_BYTES
        )
        _validate_database_url(database_url)
    return api_key, database_url


class _PostgreSQLConnectionFactory:
    """Child-private connection factory; the DSN never crosses the runtime API."""

    __slots__ = ("__connect", "__closed")

    def __init__(self, connector: Callable[[str], object], database_url: str):
        self.__closed = False

        def connect():
            if self.__closed:
                raise WorkerChildError("PostgreSQL connection factory is closed.")
            return connector(database_url)

        self.__connect = connect
        # Fail before runtime construction if the configured database is not
        # reachable or the trusted connector does not return a DB-API connection.
        probe = connect()
        try:
            if (not callable(getattr(probe, "cursor", None))
                    or not callable(getattr(probe, "close", None))):
                raise WorkerChildError("PostgreSQL connector must return a closable DB-API connection.")
            if getattr(probe, "autocommit", False):
                raise WorkerChildError("PostgreSQL connections must have autocommit disabled.")
        except BaseException:
            try:
                probe.close()
            except BaseException:
                pass
            self.__closed = True
            raise
        try:
            probe.close()
        except BaseException:
            self.__closed = True
            raise WorkerChildError("PostgreSQL connection probe cleanup failed.") from None

    def __call__(self):
        connection = self.__connect()
        try:
            if (not callable(getattr(connection, "cursor", None))
                    or not callable(getattr(connection, "close", None))):
                raise WorkerChildError("PostgreSQL connector must return a closable DB-API connection.")
            if getattr(connection, "autocommit", False):
                raise WorkerChildError("PostgreSQL connections must have autocommit disabled.")
        except BaseException:
            try:
                close = getattr(connection, "close", None)
                if callable(close):
                    close()
            except BaseException:
                pass
            raise
        return connection

    def close(self) -> None:
        self.__closed = True


def _open_child_database(
    spec: WorkerProcessSpec,
    database_url: str | None,
    *,
    sqlite_connect: Callable[..., object],
    postgresql_connect: Callable[[str], object] | None,
) -> object:
    if spec.backend == "sqlite":
        # The child creates a new connection; no parent connection crosses IPC.
        connection = sqlite_connect(
            spec.sqlite_database_path, timeout=5.0, check_same_thread=True
        )
        try:
            connection.execute("PRAGMA foreign_keys=ON")
            connection.execute("PRAGMA busy_timeout=5000")
        except BaseException:
            # Preserve the initialization failure even if cleanup itself fails.
            try:
                connection.close()
            except BaseException:
                pass
            raise
        return connection
    if postgresql_connect is None or not callable(postgresql_connect):
        raise WorkerChildError("PostgreSQL child connection support is not configured.")
    if database_url is None:
        raise WorkerChildError("PostgreSQL database reference is unavailable.")
    return _PostgreSQLConnectionFactory(postgresql_connect, database_url)


def _secret_fragments(api_key: str, database_url: str | None) -> tuple[str, ...]:
    fragments = {api_key}
    if database_url:
        fragments.add(database_url)
        parsed = urlsplit(database_url)
        for value in (parsed.username, parsed.password):
            if value:
                fragments.add(value)
                fragments.add(unquote(value))
        # PostgreSQL URI clients also accept credentials in query parameters
        # (for example password=...). Redact both raw and decoded forms so a
        # runtime result cannot echo a credential extracted from the DSN.
        for value in parse_qsl(parsed.query, keep_blank_values=False):
            query_value = value[1]
            if query_value:
                fragments.add(query_value)
        for item in parsed.query.split("&"):
            _, separator, raw_value = item.partition("=")
            if separator and raw_value:
                fragments.add(raw_value)
                fragments.add(unquote(raw_value))
    return tuple(sorted((value for value in fragments if value), key=len, reverse=True))


def _redact_value(value: object, secrets_to_redact: tuple[str, ...]) -> object:
    if isinstance(value, str):
        for secret in secrets_to_redact:
            value = value.replace(secret, "[REDACTED]")
        return value
    if isinstance(value, list):
        return [_redact_value(item, secrets_to_redact) for item in value]
    if isinstance(value, tuple):
        return [_redact_value(item, secrets_to_redact) for item in value]
    if isinstance(value, dict):
        return {
            _redact_value(key, secrets_to_redact): _redact_value(item, secrets_to_redact)
            for key, item in value.items()
        }
    return value


def _encode_envelope(
    *,
    worker_id: str,
    status: str,
    result: object = None,
    error_code: str | None = None,
    secrets_to_redact: tuple[str, ...] = (),
    output_limit_bytes: int,
) -> bytes:
    result = _redact_value(result, secrets_to_redact)
    envelope: dict[str, object] = {
        "version": _PROTOCOL_VERSION,
        "worker_id": worker_id,
        "status": status,
    }
    if status == "ok":
        envelope["result"] = result
    else:
        envelope["error_code"] = error_code or "worker_failed"
    try:
        encoded = json.dumps(
            envelope, ensure_ascii=False, sort_keys=True, separators=(",", ":")
        ).encode("utf-8")
    except (TypeError, ValueError, UnicodeEncodeError):
        raise WorkerChildError("Worker result is not JSON serializable.") from None
    if len(encoded) > output_limit_bytes:
        raise WorkerChildError("Worker result exceeds the configured IPC output limit.")
    return encoded


def _read_exactly(stream: BinaryIO, size: int) -> bytes:
    chunks = bytearray()
    while len(chunks) < size:
        chunk = stream.read(size - len(chunks))
        if not isinstance(chunk, bytes) or not chunk:
            raise WorkerChildError("IPC frame ended before the declared payload was complete.")
        chunks.extend(chunk)
    return bytes(chunks)


def read_ipc_frame(stream: BinaryIO, *, max_bytes: int = 16_384) -> bytes:
    """Read exactly one length-prefixed frame; the sender must close its write end."""
    if isinstance(max_bytes, bool) or not isinstance(max_bytes, int) or not 1 <= max_bytes <= _MAX_RESULT_FRAME_BYTES:
        raise ValueError("max_bytes is outside the IPC frame limit.")
    header = _read_exactly(stream, 4)
    size = struct.unpack("!I", header)[0]
    if not 1 <= size <= max_bytes:
        raise WorkerChildError("IPC frame length is outside the permitted limit.")
    payload = _read_exactly(stream, size)
    if stream.read(1):
        raise WorkerChildError("IPC channel must contain exactly one request frame.")
    return payload


def write_ipc_frame(stream: BinaryIO, payload: bytes, *, max_bytes: int) -> None:
    """Write one bounded length-prefixed frame and flush the IPC stream."""
    if not isinstance(payload, bytes) or not payload:
        raise WorkerChildError("IPC response must be non-empty bytes.")
    if isinstance(max_bytes, bool) or not isinstance(max_bytes, int) or not 1 <= max_bytes <= _MAX_RESULT_FRAME_BYTES:
        raise ValueError("max_bytes is outside the IPC frame limit.")
    if len(payload) > max_bytes:
        raise WorkerChildError("IPC response exceeds its configured frame limit.")
    frame = struct.pack("!I", len(payload)) + payload
    view = memoryview(frame)
    while view:
        written = stream.write(view)
        if not isinstance(written, int) or written <= 0:
            raise WorkerChildError("IPC stream did not accept the complete response frame.")
        view = view[written:]
    flush = getattr(stream, "flush", None)
    if callable(flush):
        flush()


def serve_worker_child(
    input_stream: BinaryIO,
    output_stream: BinaryIO,
    *,
    environment: Mapping[str, str],
    allowed_environment_names: tuple[str, ...],
    runtime_factory: Callable[
        [WorkerProcessSpec, object, str, ProviderExecutionContext], object
    ],
    sqlite_connect: Callable[..., object] = sqlite3.connect,
    postgresql_connect: Callable[[str], object] | None = None,
) -> WorkerChildOutcome:
    """Serve one framed IPC request and emit exactly one bounded result frame."""
    request = read_ipc_frame(input_stream, max_bytes=16_384)
    outcome = run_worker_child(
        request,
        environment=environment,
        allowed_environment_names=allowed_environment_names,
        runtime_factory=runtime_factory,
        sqlite_connect=sqlite_connect,
        postgresql_connect=postgresql_connect,
    )
    write_ipc_frame(
        output_stream, outcome.payload, max_bytes=_MAX_RESULT_FRAME_BYTES
    )
    return outcome


def run_worker_child(
    spec_payload: bytes | str,
    *,
    environment: Mapping[str, str],
    allowed_environment_names: tuple[str, ...],
    runtime_factory: Callable[
        [WorkerProcessSpec, object, str, ProviderExecutionContext], object
    ],
    sqlite_connect: Callable[..., object] = sqlite3.connect,
    postgresql_connect: Callable[[str], object] | None = None,
) -> WorkerChildOutcome:
    """Validate IPC, resolve only allowlisted secrets, run once, and bound output.

    runtime_factory receives a child-owned SQLite connection or a private
    PostgreSQL connection factory, plus the provider key. It never receives
    the ambient environment mapping or raw PostgreSQL DSN.
    The caller must pass a minimal child environment, not os.environ wholesale.
    """
    if not callable(runtime_factory):
        raise WorkerChildError("A trusted child runtime factory is required.")
    spec = WorkerProcessSpec.from_json(spec_payload)
    api_key, database_url = _resolve_child_secrets(
        spec, environment, allowed_environment_names
    )
    connection = _open_child_database(
        spec, database_url, sqlite_connect=sqlite_connect,
        postgresql_connect=postgresql_connect,
    )
    cleanup_failed = False
    try:
        context = ProviderExecutionContext.start(spec.execution_timeout_seconds)
        result = runtime_factory(spec, connection, api_key, context)
        context.raise_if_cancelled()
        try:
            payload = _encode_envelope(
                worker_id=spec.worker_id,
                status="ok",
                result=result,
                secrets_to_redact=_secret_fragments(api_key, database_url),
                output_limit_bytes=spec.output_limit_bytes,
            )
            outcome = WorkerChildOutcome(payload, "ok", spec.worker_id)
        except WorkerChildError:
            payload = _encode_envelope(
                worker_id=spec.worker_id,
                status="error",
                error_code="result_rejected",
                secrets_to_redact=(api_key, database_url or ""),
                output_limit_bytes=spec.output_limit_bytes,
            )
            outcome = WorkerChildOutcome(payload, "error", spec.worker_id)
    except Exception:
        # Never serialize exception text: provider/database exceptions can
        # contain credentials, DSNs, SQL parameters, or prompt content.
        payload = _encode_envelope(
            worker_id=spec.worker_id,
            status="error",
            error_code="worker_failed",
            secrets_to_redact=(api_key, database_url or ""),
            output_limit_bytes=spec.output_limit_bytes,
        )
        outcome = WorkerChildOutcome(payload, "error", spec.worker_id)
    finally:
        try:
            connection.close()
        except Exception:
            # Report cleanup failure when execution otherwise appeared successful.
            cleanup_failed = True

    if cleanup_failed and outcome.status == "ok":
        payload = _encode_envelope(
            worker_id=spec.worker_id,
            status="error",
            error_code="database_cleanup_failed",
            secrets_to_redact=(api_key, database_url or ""),
            output_limit_bytes=spec.output_limit_bytes,
        )
        outcome = WorkerChildOutcome(payload, "error", spec.worker_id)
    return outcome
