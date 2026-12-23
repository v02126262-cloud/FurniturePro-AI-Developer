"""Bounded child bootstrap for a supervised worker process.

The parent sends only a serialized WorkerProcessSpec over IPC. The child
resolves the two explicitly named secrets from an operator-provided allowlist,
opens its own database connection, and emits one bounded JSON result envelope.
This module does not launch a process or inherit the parent's runtime objects.
"""
from __future__ import annotations

from dataclasses import dataclass
import json
import re
import sqlite3
from typing import Callable, Mapping
from urllib.parse import unquote, urlsplit

from .provider_execution import ProviderExecutionContext
from .worker_process_spec import WorkerProcessSpec, WorkerProcessSpecError

_PROTOCOL_VERSION = 1
_ENV_NAME = re.compile(r"^[A-Z_][A-Z0-9_]{0,127}$")
_MAX_API_KEY_BYTES = 16_384
_MAX_DATABASE_URL_BYTES = 8_192


class WorkerChildError(RuntimeError):
    """Raised when child bootstrap input or its trusted configuration is unsafe."""


@dataclass(frozen=True)
class WorkerChildOutcome:
    """Bounded protocol response; payload is safe to write to the IPC channel."""

    payload: bytes
    status: str
    worker_id: str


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
    except ValueError as exc:
        raise WorkerChildError("Database connection reference is malformed.") from exc
    if not valid:
        raise WorkerChildError("PostgreSQL requires a valid database URL.")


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
            connection.close()
            raise
        return connection
    if postgresql_connect is None or not callable(postgresql_connect):
        raise WorkerChildError("PostgreSQL child connection support is not configured.")
    if database_url is None:
        raise WorkerChildError("PostgreSQL database reference is unavailable.")
    return postgresql_connect(database_url)


def _secret_fragments(api_key: str, database_url: str | None) -> tuple[str, ...]:
    fragments = {api_key}
    if database_url:
        fragments.add(database_url)
        parsed = urlsplit(database_url)
        for value in (parsed.username, parsed.password):
            if value:
                fragments.add(value)
                fragments.add(unquote(value))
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

    runtime_factory receives a fresh child-owned database connection and the
    provider key directly. It never receives the ambient environment mapping.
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
    context = ProviderExecutionContext.start(spec.execution_timeout_seconds)
    try:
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
        except WorkerChildError:
            payload = _encode_envelope(
                worker_id=spec.worker_id,
                status="error",
                error_code="result_rejected",
                secrets_to_redact=(api_key, database_url or ""),
                output_limit_bytes=spec.output_limit_bytes,
            )
            return WorkerChildOutcome(payload, "error", spec.worker_id)
        return WorkerChildOutcome(payload, "ok", spec.worker_id)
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
        return WorkerChildOutcome(payload, "error", spec.worker_id)
    finally:
        try:
            connection.close()
        except Exception:
            # The parent supervisor remains responsible for hard process cleanup.
            pass
