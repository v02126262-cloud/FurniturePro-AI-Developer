"""Typed, secret-free contract for a future supervised worker child process.

This module deliberately does not launch processes or construct runtimes. It
only validates a bounded declarative spec that a later child bootstrap can
consume after resolving explicitly named environment variables.
"""
from __future__ import annotations

from dataclasses import asdict, dataclass
import json
import re
from pathlib import Path
from typing import Any

_SPEC_VERSION = 1
_MAX_SPEC_BYTES = 16_384
_SAFE_ID = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,99}$")
_ENV_NAME = re.compile(r"^[A-Z_][A-Z0-9_]{0,127}$")
_MODEL_ID = re.compile(r"^(?:[A-Za-z0-9][A-Za-z0-9._/-]{0,199}|[A-Za-z0-9][A-Za-z0-9._/-]{0,194}:free)$")
_ALLOWED_FIELDS = frozenset({
    "version", "worker_id", "backend", "sqlite_database_path",
    "database_url_env", "provider_id", "model_id", "api_key_env",
    "max_iterations", "lease_seconds", "execution_timeout_seconds",
    "output_limit_bytes",
})


class WorkerProcessSpecError(ValueError):
    """Raised when a worker process specification is unsafe or malformed."""


def _safe_identifier(value: object, field: str) -> str:
    if not isinstance(value, str) or not _SAFE_ID.fullmatch(value):
        raise WorkerProcessSpecError(
            f"{field} must be 1-100 safe ASCII identifier characters."
        )
    return value


def _model_identifier(value: object) -> str:
    if (not isinstance(value, str) or not _MODEL_ID.fullmatch(value)
            or "//" in value or any(part in {".", ".."} for part in value.split("/"))):
        raise WorkerProcessSpecError("model_id must be a safe provider model identifier.")
    return value


def _environment_name(value: object, field: str) -> str:
    if not isinstance(value, str) or not _ENV_NAME.fullmatch(value):
        raise WorkerProcessSpecError(
            f"{field} must be the name of an explicitly configured environment variable."
        )
    return value


def _bounded_int(value: object, field: str, minimum: int, maximum: int) -> int:
    if not isinstance(value, int) or isinstance(value, bool) or not minimum <= value <= maximum:
        raise WorkerProcessSpecError(f"{field} must be an integer from {minimum} to {maximum}.")
    return value


def _unique_object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise WorkerProcessSpecError("Duplicate JSON object keys are not allowed.")
        result[key] = value
    return result


@dataclass(frozen=True)
class WorkerProcessSpec:
    """Immutable worker launch intent; contains references, never secret values.

    For SQLite, sqlite_database_path must be an absolute host path and
    database_url_env must be absent. For PostgreSQL, database_url_env names
    the environment variable that the child may resolve; the value is never
    serialized, logged, or placed in argv.
    """

    worker_id: str
    backend: str
    provider_id: str
    model_id: str
    api_key_env: str
    sqlite_database_path: str | None = None
    database_url_env: str | None = None
    max_iterations: int = 100
    lease_seconds: int = 900
    execution_timeout_seconds: int = 3600
    output_limit_bytes: int = 1_048_576

    def __post_init__(self) -> None:
        _safe_identifier(self.worker_id, "worker_id")
        if not isinstance(self.backend, str) or self.backend not in {"sqlite", "postgresql"}:
            raise WorkerProcessSpecError("backend must be sqlite or postgresql.")
        _safe_identifier(self.provider_id, "provider_id")
        _model_identifier(self.model_id)
        _environment_name(self.api_key_env, "api_key_env")
        if self.backend == "sqlite":
            if self.database_url_env is not None or not isinstance(self.sqlite_database_path, str):
                raise WorkerProcessSpecError("SQLite requires a path and forbids database_url_env.")
            path = Path(self.sqlite_database_path)
            if not path.is_absolute() or "\x00" in self.sqlite_database_path:
                raise WorkerProcessSpecError("sqlite_database_path must be an absolute path.")
            if self.sqlite_database_path.startswith("file:"):
                raise WorkerProcessSpecError("SQLite URI paths are not permitted in worker specs.")
        else:
            if self.sqlite_database_path is not None or self.database_url_env is None:
                raise WorkerProcessSpecError("PostgreSQL requires database_url_env and forbids a SQLite path.")
            _environment_name(self.database_url_env, "database_url_env")
        _bounded_int(self.max_iterations, "max_iterations", 1, 100_000)
        _bounded_int(self.lease_seconds, "lease_seconds", 30, 86_400)
        _bounded_int(self.execution_timeout_seconds, "execution_timeout_seconds", 1, 86_400)
        _bounded_int(self.output_limit_bytes, "output_limit_bytes", 1_024, 16_777_216)

    def to_json(self) -> str:
        """Return canonical bounded JSON containing no resolved secret values."""
        payload = {"version": _SPEC_VERSION, **asdict(self)}
        encoded = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
        if len(encoded.encode("utf-8")) > _MAX_SPEC_BYTES:
            raise WorkerProcessSpecError("Worker process spec exceeds the size limit.")
        return encoded

    @classmethod
    def from_json(cls, payload: str | bytes) -> "WorkerProcessSpec":
        """Parse strict JSON, rejecting duplicate/unknown fields and wrong types."""
        if isinstance(payload, bytes):
            try:
                raw = payload.decode("utf-8", errors="strict")
            except UnicodeDecodeError as exc:
                raise WorkerProcessSpecError("Worker process spec must be UTF-8.") from exc
        elif isinstance(payload, str):
            raw = payload
        else:
            raise WorkerProcessSpecError("Worker process spec must be text or UTF-8 bytes.")
        try:
            encoded_size = len(raw.encode("utf-8"))
        except UnicodeEncodeError as exc:
            raise WorkerProcessSpecError("Worker process spec must be valid Unicode.") from exc
        if encoded_size > _MAX_SPEC_BYTES:
            raise WorkerProcessSpecError("Worker process spec exceeds the size limit.")
        try:
            data = json.loads(raw, object_pairs_hook=_unique_object)
        except WorkerProcessSpecError:
            raise
        except (json.JSONDecodeError, UnicodeEncodeError) as exc:
            raise WorkerProcessSpecError("Worker process spec is not valid JSON.") from exc
        if not isinstance(data, dict) or set(data) - _ALLOWED_FIELDS:
            raise WorkerProcessSpecError("Worker process spec has unknown fields or invalid structure.")
        version = data.pop("version", None)
        if isinstance(version, bool) or version != _SPEC_VERSION:
            raise WorkerProcessSpecError("Unsupported worker process spec version.")
        required = {"worker_id", "backend", "provider_id", "model_id", "api_key_env"}
        if not required.issubset(data):
            raise WorkerProcessSpecError("Worker process spec is missing required fields.")
        try:
            return cls(**data)
        except TypeError as exc:
            raise WorkerProcessSpecError("Worker process spec fields are invalid.") from exc
