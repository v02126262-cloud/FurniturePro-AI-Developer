"""Bounded, identity-bound envelopes for a single provider invocation.

This module deliberately performs no I/O and grants no queue, ledger, or sandbox
capabilities. Durable dispatch/accounting remains the responsibility of the parent.
"""
from __future__ import annotations

from dataclasses import dataclass
import hashlib
import json
import re
from typing import Any, Literal

MAX_ENVELOPE_BYTES = 1_048_576
MAX_PROMPT_CHARS = 262_144
MAX_OUTPUT_CHARS = 262_144
MAX_IDENTIFIER_CHARS = 128
_ERROR_CODE = re.compile(r"^[A-Z0-9_]{1,64}$")


class ProviderEnvelopeError(ValueError):
    """An invocation envelope is malformed, oversized, or mismatched."""


def _identifier(value: object, field: str) -> str:
    if not isinstance(value, str) or not value or len(value) > MAX_IDENTIFIER_CHARS:
        raise ProviderEnvelopeError(f"{field} must be non-empty text within the size limit.")
    if any(ord(char) < 32 for char in value):
        raise ProviderEnvelopeError(f"{field} contains control characters.")
    return value


def _bounded_text(value: object, field: str, limit: int) -> str:
    if not isinstance(value, str) or len(value) > limit:
        raise ProviderEnvelopeError(f"{field} must be text within the size limit.")
    return value


def _nonnegative_int(value: object, field: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise ProviderEnvelopeError(f"{field} must be a non-negative integer.")
    return value


def _canonical_json(payload: dict[str, Any]) -> str:
    try:
        encoded = json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
        encoded_bytes = encoded.encode("utf-8")
    except UnicodeEncodeError as exc:
        raise ProviderEnvelopeError("Provider envelope contains invalid Unicode text.") from exc
    if len(encoded_bytes) > MAX_ENVELOPE_BYTES:
        raise ProviderEnvelopeError("Provider envelope exceeds the maximum encoded size.")
    return encoded


def _schema_v2(data: dict[str, Any]) -> bool:
    version = data.get("schema_version")
    return type(version) is int and version == 2


def _unique_object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise ProviderEnvelopeError("Provider envelope contains duplicate JSON keys.")
        result[key] = value
    return result


@dataclass(frozen=True, slots=True)
class ProviderInvocationRequest:
    task_id: str
    worker_id: str
    lease_generation: int
    attempt_id: str
    phase: str
    request_revision: str
    execution_id: str
    provider_id: str
    model_id: str
    role: str
    prompt: str
    max_output_chars: int

    def __post_init__(self) -> None:
        for field in ("task_id", "worker_id", "attempt_id", "phase", "request_revision", "execution_id", "provider_id", "model_id", "role"):
            _identifier(getattr(self, field), field)
        _nonnegative_int(self.lease_generation, "lease_generation")
        _nonnegative_int(self.max_output_chars, "max_output_chars")
        if self.max_output_chars == 0 or self.max_output_chars > MAX_OUTPUT_CHARS:
            raise ProviderEnvelopeError("max_output_chars is outside the permitted range.")
        _bounded_text(self.prompt, "prompt", MAX_PROMPT_CHARS)
        _canonical_json(self._payload())

    def _payload(self) -> dict[str, Any]:
        return {
            "schema_version": 2, "task_id": self.task_id, "worker_id": self.worker_id,
            "lease_generation": self.lease_generation, "attempt_id": self.attempt_id,
            "phase": self.phase, "request_revision": self.request_revision,
            "execution_id": self.execution_id,
            "provider_id": self.provider_id, "model_id": self.model_id,
            "role": self.role, "prompt": self.prompt, "max_output_chars": self.max_output_chars,
        }

    @property
    def request_digest(self) -> str:
        return hashlib.sha256(_canonical_json(self._payload()).encode("utf-8")).hexdigest()

    def to_json(self) -> str:
        return _canonical_json({**self._payload(), "request_digest": self.request_digest})

    @classmethod
    def from_json(cls, raw: str) -> "ProviderInvocationRequest":
        data = _decode_object(raw)
        expected = {
            "schema_version", "task_id", "worker_id", "lease_generation", "attempt_id",
            "phase", "request_revision", "execution_id", "provider_id", "model_id",
            "role", "prompt", "max_output_chars", "request_digest",
        }
        if set(data) != expected or not _schema_v2(data):
            raise ProviderEnvelopeError("Unsupported or non-canonical provider request fields.")
        supplied_digest = data.pop("request_digest")
        data.pop("schema_version")
        request = cls(**data)
        if not isinstance(supplied_digest, str) or supplied_digest != request.request_digest:
            raise ProviderEnvelopeError("Provider request digest does not match its content.")
        return request


@dataclass(frozen=True, slots=True)
class ProviderInvocationResult:
    task_id: str
    worker_id: str
    lease_generation: int
    attempt_id: str
    phase: str
    request_revision: str
    execution_id: str
    request_digest: str
    outcome: Literal["success", "failure", "unknown"]
    text: str | None = None
    input_tokens: int | None = None
    output_tokens: int | None = None
    error_code: str | None = None

    def __post_init__(self) -> None:
        for field in ("task_id", "worker_id", "attempt_id", "phase", "request_revision", "execution_id"):
            _identifier(getattr(self, field), field)
        _nonnegative_int(self.lease_generation, "lease_generation")
        if not isinstance(self.request_digest, str) or not re.fullmatch(r"[0-9a-f]{64}", self.request_digest):
            raise ProviderEnvelopeError("request_digest must be a lowercase SHA-256 digest.")
        if self.outcome not in ("success", "failure", "unknown"):
            raise ProviderEnvelopeError("Unsupported provider invocation outcome.")
        for field in ("input_tokens", "output_tokens"):
            value = getattr(self, field)
            if value is not None:
                _nonnegative_int(value, field)
        if self.outcome == "success":
            if self.text is None:
                raise ProviderEnvelopeError("Successful provider result requires text.")
            _bounded_text(self.text, "text", MAX_OUTPUT_CHARS)
            if self.error_code is not None:
                raise ProviderEnvelopeError("Successful provider result cannot contain error_code.")
        elif self.text is not None:
            raise ProviderEnvelopeError("Failure/unknown results must not carry provider text.")
        if self.error_code is not None and (
            not isinstance(self.error_code, str) or not _ERROR_CODE.fullmatch(self.error_code)
        ):
            raise ProviderEnvelopeError("error_code must be a bounded, sanitized code.")

    def validate_for(self, request: ProviderInvocationRequest) -> None:
        if (
            self.task_id != request.task_id or self.worker_id != request.worker_id
            or self.lease_generation != request.lease_generation
            or self.attempt_id != request.attempt_id
            or self.phase != request.phase
            or self.request_revision != request.request_revision
            or self.execution_id != request.execution_id
            or self.request_digest != request.request_digest
        ):
            raise ProviderEnvelopeError("Provider result identity does not match its request.")
        if self.outcome == "success" and len(self.text or "") > request.max_output_chars:
            raise ProviderEnvelopeError("Provider result exceeds the request output limit.")

    def to_json(self) -> str:
        return _canonical_json({
            "schema_version": 2, "task_id": self.task_id, "worker_id": self.worker_id,
            "lease_generation": self.lease_generation, "attempt_id": self.attempt_id,
            "phase": self.phase, "request_revision": self.request_revision,
            "execution_id": self.execution_id, "request_digest": self.request_digest, "outcome": self.outcome, "text": self.text,
            "input_tokens": self.input_tokens, "output_tokens": self.output_tokens,
            "error_code": self.error_code,
        })

    @classmethod
    def from_json(cls, raw: str) -> "ProviderInvocationResult":
        data = _decode_object(raw)
        expected = {
            "schema_version", "task_id", "worker_id", "lease_generation", "attempt_id",
            "phase", "request_revision", "execution_id", "request_digest",
            "outcome", "text", "input_tokens", "output_tokens", "error_code",
        }
        if set(data) != expected or not _schema_v2(data):
            raise ProviderEnvelopeError("Unsupported or non-canonical provider result fields.")
        data.pop("schema_version")
        return cls(**data)


def _decode_object(raw: str) -> dict[str, Any]:
    if not isinstance(raw, str):
        raise ProviderEnvelopeError("Provider envelope is missing or oversized.")
    try:
        if len(raw.encode("utf-8")) > MAX_ENVELOPE_BYTES:
            raise ProviderEnvelopeError("Provider envelope is missing or oversized.")
        value = json.loads(raw, object_pairs_hook=_unique_object)
    except ProviderEnvelopeError:
        raise
    except (json.JSONDecodeError, UnicodeEncodeError) as exc:
        raise ProviderEnvelopeError("Provider envelope is not valid JSON.") from exc
    if not isinstance(value, dict):
        raise ProviderEnvelopeError("Provider envelope must be a JSON object.")
    return value
