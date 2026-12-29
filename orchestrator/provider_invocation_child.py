"""Capability-minimal provider invocation core.

This module accepts one identity-bound request and a caller-supplied provider
callable. It deliberately imports no queue, database, ledger, sandbox, or worker
runtime modules. Process bootstrap and credential provisioning are separate
trusted-launcher responsibilities and are not implemented here.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Protocol

from .provider_invocation_envelope import (
    ProviderInvocationRequest,
    ProviderInvocationResult,
)


@dataclass(frozen=True, slots=True)
class ProviderAdapterResponse:
    """Provider text and exact usage metadata, when the provider supplies it."""

    text: str
    input_tokens: int | None = None
    output_tokens: int | None = None


class ProviderInvocationAdapter(Protocol):
    def __call__(self, request: ProviderInvocationRequest) -> str | ProviderAdapterResponse:
        """Perform exactly one provider operation; never retry or access task state."""
        ...


def execute_provider_invocation(
    request_payload: str,
    *,
    adapter: ProviderInvocationAdapter,
) -> str:
    """Validate one request, invoke one adapter once, and return one result envelope.

    Any adapter exception is classified as unknown: the provider may have
    received the request, so callers must not infer that a retry is safe.
    """
    request = ProviderInvocationRequest.from_json(request_payload)
    if not callable(adapter):
        raise TypeError("A trusted single-invocation provider adapter is required.")

    try:
        raw = adapter(request)
    except Exception:
        result = ProviderInvocationResult(
            task_id=request.task_id,
            worker_id=request.worker_id,
            lease_generation=request.lease_generation,
            attempt_id=request.attempt_id,
            phase=request.phase,
            request_revision=request.request_revision,
            execution_id=request.execution_id,
            request_digest=request.request_digest,
            outcome="unknown",
            error_code="PROVIDER_OUTCOME_UNKNOWN",
        )
        return result.to_json()

    if isinstance(raw, str):
        response = ProviderAdapterResponse(text=raw)
    elif isinstance(raw, ProviderAdapterResponse):
        response = raw
    else:
        # The adapter returned normally, but the result cannot be trusted or
        # accounted. Do not expose arbitrary object reprs or exception text.
        result = ProviderInvocationResult(
            task_id=request.task_id,
            worker_id=request.worker_id,
            lease_generation=request.lease_generation,
            attempt_id=request.attempt_id,
            phase=request.phase,
            request_revision=request.request_revision,
            execution_id=request.execution_id,
            request_digest=request.request_digest,
            outcome="unknown",
            error_code="PROVIDER_RESULT_INVALID",
        )
        return result.to_json()

    # The provider has returned; invalid or oversized output must become a
    # bounded terminal envelope, not an exception that a caller might retry.
    if not isinstance(response.text, str) or len(response.text) > request.max_output_chars:
        result = ProviderInvocationResult(
            task_id=request.task_id,
            worker_id=request.worker_id,
            lease_generation=request.lease_generation,
            attempt_id=request.attempt_id,
            phase=request.phase,
            request_revision=request.request_revision,
            execution_id=request.execution_id,
            request_digest=request.request_digest,
            outcome="failure",
            input_tokens=response.input_tokens if _valid_usage(response.input_tokens) else None,
            output_tokens=response.output_tokens if _valid_usage(response.output_tokens) else None,
            error_code="OUTPUT_LIMIT_EXCEEDED",
        )
        return result.to_json()
    try:
        result = ProviderInvocationResult(
            task_id=request.task_id,
            worker_id=request.worker_id,
            lease_generation=request.lease_generation,
            attempt_id=request.attempt_id,
            phase=request.phase,
            request_revision=request.request_revision,
            execution_id=request.execution_id,
            request_digest=request.request_digest,
            outcome="success",
            text=response.text,
            input_tokens=response.input_tokens,
            output_tokens=response.output_tokens,
        )
        result.validate_for(request)
    except (TypeError, ValueError):
        result = ProviderInvocationResult(
            task_id=request.task_id,
            worker_id=request.worker_id,
            lease_generation=request.lease_generation,
            attempt_id=request.attempt_id,
            phase=request.phase,
            request_revision=request.request_revision,
            execution_id=request.execution_id,
            request_digest=request.request_digest,
            outcome="unknown",
            error_code="PROVIDER_RESULT_INVALID",
        )
    return result.to_json()


def _valid_usage(value: object) -> bool:
    return value is None or (
        isinstance(value, int) and not isinstance(value, bool) and value >= 0
    )
