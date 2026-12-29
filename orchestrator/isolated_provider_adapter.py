"""Explicit OpenRouter free-tier adapter backed by isolated child execution.

This adapter never falls back to in-process HTTP. It requires a fenced claim,
persisted execution identity, a live-lease guard, and the durable request ledger
owned by ProviderGateway.
"""
from __future__ import annotations

import os
from pathlib import Path
import time

from .provider_dispatch_runner import (
    ProviderDispatchExecutionError,
    run_committed_provider_dispatch,
)
from .provider_invocation_journal import SQLiteProviderInvocationJournal
from .providers import (
    AdapterResponse,
    GenerationRequest,
    ProviderFailure,
)


class IsolatedOpenRouterAdapter:
    """One-shot Linux child adapter for explicitly configured OpenRouter :free models."""

    requires_durable_request_journal = True
    requires_gateway_durable_request_journal = True
    provider_id = "openrouter"

    def __init__(
        self,
        model_id: str,
        journal: SQLiteProviderInvocationJournal,
        *,
        cwd: str,
        max_output_chars: int = 8_000,
        api_key_environment_variable: str = "OPENROUTER_API_KEY",
    ) -> None:
        if not isinstance(model_id, str) or not model_id.endswith(":free"):
            raise ValueError("Isolated adapter accepts only an explicitly selected OpenRouter :free model.")
        if not isinstance(journal, SQLiteProviderInvocationJournal):
            raise ValueError("A durable SQLite provider invocation journal is required.")
        if not isinstance(cwd, str) or not Path(cwd).is_absolute():
            raise ValueError("cwd must be an absolute project directory.")
        if isinstance(max_output_chars, bool) or not isinstance(max_output_chars, int) or not 1 <= max_output_chars <= 262_144:
            raise ValueError("max_output_chars must be within the provider envelope limit.")
        if (
            not isinstance(api_key_environment_variable, str)
            or not api_key_environment_variable.isidentifier()
        ):
            raise ValueError("A valid credential environment-variable name is required.")
        self.model_id = model_id
        self.journal = journal
        self.cwd = cwd
        self.max_output_chars = max_output_chars
        self.api_key_environment_variable = api_key_environment_variable

    def generate(self, request: GenerationRequest) -> AdapterResponse:
        if not isinstance(request, GenerationRequest):
            raise ProviderFailure(
                "Isolated provider requires a GenerationRequest.",
                failure_class="validation", request_outcome="not_sent",
            )
        if (
            request.attempt_id is None
            or request.lease_claim is None
            or request.execution_id is None
            or request.request_revision is None
            or not callable(request.lease_guard)
        ):
            raise ProviderFailure(
                "Isolated provider requires durable attempt, execution, and lease identities.",
                failure_class="validation", request_outcome="not_sent",
            )
        api_key = os.environ.get(self.api_key_environment_variable)
        if not isinstance(api_key, str) or not api_key.strip():
            raise ProviderFailure(
                "The isolated provider credential is unavailable.",
                failure_class="security", request_outcome="not_sent",
            )

        def lease_is_current(claim: object) -> bool:
            if claim is not request.lease_claim:
                return False
            request.lease_guard()
            return True

        last_lease_check = [0.0]
        lease_lost = [False]

        def cancel_if_lease_lost() -> bool:
            now = time.monotonic()
            if now - last_lease_check[0] >= 1.0:
                last_lease_check[0] = now
                try:
                    request.lease_guard()
                except Exception:
                    lease_lost[0] = True
            return lease_lost[0]

        try:
            run = run_committed_provider_dispatch(
                request,
                attempt_id=request.attempt_id,
                provider_id=self.provider_id,
                model_id=self.model_id,
                max_output_chars=self.max_output_chars,
                journal=self.journal,
                api_key=api_key,
                cwd=self.cwd,
                lease_is_current=lease_is_current,
                cancel_check=cancel_if_lease_lost,
            )
        except ProviderDispatchExecutionError as exc:
            raise ProviderFailure(
                "Isolated provider dispatch did not produce a safely accepted result.",
                failure_class="unknown", request_outcome="ambiguous",
            ) from exc

        if run.result.outcome != "success":
            raise ProviderFailure(
                "Isolated provider returned an unknown or rejected outcome.",
                failure_class="unknown", request_outcome="ambiguous",
            )
        return AdapterResponse(
            text=run.result.text or "",
            input_tokens=run.result.input_tokens,
            output_tokens=run.result.output_tokens,
        )
