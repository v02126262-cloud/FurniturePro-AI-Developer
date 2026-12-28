"""Parent-owned provider gateway adapter.

This adapter delegates provider accounting and dispatch to the durable parent-owned
invocation service. It deliberately exposes no legacy usage/telemetry ledgers.
"""
from __future__ import annotations

import hashlib
import uuid
from pathlib import Path
from typing import Any

from .parent_owned_provider_invocation import (
    ParentOwnedProviderInvocationError,
    ParentOwnedProviderInvocationService,
    ProviderInvocationLeaseLost,
    ProviderInvocationAmbiguousError,
    provider_attempt_id_for,
)
from .provider_invocation_envelope import ProviderInvocationRequest
from .providers import GenerationRequest, GenerationResult, ProviderConfig, ProviderFailure


class ParentOwnedProviderGateway:
    """Generation-compatible adapter whose only accounting owner is PostgreSQL."""

    accounting_mode = "parent_owned"

    def __init__(
        self,
        config: ProviderConfig,
        invocation_service: ParentOwnedProviderInvocationService,
        *,
        api_key: str,
        cwd: str | Path,
    ) -> None:
        if not isinstance(config, ProviderConfig):
            raise TypeError("An explicit ProviderConfig is required.")
        if not isinstance(invocation_service, ParentOwnedProviderInvocationService):
            raise TypeError("A trusted ParentOwnedProviderInvocationService is required.")
        if not isinstance(api_key, str) or not api_key.strip():
            raise ValueError("A resolved provider credential is required.")
        trusted_cwd = Path(cwd).expanduser().resolve()
        if not trusted_cwd.is_absolute() or not trusted_cwd.is_dir():
            raise ValueError("The trusted provider working directory must exist.")
        if config.provider_id != "openrouter" or not config.model_id.endswith(":free"):
            raise ValueError("Parent-owned invocation supports only the trusted OpenRouter :free profile.")
        if not config.require_verified_free_tier:
            raise ValueError("Parent-owned invocation requires verified free-tier policy.")
        self.config = config
        self.provider_id = config.provider_id
        self.model_id = config.model_id
        self.invocation_service = invocation_service
        self._api_key = api_key
        self._cwd = str(trusted_cwd)

    def generate(self, request: GenerationRequest) -> GenerationResult:
        if not isinstance(request, GenerationRequest):
            raise ProviderFailure("A GenerationRequest is required.", failure_class="validation", request_outcome="not_sent")
        claim = request.lease_claim
        lease = request.lease_context
        if (
            request.task_id is None or request.phase is None
            or claim is None or lease is None
            or getattr(claim, "task_id", None) != request.task_id
            or getattr(lease, "current_claim", None) is None
            or getattr(lease.current_claim, "task_id", None) != request.task_id
            or getattr(lease.current_claim, "task_id", None) != getattr(claim, "task_id", None)
            or getattr(lease.current_claim, "worker_id", None) != getattr(claim, "worker_id", None)
            or getattr(lease.current_claim, "lease_generation", None) != getattr(claim, "lease_generation", None)
        ):
            raise ProviderFailure(
                "Parent-owned provider calls require the exact live generation-bearing lease.",
                failure_class="security", request_outcome="not_sent",
            )
        if len(request.prompt) > self.config.max_input_chars:
            raise ProviderFailure(
                "Prompt exceeds the configured input limit.",
                failure_class="validation", request_outcome="not_sent",
            )
        request_revision = hashlib.sha256(request.prompt.encode("utf-8")).hexdigest()
        execution_id = uuid.uuid4().hex
        attempt_id = provider_attempt_id_for(
            task_id=request.task_id, worker_id=claim.worker_id,
            lease_generation=claim.lease_generation, phase=request.phase,
            request_revision=request_revision, execution_id=execution_id,
        )
        envelope = ProviderInvocationRequest(
            task_id=request.task_id, worker_id=claim.worker_id,
            lease_generation=claim.lease_generation, attempt_id=attempt_id,
            phase=request.phase, request_revision=request_revision,
            execution_id=execution_id, provider_id=self.provider_id,
            model_id=self.model_id, role=request.role, prompt=request.prompt,
            max_output_chars=self.config.max_output_chars,
        )
        try:
            outcome = self.invocation_service.invoke(
                envelope, self._api_key, cwd=self._cwd, lease=lease,
                daily_limit=self.config.max_requests_per_day,
                token_daily_limit=self.config.max_tokens_per_day,
                max_tokens_per_request=self.config.max_tokens_per_request,
            )
        except ProviderInvocationLeaseLost as exc:
            raise ProviderFailure(
                "The task lease was lost after provider execution; continuation is suppressed.",
                failure_class="security", request_outcome="ambiguous",
            ) from exc
        except ProviderInvocationAmbiguousError as exc:
            raise ProviderFailure(
                "Provider execution has an ambiguous or unreplayable outcome; automatic retry is forbidden.",
                failure_class="unknown", request_outcome="ambiguous",
            ) from exc
        except ParentOwnedProviderInvocationError as exc:
            raise ProviderFailure(
                "Parent-owned provider invocation was rejected before safe continuation.",
                failure_class="unknown", request_outcome="not_sent",
            ) from exc
        if outcome.outcome != "success" or not isinstance(outcome.text, str):
            raise ProviderFailure(
                "The provider returned a confirmed failure; no automatic retry is authorized.",
                failure_class="unknown", request_outcome="rejected",
            )
        return GenerationResult(
            provider_id=self.provider_id, model_id=self.model_id,
            text=outcome.text, input_chars=len(request.prompt),
            output_chars=len(outcome.text),
            input_tokens=outcome.input_tokens, output_tokens=outcome.output_tokens,
        )
