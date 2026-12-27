"""Provider-neutral model adapter contracts and hard usage budgets.

The provider-neutral gateway has no vendor dependency. Network adapters are opt-in,
read credentials from environment variables, and never retry or switch providers.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Protocol

from .provider_execution import ProviderExecutionContext

from .storage_interfaces import (
    FreeTierRegistry, ProviderUsageStore, RequestQuotaStore, TokenBudgetStore,
)
from .provider_usage import ProviderUsageLedgerError


class ProviderError(RuntimeError):
    """Raised when an explicitly selected provider cannot serve a request."""


class ProviderFailure(ProviderError):
    """Provider error with conservative execution and retry-safety classification."""

    def __init__(
        self, message: str, *, failure_class: str = "unknown",
        request_outcome: str = "ambiguous", safe_to_retry: bool = False,
        retry_after_seconds: int | None = None,
    ) -> None:
        super().__init__(message)
        if failure_class not in {
            "transient_provider", "rate_limited", "unknown",
            "validation", "security", "approval_rejected", "budget_exhausted",
        }:
            raise ValueError("Unsupported provider failure class.")
        if request_outcome not in {"not_sent", "rejected", "ambiguous"}:
            raise ValueError("Unsupported provider request outcome.")
        if not isinstance(safe_to_retry, bool):
            raise ValueError("safe_to_retry must be a boolean.")
        if retry_after_seconds is not None and (
            not isinstance(retry_after_seconds, int) or isinstance(retry_after_seconds, bool)
            or not 0 <= retry_after_seconds <= 86400
        ):
            raise ValueError("retry_after_seconds must be between 0 and 86400.")
        if safe_to_retry and (failure_class != "rate_limited" or request_outcome != "rejected"):
            raise ValueError("Only a confirmed rate-limit rejection can be marked safe to retry.")
        self.failure_class = failure_class
        self.request_outcome = request_outcome
        self.safe_to_retry = safe_to_retry
        self.retry_after_seconds = retry_after_seconds


@dataclass(frozen=True)
class AdapterResponse:
    """Completion plus optional token counts reported by the provider itself."""
    text: str
    input_tokens: int | None = None
    output_tokens: int | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.text, str):
            raise ValueError("Adapter response text must be a string.")
        for name, value in (("input_tokens", self.input_tokens),
                            ("output_tokens", self.output_tokens)):
            if value is not None and (
                not isinstance(value, int) or isinstance(value, bool) or value < 0
            ):
                raise ValueError(f"{name} must be a non-negative integer when supplied.")


@dataclass(frozen=True)
class ProviderConfig:
    provider_id: str
    model_id: str
    free_tier_only: bool = True
    max_requests_per_run: int = 10
    max_requests_per_day: int = 40
    max_input_chars: int = 20_000
    max_output_chars: int = 8_000
    max_total_chars_per_run: int = 60_000
    max_tokens_per_day: int | None = None
    max_tokens_per_request: int | None = None
    require_verified_free_tier: bool = False
    max_execution_seconds: float | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.provider_id, str) or not self.provider_id.strip() or not isinstance(self.model_id, str) or not self.model_id.strip():
            raise ValueError("Provider and model identifiers must be non-empty text.")
        if not isinstance(self.free_tier_only, bool):
            raise ValueError("free_tier_only must be a boolean policy flag.")
        for name in ("max_requests_per_run", "max_requests_per_day", "max_input_chars", "max_output_chars", "max_total_chars_per_run"):
            value = getattr(self, name)
            if not isinstance(value, int) or isinstance(value, bool) or value <= 0:
                raise ValueError(f"{name} must be a positive integer.")
        if self.max_tokens_per_day is not None and (not isinstance(self.max_tokens_per_day, int) or isinstance(self.max_tokens_per_day, bool) or self.max_tokens_per_day <= 0):
            raise ValueError("max_tokens_per_day must be a positive integer when supplied.")
        if self.max_tokens_per_request is not None and (not isinstance(self.max_tokens_per_request, int) or isinstance(self.max_tokens_per_request, bool) or self.max_tokens_per_request <= 0):
            raise ValueError("max_tokens_per_request must be a positive integer when supplied.")
        if (self.max_tokens_per_day is None) != (self.max_tokens_per_request is None):
            raise ValueError("Daily and per-request token limits must be configured together.")
        if self.max_tokens_per_day is not None and self.max_tokens_per_request > self.max_tokens_per_day:
            raise ValueError("max_tokens_per_request cannot exceed max_tokens_per_day.")
        if not isinstance(self.require_verified_free_tier, bool):
            raise ValueError("require_verified_free_tier must be a boolean.")
        if self.max_execution_seconds is not None and (
            isinstance(self.max_execution_seconds, bool)
            or not isinstance(self.max_execution_seconds, (int, float))
            or not 0 < self.max_execution_seconds <= 86_400
        ):
            raise ValueError("max_execution_seconds must be between 0 and 86400 seconds.")


@dataclass(frozen=True)
class GenerationRequest:
    role: str
    prompt: str
    task_id: str | None = None
    phase: str | None = None
    lease_claim: object | None = None
    cancel_event: object | None = None
    lease_context: object | None = None

    def __post_init__(self) -> None:
        for name, value in (("task_id", self.task_id), ("phase", self.phase)):
            if value is not None and (
                not isinstance(value, str) or not value.strip() or len(value) > 64
                or not all(ch.isalnum() or ch in "._-" for ch in value)
            ):
                raise ValueError(f"{name} must be a short opaque identifier when supplied.")
        if (self.task_id is None) != (self.phase is None):
            raise ValueError("task_id and phase must be supplied together.")
        if self.cancel_event is not None and not callable(getattr(self.cancel_event, "is_set", None)):
            raise ValueError("cancel_event must expose a callable is_set method.")
        if self.lease_claim is not None:
            claim_task = getattr(self.lease_claim, "task_id", None)
            worker_id = getattr(self.lease_claim, "worker_id", None)
            generation = getattr(self.lease_claim, "lease_generation", None)
            if (claim_task != self.task_id or not isinstance(worker_id, str)
                    or not worker_id.strip() or not isinstance(generation, int)
                    or isinstance(generation, bool) or generation < 1):
                raise ValueError("lease_claim must be the exact generation-bearing claim for task_id.")
        if self.lease_context is not None:
            require_live = getattr(self.lease_context, "require_live", None)
            current_claim = getattr(self.lease_context, "current_claim", None)
            if not callable(require_live):
                raise ValueError("lease_context must expose require_live().")
            if getattr(current_claim, "task_id", None) != self.task_id:
                raise ValueError("lease_context must own the exact task_id.")
            if self.lease_claim is not None and (
                getattr(current_claim, "worker_id", None) != getattr(self.lease_claim, "worker_id", None)
                or getattr(current_claim, "lease_generation", None) != getattr(self.lease_claim, "lease_generation", None)
            ):
                raise ValueError("lease_context must own the exact lease_claim generation.")


@dataclass(frozen=True)
class GenerationResult:
    provider_id: str
    model_id: str
    text: str
    input_chars: int
    output_chars: int
    input_tokens: int | None = None
    output_tokens: int | None = None


class ModelAdapter(Protocol):
    provider_id: str
    model_id: str

    def generate(self, request: GenerationRequest) -> str | AdapterResponse:
        """Generate text/usage metadata or raise ProviderError. Never switch providers."""
        ...


class UsageBudget:
    """Per-run character/request budget; intentionally has no persistence or network."""

    def __init__(self, config: ProviderConfig) -> None:
        self.config = config
        self.requests = 0
        self.total_chars = 0

    def reserve(self, prompt: str) -> None:
        if not isinstance(prompt, str) or not prompt.strip():
            raise ProviderError("Prompt must be non-empty text.")
        size = len(prompt)
        if size > self.config.max_input_chars:
            raise ProviderError("Prompt exceeds the configured input limit.")
        if self.requests + 1 > self.config.max_requests_per_run:
            raise ProviderError("Per-run request limit reached.")
        if self.total_chars + size > self.config.max_total_chars_per_run:
            raise ProviderError("Per-run character budget would be exceeded.")
        self.requests += 1
        self.total_chars += size

    def record_output(self, text: str) -> None:
        if not isinstance(text, str):
            raise ProviderError("Provider output must be text.")
        size = len(text)
        if size > self.config.max_output_chars:
            raise ProviderError("Provider output exceeds the configured limit.")
        if self.total_chars + size > self.config.max_total_chars_per_run:
            raise ProviderError("Per-run character budget would be exceeded.")
        self.total_chars += size


class ProviderGateway:
    """Calls exactly one explicitly selected adapter; no fallback or auto-selection."""

    def __init__(
        self,
        config: ProviderConfig,
        adapter: ModelAdapter,
        usage_ledger: RequestQuotaStore | None = None,
        telemetry_ledger: ProviderUsageStore | None = None,
        token_usage_ledger: TokenBudgetStore | None = None,
        free_tier_registry: FreeTierRegistry | None = None,
    ) -> None:
        if adapter.provider_id != config.provider_id or adapter.model_id != config.model_id:
            raise ProviderError("Adapter identity does not match explicit provider configuration.")
        if config.max_execution_seconds is not None and not callable(
            getattr(adapter, "generate_with_context", None)
        ):
            raise ProviderError(
                "A bounded provider requires an adapter implementing generate_with_context."
            )
        if (config.free_tier_only or config.require_verified_free_tier) and free_tier_registry is None:
            raise ProviderError("A free-tier verification store is required for verified free-tier mode.")
        self.free_tier_registry = free_tier_registry
        self.config = config
        self.adapter = adapter
        self.budget = UsageBudget(config)
        self.usage_ledger = usage_ledger
        if config.max_tokens_per_day is not None and token_usage_ledger is None:
            raise ProviderError("A token-budget store is required when max_tokens_per_day is configured.")
        self.token_usage_ledger = token_usage_ledger
        if token_usage_ledger is not None and config.max_tokens_per_day is not None:
            try:
                token_usage_ledger.configure_limit(config.provider_id, config.model_id, config.max_tokens_per_day)
            except (RuntimeError, ValueError) as exc:
                raise ProviderError("Daily token budget policy could not be persisted.") from exc
        self.telemetry_ledger = telemetry_ledger

    def _record_attempt(
        self, request: GenerationRequest, output_chars: int, outcome: str,
        error_type: str | None = None, input_tokens: int | None = None,
        output_tokens: int | None = None,
    ) -> None:
        if self.telemetry_ledger is None:
            return
        try:
            self.telemetry_ledger.record_attempt(
                provider_id=self.config.provider_id, model_id=self.config.model_id,
                role=request.role, input_chars=len(request.prompt),
                output_chars=output_chars, outcome=outcome, error_type=error_type,
                input_tokens=input_tokens, output_tokens=output_tokens,
            )
        except (RuntimeError, ValueError) as exc:
            raise ProviderError("Provider usage telemetry could not be persisted.") from exc

    @staticmethod
    def _require_request_lease_live(request: GenerationRequest) -> None:
        context = request.lease_context
        if context is None:
            return
        try:
            context.require_live()
        except Exception as exc:
            raise ProviderError(
                "The task lease is no longer live; provider execution must stop."
            ) from exc

    def generate(self, request: GenerationRequest) -> GenerationResult:
        if not isinstance(request, GenerationRequest):
            raise ProviderError("A GenerationRequest is required.")
        if not isinstance(request.role, str) or not request.role.strip():
            raise ProviderError("Request role must be non-empty text.")
        if request.cancel_event is not None and not callable(
            getattr(self.adapter, "generate_with_context", None)
        ):
            raise ProviderError(
                "A cancellation-bearing request requires an adapter implementing generate_with_context."
            )
        self._require_request_lease_live(request)
        self.budget.reserve(request.prompt)
        if self.config.free_tier_only or self.config.require_verified_free_tier:
            try:
                self.free_tier_registry.require_current_free(self.config.provider_id, self.config.model_id)
            except (RuntimeError, ValueError) as exc:
                raise ProviderError(str(exc)) from exc
        request_attempt_id = None
        if self.telemetry_ledger is not None:
            try:
                if request.lease_claim is not None:
                    fenced_begin = getattr(
                        self.telemetry_ledger, "begin_request_fenced", None
                    )
                    if not callable(fenced_begin):
                        raise ProviderError(
                            "The provider journal cannot atomically fence request start to the active queue claim."
                        )
                    request_attempt_id = fenced_begin(
                        provider_id=self.config.provider_id,
                        model_id=self.config.model_id,
                        role=request.role,
                        task_id=request.task_id,
                        phase=request.phase,
                        lease_claim=request.lease_claim,
                    )
                else:
                    request_attempt_id = self.telemetry_ledger.begin_request(
                        provider_id=self.config.provider_id,
                        model_id=self.config.model_id,
                        role=request.role,
                        task_id=request.task_id,
                        phase=request.phase,
                    )
            except (ProviderUsageLedgerError, ValueError) as exc:
                # No quota has been consumed yet and the network call has not started.
                raise ProviderError("Provider request start could not be durably recorded; network call was not started.") from exc

        # Journal the attempt before consuming either durable quota. If a later
        # preflight reservation fails, append not_sent so the journal is conclusive.
        if self.usage_ledger is not None:
            try:
                self.usage_ledger.reserve(self.config.provider_id, self.config.max_requests_per_day)
            except (RuntimeError, ValueError) as exc:
                if request_attempt_id is not None:
                    try:
                        self.telemetry_ledger.finish_request(request_attempt_id, "not_sent")
                    except (ProviderUsageLedgerError, ValueError) as journal_exc:
                        raise ProviderError("Daily request quota failed and its not-sent outcome could not be journaled; reconcile manually.") from journal_exc
                raise ProviderError("Persistent daily provider quota could not be reserved.") from exc

        token_reservation = None
        if self.token_usage_ledger is not None and self.config.max_tokens_per_day is not None:
            try:
                token_reservation = self.token_usage_ledger.reserve(
                    self.config.provider_id, self.config.model_id,
                    self.config.max_tokens_per_day, self.config.max_tokens_per_request,
                    attempt_id=request_attempt_id,
                )
            except (RuntimeError, ValueError) as exc:
                if request_attempt_id is not None:
                    try:
                        self.telemetry_ledger.finish_request(request_attempt_id, "not_sent")
                    except (ProviderUsageLedgerError, ValueError) as journal_exc:
                        raise ProviderError("Token budget reservation failed and its not-sent outcome could not be journaled; reconcile manually.") from journal_exc
                raise ProviderError("Persistent daily token budget could not be reserved.") from exc
        if token_reservation is not None:
            try:
                # The marker is committed before adapter invocation. Recovery may
                # release only reservations that never acquired this marker.
                self.token_usage_ledger.mark_dispatch_intent(token_reservation)
            except (RuntimeError, ValueError) as exc:
                try:
                    self.token_usage_ledger.release_not_dispatched(token_reservation)
                except (RuntimeError, ValueError):
                    # An uncertain marker commit must retain capacity.
                    pass
                if request_attempt_id is not None:
                    try:
                        # The journal write may commit even if its acknowledgement
                        # is lost. Always attempt the guarded release afterward; it
                        # succeeds only if the immutable terminal is actually visible.
                        self.telemetry_ledger.finish_request(request_attempt_id, "not_sent")
                    except (ProviderUsageLedgerError, ValueError, RuntimeError):
                        pass
                    try:
                        confirmed_release = getattr(
                            self.token_usage_ledger, "release_confirmed_not_sent", None
                        )
                        if callable(confirmed_release):
                            confirmed_release(token_reservation)
                    except (ProviderUsageLedgerError, ValueError, RuntimeError):
                        # Keep capacity reserved if evidence or release is uncertain.
                        pass
                raise ProviderError("Token dispatch intent could not be durably recorded; provider adapter was not invoked.") from exc
        execution = None
        try:
            # Recheck after durable dispatch intent and immediately before provider I/O.
            self._require_request_lease_live(request)
            if self.config.max_execution_seconds is not None or request.cancel_event is not None:
                execution = ProviderExecutionContext.start(
                    self.config.max_execution_seconds, request.cancel_event
                )
                execution.raise_if_cancelled()
                raw_output = self.adapter.generate_with_context(request, execution)
                execution.raise_if_cancelled()
            else:
                raw_output = self.adapter.generate(request)
            # A late response from a superseded lease is never returned to the engine.
            self._require_request_lease_live(request)
        except Exception as exc:
            failure = exc if isinstance(exc, ProviderFailure) else ProviderFailure(
                f"Selected provider failed: {type(exc).__name__}",
                failure_class="unknown", request_outcome="ambiguous",
            )
            if token_reservation is not None:
                try:
                    self.token_usage_ledger.settle(token_reservation, None, None)
                except (RuntimeError, ValueError) as ledger_exc:
                    raise ProviderError("Token reservation could not be settled after provider failure; request remains available for manual reconciliation.") from ledger_exc
            if request_attempt_id is not None:
                try:
                    # This exception is raised after entering the adapter. Even
                    # an adapter's local "not_sent" classification is not sufficient
                    # for the pre-dispatch release proof; retain the reservation as
                    # unknown unless the adapter returned normally with exact usage.
                    terminal_event = (
                        "provider_rejected"
                        if failure.request_outcome == "rejected"
                        else "transport_error_unknown"
                    )
                    self.telemetry_ledger.finish_request(request_attempt_id, terminal_event)
                except (ProviderUsageLedgerError, ValueError) as ledger_exc:
                    raise ProviderError("Provider failure could not be journaled; reconcile manually.") from ledger_exc
            self._record_attempt(request, 0, "provider_error", type(exc).__name__)
            if isinstance(exc, ProviderFailure):
                raise
            raise failure from exc

        if isinstance(raw_output, AdapterResponse):
            output = raw_output.text
            input_tokens = raw_output.input_tokens
            output_tokens = raw_output.output_tokens
        elif isinstance(raw_output, str):
            output = raw_output
            input_tokens = output_tokens = None
        else:
            if token_reservation is not None:
                try:
                    self.token_usage_ledger.settle(token_reservation, None, None)
                except (RuntimeError, ValueError) as exc:
                    raise ProviderError("Token reservation could not be settled after invalid provider output; reconcile manually.") from exc
            if request_attempt_id is not None:
                try:
                    self.telemetry_ledger.finish_request(
                        request_attempt_id, "response_received"
                    )
                except (ProviderUsageLedgerError, ValueError) as exc:
                    raise ProviderError("Provider response arrived but its receipt could not be journaled; reconcile manually.") from exc
            self._record_attempt(request, 0, "output_rejected", "OutputTypeError")
            raise ProviderError("Provider output must be text or AdapterResponse.")

        if token_reservation is not None:
            try:
                token_state = self.token_usage_ledger.settle(token_reservation, input_tokens, output_tokens)
            except (RuntimeError, ValueError) as exc:
                raise ProviderError("Exact token usage could not be persisted; provider request remains available for manual reconciliation.") from exc
        if request_attempt_id is not None:
            try:
                self.telemetry_ledger.finish_request(
                    request_attempt_id, "response_received"
                )
            except (ProviderUsageLedgerError, ValueError) as exc:
                raise ProviderError("Provider response arrived but its receipt could not be journaled; reconcile manually.") from exc
        if token_reservation is not None:
            if token_state["unmetered_attempts"]:
                raise ProviderError("Provider omitted exact token counts; token-budgeted calls are paused.")
            if input_tokens + output_tokens > self.config.max_tokens_per_request:
                raise ProviderError("Provider exceeded the configured per-request token reservation.")
            if token_state["total_tokens"] > self.config.max_tokens_per_day:
                raise ProviderError("Daily token budget was exceeded by this completed request; further calls are blocked.")
        try:
            self.budget.record_output(output)
        except ProviderError:
            self._record_attempt(request, len(output), "output_rejected",
                                 "OutputBudgetError", input_tokens, output_tokens)
            raise
        self._record_attempt(request, len(output), "success", None,
                             input_tokens, output_tokens)
        return GenerationResult(
            provider_id=self.config.provider_id,
            model_id=self.config.model_id,
            text=output,
            input_chars=len(request.prompt),
            output_chars=len(output),
            input_tokens=input_tokens,
            output_tokens=output_tokens,
        )
