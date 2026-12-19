"""Provider-neutral model adapter contracts and hard usage budgets.

The provider-neutral gateway has no vendor dependency. Network adapters are opt-in,
read credentials from environment variables, and never retry or switch providers.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Protocol

from .quota_ledger import DailyQuotaExceeded, DailyUsageLedger
from .provider_usage import SQLiteProviderUsageLedger, ProviderUsageLedgerError
from .token_quota import DailyTokenUsageLedger, DailyTokenBudgetExceeded, TokenUsageUnavailable
from .free_tier_registry import SQLiteFreeTierRegistry, FreeTierVerificationError


class ProviderError(RuntimeError):
    """Raised when an explicitly selected provider cannot serve a request."""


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


@dataclass(frozen=True)
class GenerationRequest:
    role: str
    prompt: str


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
        usage_ledger: DailyUsageLedger | None = None,
        telemetry_ledger: SQLiteProviderUsageLedger | None = None,
        token_usage_ledger: DailyTokenUsageLedger | None = None,
        free_tier_registry: SQLiteFreeTierRegistry | None = None,
    ) -> None:
        if adapter.provider_id != config.provider_id or adapter.model_id != config.model_id:
            raise ProviderError("Adapter identity does not match explicit provider configuration.")
        if (config.free_tier_only or config.require_verified_free_tier) and not isinstance(free_tier_registry, SQLiteFreeTierRegistry):
            raise ProviderError("An SQLiteFreeTierRegistry is required for verified free-tier mode.")
        if free_tier_registry is not None and not isinstance(free_tier_registry, SQLiteFreeTierRegistry):
            raise ProviderError("free_tier_registry must be an SQLiteFreeTierRegistry.")
        self.free_tier_registry = free_tier_registry
        self.config = config
        self.adapter = adapter
        self.budget = UsageBudget(config)
        self.usage_ledger = usage_ledger
        if config.max_tokens_per_day is not None and not isinstance(token_usage_ledger, DailyTokenUsageLedger):
            raise ProviderError("A DailyTokenUsageLedger is required when max_tokens_per_day is configured.")
        if token_usage_ledger is not None and not isinstance(token_usage_ledger, DailyTokenUsageLedger):
            raise ProviderError("token_usage_ledger must be a DailyTokenUsageLedger.")
        self.token_usage_ledger = token_usage_ledger
        if token_usage_ledger is not None and config.max_tokens_per_day is not None:
            try:
                token_usage_ledger.configure_limit(config.provider_id, config.model_id, config.max_tokens_per_day)
            except (RuntimeError, ValueError) as exc:
                raise ProviderError("Daily token budget policy could not be persisted.") from exc
        if telemetry_ledger is not None and not isinstance(telemetry_ledger, SQLiteProviderUsageLedger):
            raise ProviderError("telemetry_ledger must be an SQLiteProviderUsageLedger.")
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
        except (ProviderUsageLedgerError, ValueError) as exc:
            raise ProviderError("Provider usage telemetry could not be persisted.") from exc

    def generate(self, request: GenerationRequest) -> GenerationResult:
        if not isinstance(request, GenerationRequest):
            raise ProviderError("A GenerationRequest is required.")
        if not isinstance(request.role, str) or not request.role.strip():
            raise ProviderError("Request role must be non-empty text.")
        self.budget.reserve(request.prompt)
        if self.config.free_tier_only or self.config.require_verified_free_tier:
            try:
                self.free_tier_registry.require_current_free(self.config.provider_id, self.config.model_id)
            except FreeTierVerificationError as exc:
                raise ProviderError(str(exc)) from exc
        if self.usage_ledger is not None:
            try:
                self.usage_ledger.reserve(self.config.provider_id, self.config.max_requests_per_day)
            except DailyQuotaExceeded as exc:
                raise ProviderError("Persistent daily provider request limit reached.") from exc
            except (RuntimeError, ValueError) as exc:
                raise ProviderError("Persistent daily provider quota could not be reserved.") from exc
        token_reservation = None
        if self.token_usage_ledger is not None and self.config.max_tokens_per_day is not None:
            try:
                token_reservation = self.token_usage_ledger.reserve(
                    self.config.provider_id, self.config.model_id,
                    self.config.max_tokens_per_day, self.config.max_tokens_per_request,
                )
            except (DailyTokenBudgetExceeded, TokenUsageUnavailable) as exc:
                raise ProviderError(str(exc)) from exc
            except (RuntimeError, ValueError) as exc:
                raise ProviderError("Persistent daily token budget could not be reserved.") from exc
        request_attempt_id = None
        if self.telemetry_ledger is not None:
            try:
                request_attempt_id = self.telemetry_ledger.begin_request(
                    provider_id=self.config.provider_id,
                    model_id=self.config.model_id,
                    role=request.role,
                )
            except (ProviderUsageLedgerError, ValueError) as exc:
                raise ProviderError("Provider request start could not be durably recorded; network call was not started.") from exc
        try:
            raw_output = self.adapter.generate(request)
        except Exception as exc:
            if request_attempt_id is not None:
                try:
                    self.telemetry_ledger.finish_request(
                        request_attempt_id, "transport_error_unknown"
                    )
                except (ProviderUsageLedgerError, ValueError) as ledger_exc:
                    raise ProviderError("Ambiguous provider failure could not be journaled; reconcile manually.") from ledger_exc
            if token_reservation is not None:
                try:
                    self.token_usage_ledger.settle(token_reservation, None, None)
                except (RuntimeError, ValueError) as ledger_exc:
                    raise ProviderError("Token reservation could not be settled after provider failure.") from ledger_exc
            self._record_attempt(request, 0, "provider_error", type(exc).__name__)
            raise ProviderError(f"Selected provider failed: {type(exc).__name__}") from exc

        if request_attempt_id is not None:
            try:
                self.telemetry_ledger.finish_request(
                    request_attempt_id, "response_received"
                )
            except (ProviderUsageLedgerError, ValueError) as exc:
                raise ProviderError("Provider response arrived but its receipt could not be journaled; reconcile manually.") from exc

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
                    raise ProviderError("Token reservation could not be settled after invalid provider output.") from exc
            self._record_attempt(request, 0, "output_rejected", "OutputTypeError")
            raise ProviderError("Provider output must be text or AdapterResponse.")

        if token_reservation is not None:
            try:
                token_state = self.token_usage_ledger.settle(token_reservation, input_tokens, output_tokens)
            except (RuntimeError, ValueError) as exc:
                raise ProviderError("Exact token usage could not be persisted; further token-budgeted calls are unsafe.") from exc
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
