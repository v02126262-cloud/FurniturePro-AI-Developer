"""Parent-owned, one-shot provider invocation over a fenced PostgreSQL lease.

This service is an opt-in orchestration primitive. It does not claim tasks,
advance workflow phases, mutate queue state, or retry provider calls.
"""
from __future__ import annotations

from dataclasses import dataclass
import hashlib
import json
from typing import Any, Callable

from .provider_invocation_client import (
    ProviderInvocationLaunchError,
    launch_provider_invocation,
)
from .provider_invocation_envelope import (
    ProviderInvocationRequest,
    ProviderInvocationResult,
)
from .process_supervisor import ProcessCancelled


class ParentOwnedProviderInvocationError(RuntimeError):
    """The parent cannot safely continue a provider invocation."""


class ProviderInvocationAmbiguousError(ParentOwnedProviderInvocationError):
    """Dispatch may have happened; the attempt must not be automatically replayed."""


class ProviderInvocationLeaseLost(ParentOwnedProviderInvocationError):
    """The provider outcome is durable, but the parent no longer owns the task lease."""


@dataclass(frozen=True, slots=True)
class ParentOwnedProviderOutcome:
    attempt_id: str
    outcome: str
    text: str | None
    input_tokens: int | None
    output_tokens: int | None
    error_code: str | None


def provider_attempt_id_for(
    *, task_id: str, worker_id: str, lease_generation: int,
    phase: str, request_revision: str, execution_id: str,
) -> str:
    """Return a stable opaque attempt ID for one exact execution identity."""
    identity = {
        "task_id": task_id,
        "worker_id": worker_id,
        "lease_generation": lease_generation,
        "phase": phase,
        "request_revision": request_revision,
        "execution_id": execution_id,
    }
    if (
        any(not isinstance(value, str) or not value.strip()
            for key, value in identity.items() if key != "lease_generation")
        or isinstance(lease_generation, bool)
        or not isinstance(lease_generation, int)
        or lease_generation < 1
    ):
        raise ValueError("A complete positive generation-fenced execution identity is required.")
    canonical = json.dumps(identity, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return "pa-" + hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:32]


class ParentOwnedProviderInvocationService:
    """Reserve, dispatch once, durably finalize, then recheck parent lease.

    The caller must construct the request from trusted, already-approved task
    state. The request's attempt ID must equal provider_attempt_id_for(...).
    A dispatch marker is committed before the child is launched. Any transport
    exception after that marker is finalized as unknown when possible and is
    never retried here.
    """

    def __init__(
        self,
        coordinator: Any,
        *,
        launcher: Callable[..., Any] = launch_provider_invocation,
    ) -> None:
        required = (
            "prepare_attempt", "mark_dispatch_intent",
            "finalize_attempt", "recover_pre_dispatch_attempt",
        )
        if any(not callable(getattr(coordinator, name, None)) for name in required):
            raise TypeError("A trusted PostgreSQL provider-attempt coordinator is required.")
        if not callable(launcher):
            raise TypeError("A trusted provider child launcher is required.")
        self.coordinator = coordinator
        self.launcher = launcher

    @staticmethod
    def _matches_attempt(record: Any, request: ProviderInvocationRequest, state: str) -> bool:
        return (
            getattr(record, "state", None) == state
            and getattr(record, "attempt_id", None) == request.attempt_id
            and getattr(record, "task_id", None) == request.task_id
            and getattr(record, "worker_id", None) == request.worker_id
            and getattr(record, "lease_generation", None) == request.lease_generation
            and getattr(record, "provider_id", None) == request.provider_id
            and getattr(record, "model_id", None) == request.model_id
        )

    @staticmethod
    def _require_live(lease: Any, request: ProviderInvocationRequest) -> None:
        require_live = getattr(lease, "require_live", None)
        if not callable(require_live):
            raise ParentOwnedProviderInvocationError("A live parent-owned task lease is required.")
        try:
            claim = require_live()
            if claim is None:
                claim = getattr(lease, "current_claim", None)
            if (
                getattr(claim, "task_id", None) != request.task_id
                or getattr(claim, "worker_id", None) != request.worker_id
                or getattr(claim, "lease_generation", None) != request.lease_generation
            ):
                raise ParentOwnedProviderInvocationError(
                    "The parent lease identity does not match the provider request."
                )
        except ParentOwnedProviderInvocationError:
            raise
        except Exception as exc:
            raise ParentOwnedProviderInvocationError(
                "The parent no longer has a verified live task lease."
            ) from exc

    def invoke(
        self,
        request: ProviderInvocationRequest,
        api_key: str,
        *,
        cwd: str,
        lease: Any,
        daily_limit: int,
        token_daily_limit: int | None = None,
        max_tokens_per_request: int | None = None,
    ) -> ParentOwnedProviderOutcome:
        if not isinstance(request, ProviderInvocationRequest):
            raise TypeError("request must be a ProviderInvocationRequest.")
        expected_attempt_id = provider_attempt_id_for(
            task_id=request.task_id,
            worker_id=request.worker_id,
            lease_generation=request.lease_generation,
            phase=request.phase,
            request_revision=request.request_revision,
            execution_id=request.execution_id,
        )
        if request.attempt_id != expected_attempt_id:
            raise ParentOwnedProviderInvocationError(
                "Provider request attempt ID is not bound to its execution identity."
            )

        if request.provider_id != "openrouter" or not request.model_id.endswith(":free"):
            raise ParentOwnedProviderInvocationError(
                "Request is outside the trusted OpenRouter free profile."
            )
        try:
            key_size = len(api_key.encode("utf-8", errors="strict")) if isinstance(api_key, str) else 0
        except UnicodeEncodeError:
            raise ParentOwnedProviderInvocationError("Provider credential is invalid.") from None
        if (
            not isinstance(api_key, str) or not api_key.strip() or key_size > 8192
            or any(ch in api_key for ch in "\r\n\x00")
        ):
            raise ParentOwnedProviderInvocationError("Provider credential is invalid.")

        self._require_live(lease, request)
        try:
            prepared = self.coordinator.prepare_attempt(
                attempt_id=request.attempt_id,
                task_id=request.task_id,
                worker_id=request.worker_id,
                lease_generation=request.lease_generation,
                provider_id=request.provider_id,
                model_id=request.model_id,
                role=request.role,
                phase=request.phase,
                request_digest=request.request_digest,
                daily_limit=daily_limit,
                token_daily_limit=token_daily_limit,
                max_tokens_per_request=max_tokens_per_request,
                require_verified_free_tier=True,
            )
        except Exception as exc:
            raise ParentOwnedProviderInvocationError(
                "The durable provider attempt could not be prepared; no child was launched."
            ) from exc

        if not self._matches_attempt(prepared, request, "prepared"):
            raise ProviderInvocationAmbiguousError(
                "The durable attempt is not in the fresh prepared state; provider I/O was not repeated."
            )

        try:
            self._require_live(lease, request)
        except Exception as lease_error:
            try:
                self.coordinator.recover_pre_dispatch_attempt(request.attempt_id)
            except Exception as recovery_error:
                raise ProviderInvocationAmbiguousError(
                    "Lease was lost before dispatch and pre-dispatch recovery needs reconciliation."
                ) from recovery_error
            raise ParentOwnedProviderInvocationError(
                "Lease was lost before dispatch; the prepared attempt was closed as not_sent."
            ) from lease_error

        try:
            dispatched = self.coordinator.mark_dispatch_intent(request.attempt_id)
        except Exception as exc:
            # The transaction result may be uncertain. Never launch and never
            # attempt a second dispatch transition from this process.
            raise ProviderInvocationAmbiguousError(
                "Dispatch authorization could not be confirmed; do not replay this attempt."
            ) from exc
        if not self._matches_attempt(dispatched, request, "dispatch_intent"):
            raise ProviderInvocationAmbiguousError(
                "Dispatch authorization did not return the expected durable state."
            )

        def cancel_if_lease_lost() -> bool:
            try:
                self._require_live(lease, request)
                return False
            except Exception:
                return True

        try:
            launched = self.launcher(
                request, api_key, cwd=cwd, cancel_check=cancel_if_lease_lost,
            )
            result = getattr(launched, "result", None)
            if not isinstance(result, ProviderInvocationResult):
                raise ValueError("Provider child returned an invalid result object.")
            result.validate_for(request)
        except (ProcessCancelled, ProviderInvocationLaunchError, Exception) as exc:
            try:
                self.coordinator.finalize_attempt(request.attempt_id, "unknown")
            except Exception as finalize_error:
                raise ProviderInvocationAmbiguousError(
                    "Provider dispatch may have occurred and unknown-outcome finalization failed."
                ) from finalize_error
            raise ProviderInvocationAmbiguousError(
                "Provider dispatch may have occurred; the durable outcome is unknown and must not be retried."
            ) from exc

        if result.outcome == "unknown":
            terminal_outcome = "unknown"
        elif result.input_tokens is None or result.output_tokens is None:
            # A result without exact metering cannot be recorded as a metered
            # success/failure, and its text must not be passed downstream.
            terminal_outcome = "unknown"
        else:
            terminal_outcome = result.outcome

        try:
            finalized = self.coordinator.finalize_attempt(
                request.attempt_id,
                terminal_outcome,
                input_tokens=result.input_tokens if terminal_outcome in ("success", "failure") else None,
                output_tokens=result.output_tokens if terminal_outcome in ("success", "failure") else None,
            )
        except Exception as exc:
            raise ProviderInvocationAmbiguousError(
                "Provider result was received but durable finalization failed; manual reconciliation is required."
            ) from exc

        if not self._matches_attempt(finalized, request, terminal_outcome):
            raise ProviderInvocationAmbiguousError(
                "Durable provider finalization returned an unexpected terminal state."
            )
        if terminal_outcome == "unknown":
            raise ProviderInvocationAmbiguousError(
                "Provider outcome is unknown or lacks exact token usage; no continuation is permitted."
            )

        try:
            self._require_live(lease, request)
        except Exception as exc:
            raise ProviderInvocationLeaseLost(
                "Provider outcome was durably recorded, but the task lease was lost; suppressing continuation."
            ) from exc

        return ParentOwnedProviderOutcome(
            attempt_id=request.attempt_id,
            outcome=terminal_outcome,
            text=result.text if terminal_outcome == "success" else None,
            input_tokens=result.input_tokens,
            output_tokens=result.output_tokens,
            error_code=result.error_code,
        )
