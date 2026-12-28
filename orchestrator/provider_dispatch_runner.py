"""Journal-bound orchestration for one isolated provider invocation.

The caller supplies an authoritative lease validator. This module never retries:
ambiguous post-start outcomes are durably terminalized as unknown.
"""
from __future__ import annotations

from collections.abc import Callable
from .process_supervisor import ProcessCancelled
from .provider_dispatch import (
    ProviderDispatchPreparationError,
    commit_provider_dispatch,
)
from .provider_invocation_envelope import ProviderInvocationResult
from .provider_invocation_client import (
    ProviderInvocationRun,
    launch_provider_invocation,
)
from .provider_invocation_journal import SQLiteProviderInvocationJournal
from .providers import GenerationRequest


class ProviderDispatchExecutionError(RuntimeError):
    """The committed dispatch could not safely proceed to a provider result."""


def run_committed_provider_dispatch(
    request: GenerationRequest,
    *,
    attempt_id: str,
    provider_id: str,
    model_id: str,
    max_output_chars: int,
    journal: SQLiteProviderInvocationJournal,
    api_key: str,
    cwd: str,
    lease_is_current: Callable[[object], bool],
    cancel_check: Callable[[], bool] | None = None,
) -> ProviderInvocationRun:
    """Commit, revalidate the lease, launch once, and persist the final outcome.

    A false/failed lease validation leaves dispatch_committed unresolved and
    never creates a child. Once child_started is persisted, every exceptional
    or non-success result is treated as ambiguous; no retry is attempted.
    """
    if not callable(lease_is_current):
        raise ProviderDispatchPreparationError("An authoritative lease validator is required.")

    envelope = commit_provider_dispatch(
        request,
        attempt_id=attempt_id,
        provider_id=provider_id,
        model_id=model_id,
        max_output_chars=max_output_chars,
        journal=journal,
    )
    claim = request.lease_claim
    try:
        current = lease_is_current(claim)
    except Exception as exc:
        raise ProviderDispatchExecutionError(
            "Lease could not be revalidated; dispatch remains unresolved and was not launched."
        ) from exc
    if current is not True:
        raise ProviderDispatchExecutionError(
            "Lease is no longer current; dispatch remains unresolved and was not launched."
        )

    child_started = False

    def record_child_started() -> None:
        nonlocal child_started
        journal.record_event(attempt_id, "child_started")
        child_started = True

    try:
        run = launch_provider_invocation(
            envelope,
            api_key,
            cwd=cwd,
            cancel_check=cancel_check,
            on_started=record_child_started,
        )
    except ProcessCancelled:
        if child_started:
            journal.record_event(attempt_id, "cancelled_unknown")
        raise
    except Exception as exc:
        if child_started:
            journal.record_event(attempt_id, "transport_error_unknown")
        raise ProviderDispatchExecutionError(
            "Provider child did not produce a trusted result; automatic retry is forbidden."
        ) from exc

    if not isinstance(run, ProviderInvocationRun) or not isinstance(run.result, ProviderInvocationResult):
        if child_started:
            journal.record_event(attempt_id, "transport_error_unknown")
        raise ProviderDispatchExecutionError("Provider launcher returned an invalid run object.")
    try:
        run.result.validate_for(envelope)
    except (TypeError, ValueError) as exc:
        journal.record_event(attempt_id, "transport_error_unknown")
        raise ProviderDispatchExecutionError("Provider result identity failed parent-side validation.") from exc
    if not child_started:
        raise ProviderDispatchExecutionError(
            "Provider launcher returned without confirming child startup; dispatch remains unresolved."
        )

    terminal = "response_received" if run.result.outcome == "success" else "transport_error_unknown"
    journal.record_event(attempt_id, terminal)
    return run
