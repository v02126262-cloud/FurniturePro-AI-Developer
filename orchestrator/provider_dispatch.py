"""Fail-closed preparation and durable commit for isolated provider dispatch."""
from __future__ import annotations

from .provider_invocation_envelope import ProviderInvocationRequest
from .provider_invocation_journal import (
    ProviderInvocationJournalError,
    SQLiteProviderInvocationJournal,
)
from .provider_request_revision import compute_request_revision
from .providers import GenerationRequest


class ProviderDispatchPreparationError(RuntimeError):
    """The request cannot be bound to a durable, fenced dispatch identity."""


def commit_provider_dispatch(
    request: GenerationRequest,
    *,
    attempt_id: str,
    provider_id: str,
    model_id: str,
    max_output_chars: int,
    journal: SQLiteProviderInvocationJournal,
) -> ProviderInvocationRequest:
    """Commit and read back one dispatch before a caller is allowed to spawn.

    This function intentionally does not launch a child. Callers must invoke it
    first, then pass the returned immutable envelope to the process client.
    """
    if not isinstance(request, GenerationRequest):
        raise ProviderDispatchPreparationError("A GenerationRequest is required.")
    if not isinstance(journal, SQLiteProviderInvocationJournal):
        raise ProviderDispatchPreparationError("A durable SQLite invocation journal is required.")
    claim = request.lease_claim
    task_id = getattr(claim, "task_id", None)
    worker_id = getattr(claim, "worker_id", None)
    generation = getattr(claim, "lease_generation", None)
    if (
        not isinstance(task_id, str) or task_id != request.task_id
        or not isinstance(worker_id, str) or not worker_id.strip()
        or not isinstance(generation, int) or isinstance(generation, bool) or generation < 1
    ):
        raise ProviderDispatchPreparationError(
            "The original generation-bearing lease claim is required for isolated dispatch."
        )
    if (
        not isinstance(request.execution_id, str) or not request.execution_id
        or not isinstance(request.request_revision, str) or not request.request_revision
        or not isinstance(request.phase, str) or not request.phase
        or not isinstance(request.task_id, str) or not request.task_id
    ):
        raise ProviderDispatchPreparationError(
            "Persisted execution identity and canonical request revision are required."
        )
    try:
        expected_revision = compute_request_revision(
            execution_id=request.execution_id,
            task_id=request.task_id,
            phase=request.phase,
            role=request.role,
            provider_id=provider_id,
            model_id=model_id,
            prompt=request.prompt,
            max_output_chars=max_output_chars,
        )
        if expected_revision != request.request_revision:
            raise ProviderDispatchPreparationError(
                "Provider request revision does not match the semantic request."
            )
        envelope = ProviderInvocationRequest(
            task_id=request.task_id,
            worker_id=worker_id,
            lease_generation=generation,
            attempt_id=attempt_id,
            phase=request.phase,
            request_revision=request.request_revision,
            execution_id=request.execution_id,
            provider_id=provider_id,
            model_id=model_id,
            role=request.role,
            prompt=request.prompt,
            max_output_chars=max_output_chars,
        )
        committed = journal.commit_dispatch(
            attempt_id=attempt_id,
            task_id=envelope.task_id,
            worker_id=envelope.worker_id,
            lease_generation=envelope.lease_generation,
            execution_id=envelope.execution_id,
            request_revision=envelope.request_revision,
            phase=envelope.phase,
            provider_id=envelope.provider_id,
            model_id=envelope.model_id,
            role=envelope.role,
            request_digest=envelope.request_digest,
        )
        expected = {
            "attempt_id": envelope.attempt_id,
            "task_id": envelope.task_id,
            "worker_id": envelope.worker_id,
            "lease_generation": envelope.lease_generation,
            "execution_id": envelope.execution_id,
            "request_revision": envelope.request_revision,
            "phase": envelope.phase,
            "provider_id": envelope.provider_id,
            "model_id": envelope.model_id,
            "role": envelope.role,
            "request_digest": envelope.request_digest,
        }
        if any(committed.get(key) != value for key, value in expected.items()):
            raise ProviderDispatchPreparationError(
                "Durable dispatch read-back does not match the request envelope."
            )
        return envelope
    except ProviderDispatchPreparationError:
        raise
    except (ValueError, ProviderInvocationJournalError) as exc:
        raise ProviderDispatchPreparationError(
            "Provider dispatch identity could not be durably committed."
        ) from exc
