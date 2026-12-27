from __future__ import annotations

from types import SimpleNamespace

import pytest

from orchestrator.providers import GenerationRequest


class _LeaseContext:
    def __init__(self, claim):
        self.current_claim = claim
        self.checked = False

    def require_live(self):
        self.checked = True


def _claim(task_id="task-1", worker_id="worker-1", generation=7):
    return SimpleNamespace(
        task_id=task_id,
        worker_id=worker_id,
        lease_generation=generation,
    )


def test_generation_request_accepts_matching_live_lease_context():
    claim = _claim()
    context = _LeaseContext(claim)

    request = GenerationRequest(
        "engineer",
        "bounded prompt",
        task_id="task-1",
        phase="implementation",
        lease_claim=claim,
        lease_context=context,
    )

    assert request.lease_context is context
    assert request.lease_context.current_claim is claim


def test_generation_request_rejects_lease_context_for_another_task():
    context = _LeaseContext(_claim(task_id="other-task"))

    with pytest.raises(ValueError, match="exact task_id"):
        GenerationRequest(
            "engineer",
            "bounded prompt",
            task_id="task-1",
            phase="implementation",
            lease_context=context,
        )


def test_generation_request_rejects_lease_context_with_different_generation():
    original = _claim(generation=7)
    context = _LeaseContext(_claim(generation=8))

    with pytest.raises(ValueError, match="exact lease_claim generation"):
        GenerationRequest(
            "engineer",
            "bounded prompt",
            task_id="task-1",
            phase="implementation",
            lease_claim=original,
            lease_context=context,
        )


def test_generation_request_requires_live_check_interface():
    context = SimpleNamespace(current_claim=_claim())

    with pytest.raises(ValueError, match="require_live"):
        GenerationRequest(
            "engineer",
            "bounded prompt",
            task_id="task-1",
            phase="implementation",
            lease_context=context,
        )


def test_legacy_generation_request_without_lease_context_remains_valid():
    request = GenerationRequest(
        "engineer",
        "bounded prompt",
        task_id="task-1",
        phase="implementation",
    )

    assert request.lease_context is None
