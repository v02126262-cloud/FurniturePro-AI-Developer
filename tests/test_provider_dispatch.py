"""Tests for fail-closed provider dispatch preparation."""
from __future__ import annotations

from pathlib import Path
import tempfile
import unittest

from orchestrator.provider_dispatch import (
    ProviderDispatchPreparationError,
    commit_provider_dispatch,
)
from orchestrator.provider_invocation_journal import SQLiteProviderInvocationJournal
from orchestrator.provider_request_revision import compute_request_revision
from orchestrator.providers import GenerationRequest
from orchestrator.task_queue import LeaseClaim


class ProviderDispatchPreparationTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.path = Path(self.temp.name) / "invocations.sqlite3"
        self.journal = SQLiteProviderInvocationJournal(self.path)
        self.claim = LeaseClaim(
            task_id="task-001", worker_id="worker-01", lease_generation=9,
            lease_until="2026-12-28T23:59:00+00:00",
        )

    def tearDown(self):
        self.journal.close()
        self.temp.cleanup()

    def request(self, **overrides):
        fields = {
            "execution_id": "execution-001",
            "task_id": "task-001",
            "phase": "intake",
            "role": "technical_lead",
            "provider_id": "openrouter",
            "model_id": "fixture-model:free",
            "prompt": "Review the task safely.",
            "max_output_chars": 8000,
        }
        fields.update(overrides)
        revision = compute_request_revision(**fields)
        return GenerationRequest(
            role=fields["role"],
            prompt=fields["prompt"],
            task_id=fields["task_id"],
            phase=fields["phase"],
            lease_claim=self.claim,
            execution_id=fields["execution_id"],
            request_revision=revision,
        )

    def commit(self, request=None, attempt_id="attempt-001"):
        return commit_provider_dispatch(
            request or self.request(),
            attempt_id=attempt_id,
            provider_id="openrouter",
            model_id="fixture-model:free",
            max_output_chars=8000,
            journal=self.journal,
        )

    def test_commits_exact_fenced_envelope_before_child_start(self):
        envelope = self.commit()
        self.assertEqual(envelope.lease_generation, 9)
        self.assertEqual(envelope.worker_id, "worker-01")
        self.assertEqual(envelope.request_revision, self.request().request_revision)
        dispatch = self.journal.get_dispatch("attempt-001")
        self.assertEqual(dispatch["request_digest"], envelope.request_digest)
        self.assertEqual(
            [event["event_type"] for event in self.journal.list_events("attempt-001")],
            ["dispatch_committed"],
        )

    def test_missing_claim_fails_before_any_dispatch_record(self):
        request = self.request()
        request = GenerationRequest(
            role=request.role, prompt=request.prompt, task_id=request.task_id,
            phase=request.phase, execution_id=request.execution_id,
            request_revision=request.request_revision,
        )
        with self.assertRaises(ProviderDispatchPreparationError):
            self.commit(request)
        self.assertIsNone(self.journal.get_dispatch("attempt-001"))

    def test_missing_execution_identity_fails_before_any_dispatch_record(self):
        request = GenerationRequest(
            role="technical_lead", prompt="Review safely.", task_id="task-001",
            phase="intake", lease_claim=self.claim,
        )
        with self.assertRaises(ProviderDispatchPreparationError):
            self.commit(request)
        self.assertIsNone(self.journal.get_dispatch("attempt-001"))

    def test_semantic_revision_mismatch_fails_before_any_dispatch_record(self):
        request = self.request()
        tampered = GenerationRequest(
            role=request.role, prompt=request.prompt + " changed",
            task_id=request.task_id, phase=request.phase,
            lease_claim=self.claim, execution_id=request.execution_id,
            request_revision=request.request_revision,
        )
        with self.assertRaises(ProviderDispatchPreparationError):
            self.commit(tampered)
        self.assertIsNone(self.journal.get_dispatch("attempt-001"))

    def test_duplicate_attempt_cannot_be_rebound_to_another_lease(self):
        self.commit()
        other_claim = LeaseClaim(
            task_id="task-001", worker_id="worker-02", lease_generation=10,
            lease_until="2026-12-28T23:59:00+00:00",
        )
        request = self.request()
        other = GenerationRequest(
            role=request.role, prompt=request.prompt, task_id=request.task_id,
            phase=request.phase, lease_claim=other_claim,
            execution_id=request.execution_id, request_revision=request.request_revision,
        )
        with self.assertRaises(ProviderDispatchPreparationError):
            self.commit(other)
        self.assertEqual(self.journal.get_dispatch("attempt-001")["worker_id"], "worker-01")


if __name__ == "__main__":
    unittest.main()
