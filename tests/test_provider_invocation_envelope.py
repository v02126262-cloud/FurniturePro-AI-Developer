from __future__ import annotations

import json
import unittest

from orchestrator.provider_invocation_envelope import (
    ProviderEnvelopeError,
    ProviderInvocationRequest,
    ProviderInvocationResult,
)


def request() -> ProviderInvocationRequest:
    return ProviderInvocationRequest(
        task_id="task-1", worker_id="worker-1", lease_generation=7,
        attempt_id="attempt-1", phase="implementation", request_revision="rev-3",
        execution_id="exec-9", provider_id="provider-a", model_id="model-a",
        role="engineer", prompt="inspect this bounded task", max_output_chars=128,
    )


class ProviderInvocationEnvelopeTests(unittest.TestCase):
    def test_request_round_trip_and_stable_digest(self) -> None:
        original = request()
        restored = ProviderInvocationRequest.from_json(original.to_json())
        self.assertEqual(restored, original)
        self.assertEqual(restored.request_digest, original.request_digest)

    def test_request_digest_rejects_tampering(self) -> None:
        payload = json.loads(request().to_json())
        payload["prompt"] = "tampered"
        with self.assertRaises(ProviderEnvelopeError):
            ProviderInvocationRequest.from_json(json.dumps(payload))

    def test_request_rejects_boolean_generation(self) -> None:
        with self.assertRaises(ProviderEnvelopeError):
            ProviderInvocationRequest(
                task_id="t", worker_id="w", lease_generation=True, attempt_id="a", phase="implementation", request_revision="rev-3", execution_id="exec-9",
                provider_id="p", model_id="m", role="r", prompt="p", max_output_chars=1,
            )

    def test_request_rejects_oversized_output_limit(self) -> None:
        with self.assertRaises(ProviderEnvelopeError):
            ProviderInvocationRequest(
                task_id="t", worker_id="w", lease_generation=1, attempt_id="a",
                phase="implementation", request_revision="rev-3", execution_id="exec-9",
                provider_id="p", model_id="m", role="r", prompt="p", max_output_chars=262145,
            )

    def test_success_result_round_trip_and_identity_validation(self) -> None:
        req = request()
        result = ProviderInvocationResult(
            task_id=req.task_id, worker_id=req.worker_id, lease_generation=req.lease_generation,
            phase=req.phase, request_revision=req.request_revision, execution_id=req.execution_id,
            attempt_id=req.attempt_id, request_digest=req.request_digest,
            outcome="success", text="bounded output", input_tokens=12, output_tokens=8,
        )
        restored = ProviderInvocationResult.from_json(result.to_json())
        restored.validate_for(req)
        self.assertEqual(restored, result)

    def test_result_rejects_stale_generation(self) -> None:
        req = request()
        result = ProviderInvocationResult(
            task_id=req.task_id, worker_id=req.worker_id, lease_generation=req.lease_generation - 1,
            phase=req.phase, request_revision=req.request_revision, execution_id=req.execution_id,
            attempt_id=req.attempt_id, request_digest=req.request_digest,
            outcome="success", text="output",
        )
        with self.assertRaises(ProviderEnvelopeError):
            result.validate_for(req)

    def test_result_rejects_wrong_execution_or_request_revision(self) -> None:
        req = request()
        result = ProviderInvocationResult(
            task_id=req.task_id, worker_id=req.worker_id, lease_generation=req.lease_generation,
            phase=req.phase, request_revision="rev-4", execution_id=req.execution_id,
            attempt_id=req.attempt_id, phase=req.phase, request_revision=req.request_revision,
            execution_id=req.execution_id, request_digest=req.request_digest, outcome="unknown",
        )
        with self.assertRaises(ProviderEnvelopeError):
            result.validate_for(req)

    def test_result_rejects_wrong_attempt(self) -> None:
        req = request()
        result = ProviderInvocationResult(
            task_id=req.task_id, worker_id=req.worker_id, lease_generation=req.lease_generation,
            attempt_id="other-attempt", phase=req.phase, request_revision=req.request_revision,
            execution_id=req.execution_id, request_digest=req.request_digest, outcome="unknown",
        )
        with self.assertRaises(ProviderEnvelopeError):
            result.validate_for(req)

    def test_unknown_outcome_cannot_claim_response_text(self) -> None:
        req = request()
        with self.assertRaises(ProviderEnvelopeError):
            ProviderInvocationResult(
                task_id=req.task_id, worker_id=req.worker_id, lease_generation=req.lease_generation,
                attempt_id=req.attempt_id, phase=req.phase, request_revision=req.request_revision,
                execution_id=req.execution_id, request_digest=req.request_digest,
                outcome="unknown", text="maybe sent",
            )

    def test_failure_error_code_is_sanitized(self) -> None:
        req = request()
        with self.assertRaises(ProviderEnvelopeError):
            ProviderInvocationResult(
                task_id=req.task_id, worker_id=req.worker_id, lease_generation=req.lease_generation,
                attempt_id=req.attempt_id, phase=req.phase, request_revision=req.request_revision,
                execution_id=req.execution_id, request_digest=req.request_digest,
                outcome="failure", error_code="provider timeout with secret",
            )

    def test_result_obeys_per_request_output_limit(self) -> None:
        req = request()
        result = ProviderInvocationResult(
            task_id=req.task_id, worker_id=req.worker_id, lease_generation=req.lease_generation,
            attempt_id=req.attempt_id, phase=req.phase, request_revision=req.request_revision,
            execution_id=req.execution_id, request_digest=req.request_digest,
            outcome="success", text="x" * 129,
        )
        with self.assertRaises(ProviderEnvelopeError):
            result.validate_for(req)

    def test_request_rejects_boolean_schema_version(self) -> None:
        payload = json.loads(request().to_json())
        payload["schema_version"] = True
        with self.assertRaises(ProviderEnvelopeError):
            ProviderInvocationRequest.from_json(json.dumps(payload))

    def test_result_rejects_boolean_schema_version(self) -> None:
        req = request()
        result = ProviderInvocationResult(
            task_id=req.task_id, worker_id=req.worker_id, lease_generation=req.lease_generation,
            attempt_id=req.attempt_id, request_digest=req.request_digest, outcome="unknown",
        )
        payload = json.loads(result.to_json())
        payload["schema_version"] = True
        with self.assertRaises(ProviderEnvelopeError):
            ProviderInvocationResult.from_json(json.dumps(payload))

    def test_parser_rejects_duplicate_keys(self) -> None:
        with self.assertRaises(ProviderEnvelopeError):
            ProviderInvocationRequest.from_json('{"schema_version":2,"schema_version":1}')

    def test_parser_rejects_invalid_unicode_scalar(self) -> None:
        payload = json.loads(request().to_json())
        payload["prompt"] = "\\ud800"
        with self.assertRaises(ProviderEnvelopeError):
            ProviderInvocationRequest.from_json(json.dumps(payload))


if __name__ == "__main__":
    unittest.main()
