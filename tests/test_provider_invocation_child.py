from __future__ import annotations

import unittest

from orchestrator.provider_invocation_child import (
    ProviderAdapterResponse,
    execute_provider_invocation,
)
from orchestrator.provider_invocation_envelope import (
    ProviderEnvelopeError,
    ProviderInvocationRequest,
    ProviderInvocationResult,
)


def make_request() -> ProviderInvocationRequest:
    return ProviderInvocationRequest(
        task_id="task-1",
        worker_id="worker-1",
        lease_generation=7,
        attempt_id="attempt-1",
        phase="implementation",
        request_revision="revision-3",
        execution_id="execution-9",
        provider_id="provider-a",
        model_id="model-a",
        role="engineer",
        prompt="bounded provider request",
        max_output_chars=64,
    )


class ProviderInvocationChildTests(unittest.TestCase):
    def test_success_invokes_adapter_once_and_returns_bound_result(self) -> None:
        request = make_request()
        calls = []

        def adapter(received):
            calls.append(received)
            return ProviderAdapterResponse("bounded answer", 11, 7)

        raw = execute_provider_invocation(request.to_json(), adapter=adapter)
        result = ProviderInvocationResult.from_json(raw)
        result.validate_for(request)

        self.assertEqual(calls, [request])
        self.assertEqual(result.outcome, "success")
        self.assertEqual(result.text, "bounded answer")
        self.assertEqual((result.input_tokens, result.output_tokens), (11, 7))

    def test_adapter_exception_is_unknown_and_never_retried(self) -> None:
        request = make_request()
        calls = []

        def adapter(_request):
            calls.append("called")
            raise RuntimeError("sensitive provider diagnostic")

        raw = execute_provider_invocation(request.to_json(), adapter=adapter)
        result = ProviderInvocationResult.from_json(raw)
        result.validate_for(request)

        self.assertEqual(calls, ["called"])
        self.assertEqual(result.outcome, "unknown")
        self.assertEqual(result.error_code, "PROVIDER_OUTCOME_UNKNOWN")
        self.assertIsNone(result.text)
        self.assertNotIn("sensitive provider diagnostic", raw)

    def test_invalid_adapter_return_is_unknown(self) -> None:
        request = make_request()
        raw = execute_provider_invocation(request.to_json(), adapter=lambda _request: object())
        result = ProviderInvocationResult.from_json(raw)
        result.validate_for(request)
        self.assertEqual(result.outcome, "unknown")
        self.assertEqual(result.error_code, "PROVIDER_RESULT_INVALID")

    def test_oversized_provider_output_returns_terminal_failure_envelope(self) -> None:
        request = make_request()
        calls = []
        raw = execute_provider_invocation(
            request.to_json(),
            adapter=lambda received: calls.append(received) or "x" * 65,
        )
        result = ProviderInvocationResult.from_json(raw)
        result.validate_for(request)
        self.assertEqual(calls, [request])
        self.assertEqual(result.outcome, "failure")
        self.assertEqual(result.error_code, "OUTPUT_LIMIT_EXCEEDED")
        self.assertIsNone(result.text)

    def test_invalid_usage_metadata_returns_unknown_without_retry(self) -> None:
        request = make_request()
        calls = []
        raw = execute_provider_invocation(
            request.to_json(),
            adapter=lambda received: calls.append(received)
            or ProviderAdapterResponse("valid", True, 2),
        )
        result = ProviderInvocationResult.from_json(raw)
        result.validate_for(request)
        self.assertEqual(calls, [request])
        self.assertEqual(result.outcome, "unknown")
        self.assertEqual(result.error_code, "PROVIDER_RESULT_INVALID")

    def test_malformed_request_is_rejected_before_adapter_invocation(self) -> None:
        called = []
        with self.assertRaises(ProviderEnvelopeError):
            execute_provider_invocation("{", adapter=lambda _request: called.append(True))
        self.assertEqual(called, [])

    def test_missing_adapter_is_rejected(self) -> None:
        with self.assertRaises(TypeError):
            execute_provider_invocation(make_request().to_json(), adapter=None)


if __name__ == "__main__":
    unittest.main()
