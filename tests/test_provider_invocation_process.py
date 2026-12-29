from __future__ import annotations

from io import BytesIO
import struct
import unittest

from orchestrator.provider_invocation_child import ProviderAdapterResponse
from orchestrator.provider_invocation_envelope import (
    ProviderInvocationRequest,
    ProviderInvocationResult,
)
from orchestrator.provider_invocation_process import (
    MAX_PROVIDER_IPC_FRAME_BYTES,
    ProviderInvocationProcessError,
    read_provider_frame,
    serve_provider_invocation_once,
)


def make_request() -> ProviderInvocationRequest:
    return ProviderInvocationRequest(
        task_id="task-1",
        worker_id="worker-1",
        lease_generation=3,
        attempt_id="attempt-4",
        phase="implementation",
        request_revision="revision-2",
        execution_id="execution-5",
        provider_id="openrouter",
        model_id="openai/gpt-oss-120b:free",
        role="engineer",
        prompt="bounded prompt",
        max_output_chars=128,
    )


def frame(payload: bytes) -> bytes:
    return struct.pack("!I", len(payload)) + payload


class ProviderInvocationProcessTests(unittest.TestCase):
    def test_one_request_invokes_one_adapter_and_returns_identity_bound_frame(self):
        request = make_request()
        calls = []
        adapter = lambda received: calls.append(received) or ProviderAdapterResponse("answer", 4, 2)
        output = BytesIO()

        serve_provider_invocation_once(
            BytesIO(frame(request.to_json().encode("utf-8"))),
            output,
            adapter_factory=lambda received: adapter,
        )

        response_payload = read_provider_frame(BytesIO(output.getvalue()))
        result = ProviderInvocationResult.from_json(response_payload.decode("utf-8"))
        result.validate_for(request)
        self.assertEqual(calls, [request])
        self.assertEqual(result.outcome, "success")
        self.assertEqual(result.text, "answer")

    def test_adapter_exception_returns_unknown_and_is_not_retried(self):
        request = make_request()
        calls = []

        def adapter(_request):
            calls.append(True)
            raise RuntimeError("private diagnostic")

        output = BytesIO()
        serve_provider_invocation_once(
            BytesIO(frame(request.to_json().encode("utf-8"))),
            output,
            adapter_factory=lambda _received: adapter,
        )
        result = ProviderInvocationResult.from_json(
            read_provider_frame(BytesIO(output.getvalue())).decode("utf-8")
        )
        result.validate_for(request)
        self.assertEqual(calls, [True])
        self.assertEqual(result.outcome, "unknown")
        self.assertNotIn(b"private diagnostic", output.getvalue())

    def test_malformed_request_is_rejected_before_adapter_factory(self):
        called = []
        with self.assertRaises(Exception):
            serve_provider_invocation_once(
                BytesIO(frame(b"{")),
                BytesIO(),
                adapter_factory=lambda _request: called.append(True),
            )
        self.assertEqual(called, [])

    def test_second_frame_or_trailing_bytes_are_rejected(self):
        request = make_request().to_json().encode("utf-8")
        with self.assertRaises(ProviderInvocationProcessError):
            read_provider_frame(BytesIO(frame(request) + b"x"))

    def test_truncated_header_and_payload_are_rejected(self):
        with self.assertRaises(ProviderInvocationProcessError):
            read_provider_frame(BytesIO(b"\x00\x00"))
        with self.assertRaises(ProviderInvocationProcessError):
            read_provider_frame(BytesIO(struct.pack("!I", 5) + b"ab"))

    def test_zero_and_oversized_frame_lengths_are_rejected(self):
        for size in (0, MAX_PROVIDER_IPC_FRAME_BYTES + 1):
            with self.subTest(size=size):
                with self.assertRaises(ProviderInvocationProcessError):
                    read_provider_frame(BytesIO(struct.pack("!I", size)))


if __name__ == "__main__":
    unittest.main()
