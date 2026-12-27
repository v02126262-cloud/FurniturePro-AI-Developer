from __future__ import annotations

from io import BytesIO
import unittest

from orchestrator.provider_invocation_envelope import (
    ProviderEnvelopeError,
    ProviderInvocationRequest,
    ProviderInvocationResult,
)
from orchestrator.worker_child import WorkerChildError, read_ipc_frame, write_ipc_frame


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
        max_output_chars=128,
    )


def make_result(request: ProviderInvocationRequest) -> ProviderInvocationResult:
    return ProviderInvocationResult(
        task_id=request.task_id,
        worker_id=request.worker_id,
        lease_generation=request.lease_generation,
        attempt_id=request.attempt_id,
        phase=request.phase,
        request_revision=request.request_revision,
        execution_id=request.execution_id,
        request_digest=request.request_digest,
        outcome="success",
        text="bounded provider response",
        input_tokens=11,
        output_tokens=7,
    )


class ProviderInvocationIpcContractTests(unittest.TestCase):
    def test_request_envelope_survives_one_bounded_ipc_frame(self) -> None:
        request = make_request()
        payload = request.to_json().encode("utf-8")
        stream = BytesIO()
        write_ipc_frame(stream, payload, max_bytes=16_384)

        decoded = read_ipc_frame(BytesIO(stream.getvalue()), max_bytes=16_384)
        restored = ProviderInvocationRequest.from_json(decoded.decode("utf-8"))

        self.assertEqual(restored, request)
        self.assertEqual(restored.request_digest, request.request_digest)

    def test_result_envelope_survives_one_bounded_ipc_frame(self) -> None:
        request = make_request()
        result = make_result(request)
        payload = result.to_json().encode("utf-8")
        stream = BytesIO()
        write_ipc_frame(stream, payload, max_bytes=16_384)

        decoded = read_ipc_frame(BytesIO(stream.getvalue()), max_bytes=16_384)
        restored = ProviderInvocationResult.from_json(decoded.decode("utf-8"))
        restored.validate_for(request)

        self.assertEqual(restored, result)

    def test_frame_rejects_trailing_second_message(self) -> None:
        request = make_request()
        payload = request.to_json().encode("utf-8")
        stream = BytesIO()
        write_ipc_frame(stream, payload, max_bytes=16_384)
        frame_with_trailing_data = stream.getvalue() + b"\\x00"

        with self.assertRaises(WorkerChildError):
            read_ipc_frame(BytesIO(frame_with_trailing_data), max_bytes=16_384)

    def test_frame_rejects_payload_over_configured_limit(self) -> None:
        stream = BytesIO()
        with self.assertRaises(WorkerChildError):
            write_ipc_frame(stream, b"x" * 17, max_bytes=16)

    def test_result_identity_mismatch_is_rejected_after_transport(self) -> None:
        request = make_request()
        result = make_result(request)
        altered = ProviderInvocationResult(
            task_id=result.task_id,
            worker_id=result.worker_id,
            lease_generation=result.lease_generation + 1,
            attempt_id=result.attempt_id,
            phase=result.phase,
            request_revision=result.request_revision,
            execution_id=result.execution_id,
            request_digest=result.request_digest,
            outcome=result.outcome,
            text=result.text,
            input_tokens=result.input_tokens,
            output_tokens=result.output_tokens,
        )
        with self.assertRaises(ProviderEnvelopeError):
            altered.validate_for(request)


    def test_frame_rejects_truncated_header(self) -> None:
        with self.assertRaises(WorkerChildError):
            read_ipc_frame(BytesIO(b"\\x00\\x00"), max_bytes=16)

    def test_frame_rejects_truncated_payload(self) -> None:
        with self.assertRaises(WorkerChildError):
            read_ipc_frame(BytesIO(b"\\x00\\x00\\x00\\x05ab"), max_bytes=16)

    def test_frame_rejects_zero_length_and_oversized_headers(self) -> None:
        with self.assertRaises(WorkerChildError):
            read_ipc_frame(BytesIO(b"\\x00\\x00\\x00\\x00"), max_bytes=16)
        with self.assertRaises(WorkerChildError):
            read_ipc_frame(BytesIO(b"\\x00\\x00\\x00\\x11"), max_bytes=16)

    def test_frame_reader_handles_short_reads(self) -> None:
        class ShortReadStream(BytesIO):
            def read(self, size: int = -1) -> bytes:
                return super().read(min(size, 2) if size >= 0 else 2)

        payload = b"bounded"
        stream = BytesIO()
        write_ipc_frame(stream, payload, max_bytes=16)
        self.assertEqual(
            read_ipc_frame(ShortReadStream(stream.getvalue()), max_bytes=16),
            payload,
        )


if __name__ == "__main__":
    unittest.main()
