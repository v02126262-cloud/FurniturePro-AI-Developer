from __future__ import annotations

from pathlib import Path
import struct
import unittest
from unittest.mock import patch

from orchestrator.process_supervisor import ProcessCancelled, ProcessResult
from orchestrator.provider_invocation_client import (
    ProviderInvocationLaunchError,
    launch_provider_invocation,
)
from orchestrator.provider_invocation_envelope import (
    MAX_ENVELOPE_BYTES,
    ProviderInvocationRequest,
    ProviderInvocationResult,
)


def request() -> ProviderInvocationRequest:
    return ProviderInvocationRequest(
        task_id="task-1", worker_id="worker-1", lease_generation=7,
        attempt_id="attempt-1", phase="implementation",
        request_revision="revision-1", execution_id="execution-1",
        provider_id="openrouter", model_id="openai/gpt-oss-120b:free",
        role="engineer", prompt="hello", max_output_chars=128,
    )


def framed_result(req: ProviderInvocationRequest) -> bytes:
    result = ProviderInvocationResult(
        task_id=req.task_id, worker_id=req.worker_id,
        lease_generation=req.lease_generation, attempt_id=req.attempt_id,
        phase=req.phase, request_revision=req.request_revision,
        execution_id=req.execution_id, request_digest=req.request_digest,
        outcome="success", text="answer", input_tokens=2, output_tokens=1,
    )
    payload = result.to_json().encode("utf-8")
    return struct.pack("!I", len(payload)) + payload


class _Handle:
    def __init__(self):
        self.payload = None
        self.closed = False

    def write_stdin(self, payload, *, max_bytes):
        self.payload = payload
        self.max_bytes = max_bytes

    def close_stdin(self):
        self.closed = True


class ProviderInvocationClientTests(unittest.TestCase):
    def test_launches_fixed_child_with_allowlisted_environment_and_validates_result(self):
        req = request()
        handle = _Handle()
        captured = {}

        def supervisor(argv, launcher, **kwargs):
            captured["argv"] = argv
            captured["on_started"] = kwargs["on_started"]
            kwargs["on_started"](handle)
            return ProcessResult(
                exit_code=0, stdout=framed_result(req), stderr=b"",
                output_bytes=len(framed_result(req)), timed_out=False,
                output_limited=False, terminated=False,
            )

        with (
            patch("orchestrator.provider_invocation_client.sys.platform", "linux"),
            patch("orchestrator.provider_invocation_client.current_linux_parent_thread_identity", return_value=(44, 99)),
            patch("orchestrator.provider_invocation_client.PosixSubprocessLauncher") as launcher_cls,
            patch("orchestrator.provider_invocation_client.supervise_process", side_effect=supervisor),
        ):
            run = launch_provider_invocation(
                req, "test-secret", cwd=str(Path(__file__).resolve().parents[1])
            )

        self.assertEqual(run.result.text, "answer")
        self.assertEqual(run.result.request_digest, req.request_digest)
        self.assertEqual(captured["argv"][-1], "orchestrator.provider_invocation_child_entry")
        environment = launcher_cls.call_args.kwargs["environment"]
        self.assertEqual(set(environment), {
            "OPENROUTER_API_KEY", "_FURNITUREPRO_PARENT_PID",
            "_FURNITUREPRO_PARENT_TID", "_FURNITUREPRO_PARENT_STARTTIME",
        })
        self.assertNotIn("WORKER_DATABASE_URL", environment)
        self.assertNotIn("DATABASE_URL", environment)
        self.assertTrue(handle.closed)
        self.assertEqual(handle.max_bytes, MAX_ENVELOPE_BYTES + 4)
        self.assertEqual(int.from_bytes(handle.payload[:4], "big"), len(handle.payload) - 4)

    def test_rejects_non_allowlisted_provider_before_process_creation(self):
        req = request()
        invalid = ProviderInvocationRequest(
            task_id=req.task_id, worker_id=req.worker_id,
            lease_generation=req.lease_generation, attempt_id=req.attempt_id,
            phase=req.phase, request_revision=req.request_revision,
            execution_id=req.execution_id, provider_id="other",
            model_id="model:free", role=req.role, prompt=req.prompt,
            max_output_chars=req.max_output_chars,
        )
        with patch("orchestrator.provider_invocation_client.PosixSubprocessLauncher") as launcher:
            with self.assertRaises(ProviderInvocationLaunchError):
                launch_provider_invocation(
                    invalid, "test-secret", cwd=str(Path(__file__).resolve().parents[1])
                )
        launcher.assert_not_called()

    def test_nonzero_child_exit_is_not_decoded_or_retried(self):
        req = request()
        with (
            patch("orchestrator.provider_invocation_client.sys.platform", "darwin"),
            patch("orchestrator.provider_invocation_client.PosixSubprocessLauncher"),
            patch(
                "orchestrator.provider_invocation_client.supervise_process",
                return_value=ProcessResult(
                    exit_code=2, stdout=b"", stderr=b"", output_bytes=0,
                    timed_out=False, output_limited=False, terminated=False,
                ),
            ),
        ):
            with self.assertRaises(ProviderInvocationLaunchError):
                launch_provider_invocation(
                    req, "test-secret", cwd=str(Path(__file__).resolve().parents[1])
                )


    def test_rejects_response_bound_to_a_different_request(self):
        req = request()
        wrong = ProviderInvocationRequest(
            task_id="other-task", worker_id=req.worker_id,
            lease_generation=req.lease_generation, attempt_id=req.attempt_id,
            phase=req.phase, request_revision=req.request_revision,
            execution_id=req.execution_id, provider_id=req.provider_id,
            model_id=req.model_id, role=req.role, prompt=req.prompt,
            max_output_chars=req.max_output_chars,
        )
        payload = framed_result(wrong)
        with (
            patch("orchestrator.provider_invocation_client.sys.platform", "darwin"),
            patch("orchestrator.provider_invocation_client.PosixSubprocessLauncher"),
            patch(
                "orchestrator.provider_invocation_client.supervise_process",
                return_value=ProcessResult(
                    exit_code=0, stdout=payload, stderr=b"",
                    output_bytes=len(payload), timed_out=False,
                    output_limited=False, terminated=False,
                ),
            ),
        ):
            with self.assertRaises(ProviderInvocationLaunchError):
                launch_provider_invocation(
                    req, "test-secret", cwd=str(Path(__file__).resolve().parents[1])
                )

    def test_cancellation_is_propagated_without_relaunch(self):
        req = request()
        with (
            patch("orchestrator.provider_invocation_client.sys.platform", "darwin"),
            patch("orchestrator.provider_invocation_client.PosixSubprocessLauncher"),
            patch(
                "orchestrator.provider_invocation_client.supervise_process",
                side_effect=ProcessCancelled("cancelled"),
            ) as run_process,
        ):
            with self.assertRaises(ProcessCancelled):
                launch_provider_invocation(
                    req, "test-secret", cwd=str(Path(__file__).resolve().parents[1])
                )
        run_process.assert_called_once()

    def test_timeout_is_reported_as_ambiguous_without_relaunch(self):
        req = request()
        with (
            patch("orchestrator.provider_invocation_client.sys.platform", "darwin"),
            patch("orchestrator.provider_invocation_client.PosixSubprocessLauncher"),
            patch(
                "orchestrator.provider_invocation_client.supervise_process",
                return_value=ProcessResult(
                    exit_code=-9, stdout=b"", stderr=b"", output_bytes=0,
                    timed_out=True, output_limited=False, terminated=True,
                ),
            ) as run_process,
        ):
            with self.assertRaises(ProviderInvocationLaunchError):
                launch_provider_invocation(
                    req, "test-secret", cwd=str(Path(__file__).resolve().parents[1])
                )
        run_process.assert_called_once()


if __name__ == "__main__":
    unittest.main()
