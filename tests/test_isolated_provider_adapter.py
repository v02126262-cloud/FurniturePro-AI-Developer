from __future__ import annotations

import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from orchestrator.isolated_provider_adapter import IsolatedOpenRouterAdapter
from orchestrator.provider_invocation_client import (
    ProviderInvocationProcessMetadata,
    ProviderInvocationRun,
)
from orchestrator.provider_invocation_envelope import ProviderInvocationResult
from orchestrator.provider_invocation_journal import SQLiteProviderInvocationJournal
from orchestrator.provider_request_revision import compute_request_revision
from orchestrator.providers import (
    GenerationRequest,
    ProviderConfig,
    ProviderError,
    ProviderFailure,
    ProviderGateway,
)
from orchestrator.task_queue import LeaseClaim


class _Telemetry:
    def __init__(self):
        self.events = []
        self.attempts = []

    def begin_request(self, **kwargs):
        self.events.append(("started", kwargs))
        return "attempt-001"

    def finish_request(self, attempt_id, event_type, **kwargs):
        self.events.append((event_type, attempt_id))

    def record_attempt(self, **kwargs):
        self.attempts.append(kwargs)


class IsolatedOpenRouterAdapterTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.journal = SQLiteProviderInvocationJournal(
            Path(self.temp.name) / "provider-invocations.sqlite3"
        )
        self.model = "openai/gpt-oss-120b:free"
        self.telemetry = _Telemetry()
        self.adapter = IsolatedOpenRouterAdapter(
            self.model, self.journal, cwd="/trusted/project", max_output_chars=8000,
        )
        self.gateway = ProviderGateway(
            ProviderConfig(
                "openrouter", self.model, free_tier_only=False,
                max_output_chars=8000,
            ),
            self.adapter,
            telemetry_ledger=self.telemetry,
        )
        self.claim = LeaseClaim(
            task_id="task-001", worker_id="worker-01", lease_generation=4,
            lease_until="2026-12-29T04:00:00+00:00",
        )

    def tearDown(self):
        self.journal.close()
        self.temp.cleanup()

    def request(self, *, guard=True):
        prompt = "Review and implement the scoped change."
        revision = compute_request_revision(
            execution_id="execution-001", task_id="task-001",
            phase="implementation", role="engineer",
            provider_id="openrouter", model_id=self.model,
            prompt=prompt, max_output_chars=8000,
        )
        return GenerationRequest(
            "engineer", prompt, task_id="task-001", phase="implementation",
            lease_claim=self.claim, execution_id="execution-001",
            request_revision=revision,
            lease_guard=(lambda: None) if guard else None,
        )

    def make_run(self, envelope, outcome="success"):
        result = ProviderInvocationResult(
            task_id=envelope.task_id, worker_id=envelope.worker_id,
            lease_generation=envelope.lease_generation, attempt_id=envelope.attempt_id,
            phase=envelope.phase, request_revision=envelope.request_revision,
            execution_id=envelope.execution_id, request_digest=envelope.request_digest,
            outcome=outcome, text="isolated answer" if outcome == "success" else None,
            error_code=None if outcome == "success" else "PROVIDER_OUTCOME_UNKNOWN",
            input_tokens=3, output_tokens=2,
        )
        return ProviderInvocationRun(
            result=result,
            process=ProviderInvocationProcessMetadata(
                exit_code=0, output_bytes=10, timed_out=False,
                output_limited=False, terminated=False,
            ),
        )

    def test_gateway_routes_through_isolated_runner_with_fenced_attempt(self):
        with patch.dict("os.environ", {"OPENROUTER_API_KEY": "test-secret"}):
            def dispatch(request, **kwargs):
                self.assertEqual(kwargs["attempt_id"], "attempt-001")
                self.assertIs(kwargs["journal"], self.journal)
                self.assertTrue(kwargs["lease_is_current"](self.claim))
                return self.make_run(
                    type("Envelope", (), {
                        "task_id": "task-001", "worker_id": "worker-01",
                        "lease_generation": 4, "attempt_id": "attempt-001",
                        "phase": "implementation", "request_revision": request.request_revision,
                        "execution_id": "execution-001", "request_digest": "a" * 64,
                    })()
                )

            with patch(
                "orchestrator.isolated_provider_adapter.run_committed_provider_dispatch",
                side_effect=dispatch,
            ) as runner:
                result = self.gateway.generate(self.request())
        self.assertEqual(result.text, "isolated answer")
        self.assertEqual(runner.call_count, 1)
        self.assertEqual(
            [event[0] for event in self.telemetry.events],
            ["started", "response_received"],
        )

    def test_missing_lease_guard_fails_closed_before_runner(self):
        with patch.dict("os.environ", {"OPENROUTER_API_KEY": "test-secret"}):
            with patch(
                "orchestrator.isolated_provider_adapter.run_committed_provider_dispatch"
            ) as runner:
                with self.assertRaises(ProviderFailure):
                    self.gateway.generate(self.request(guard=False))
        runner.assert_not_called()
        self.assertEqual(
            [event[0] for event in self.telemetry.events],
            ["started", "transport_error_unknown"],
        )

    def test_gateway_requires_legacy_durable_request_ledger(self):
        with self.assertRaises(ProviderError):
            ProviderGateway(
                ProviderConfig("openrouter", self.model, free_tier_only=False),
                self.adapter,
            )

    def test_adapter_refuses_non_free_model(self):
        with self.assertRaises(ValueError):
            IsolatedOpenRouterAdapter(
                "openai/gpt-oss-120b", self.journal, cwd="/trusted/project",
            )


if __name__ == "__main__":
    unittest.main()
