from __future__ import annotations

from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest

from orchestrator.parent_owned_provider_gateway import ParentOwnedProviderGateway
from orchestrator.parent_owned_provider_invocation import (
    ParentOwnedProviderInvocationService, ProviderInvocationAmbiguousError,
    ProviderInvocationLeaseLost,
)
from orchestrator.providers import GenerationRequest, ProviderConfig, ProviderFailure
from orchestrator.task_queue import LeaseClaim


class FakeLease:
    def __init__(self):
        self.current_claim = LeaseClaim("task-1", "worker-1", 4, "2030-01-01T00:15:00+00:00")
    def require_live(self):
        return self.current_claim


class FakeService(ParentOwnedProviderInvocationService):
    def __init__(self, outcome=None, error=None):
        self.outcome, self.error, self.calls = outcome, error, []
    def invoke(self, request, api_key, **kwargs):
        self.calls.append((request, api_key, kwargs))
        if self.error:
            raise self.error
        return self.outcome


class ParentOwnedProviderGatewayTests(unittest.TestCase):
    def make_config(self):
        return ProviderConfig(
            provider_id="openrouter", model_id="test-model:free",
            require_verified_free_tier=True, max_output_chars=2048,
            max_requests_per_day=17, max_tokens_per_day=10000,
            max_tokens_per_request=1000,
        )
    def make_request(self, lease=None):
        lease = lease or FakeLease()
        return GenerationRequest(
            "engineer", "approved prompt", task_id="task-1",
            phase="implementation", lease_claim=lease.current_claim,
            lease_context=lease,
        )
    def gateway(self, service):
        self.tmp = TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        return ParentOwnedProviderGateway(
            self.make_config(), service, api_key="secret",
            cwd=Path(self.tmp.name),
        )

    def test_success_uses_durable_service_and_returns_generation_result(self):
        service = FakeService(SimpleNamespace(
            outcome="success", text='{"result":"ok"}',
            input_tokens=9, output_tokens=5,
        ))
        gateway = self.gateway(service)
        result = gateway.generate(self.make_request())
        self.assertEqual(result.text, '{"result":"ok"}')
        self.assertEqual((result.input_tokens, result.output_tokens), (9, 5))
        self.assertEqual(len(service.calls), 1)
        request, key, kwargs = service.calls[0]
        self.assertEqual(key, "secret")
        self.assertEqual(kwargs["daily_limit"], 17)
        self.assertEqual(kwargs["token_daily_limit"], 10000)
        self.assertEqual(kwargs["max_tokens_per_request"], 1000)
        self.assertEqual(request.task_id, "task-1")
        self.assertEqual(request.lease_generation, 4)
        self.assertEqual(request.phase, "implementation")

    def test_ambiguous_dispatch_is_never_marked_retryable(self):
        service = FakeService(error=ProviderInvocationAmbiguousError("ambiguous"))
        gateway = self.gateway(service)
        with self.assertRaises(ProviderFailure) as raised:
            gateway.generate(self.make_request())
        self.assertEqual(raised.exception.request_outcome, "ambiguous")
        self.assertFalse(raised.exception.safe_to_retry)

    def test_lease_loss_suppresses_continuation(self):
        service = FakeService(error=ProviderInvocationLeaseLost("lost"))
        gateway = self.gateway(service)
        with self.assertRaises(ProviderFailure) as raised:
            gateway.generate(self.make_request())
        self.assertEqual(raised.exception.request_outcome, "ambiguous")
        self.assertFalse(raised.exception.safe_to_retry)

    def test_current_lease_for_different_task_fails_before_invocation(self):
        service = FakeService(SimpleNamespace(outcome="success", text="x"))
        gateway = self.gateway(service)
        lease = FakeLease()
        request = self.make_request(lease)
        lease.current_claim = LeaseClaim(
            "different-task", "worker-1", 4,
            "2030-01-01T00:15:00+00:00",
        )
        with self.assertRaises(ProviderFailure):
            gateway.generate(request)
        self.assertEqual(service.calls, [])

    def test_missing_claim_fails_before_invocation(self):
        service = FakeService(SimpleNamespace(outcome="success", text="x"))
        gateway = self.gateway(service)
        request = GenerationRequest("engineer", "prompt", task_id="task-1", phase="implementation")
        with self.assertRaises(ProviderFailure):
            gateway.generate(request)
        self.assertEqual(service.calls, [])

    def test_gateway_declares_single_parent_owned_accounting_mode(self):
        gateway = self.gateway(FakeService())
        self.assertEqual(gateway.accounting_mode, "parent_owned")
        self.assertFalse(hasattr(gateway, "usage_ledger"))
        self.assertFalse(hasattr(gateway, "telemetry_ledger"))


if __name__ == "__main__":
    unittest.main()
