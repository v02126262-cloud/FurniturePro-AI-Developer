from __future__ import annotations

import unittest
from unittest.mock import patch

from orchestrator import provider_invocation_child_entry as child_entry
from orchestrator.provider_invocation_child import ProviderAdapterResponse
from orchestrator.provider_invocation_child_entry import _OpenRouterInvocationAdapter
from orchestrator.provider_invocation_envelope import ProviderInvocationRequest


def make_request() -> ProviderInvocationRequest:
    return ProviderInvocationRequest(
        task_id="task-1",
        worker_id="worker-1",
        lease_generation=1,
        attempt_id="attempt-1",
        phase="implementation",
        request_revision="revision-1",
        execution_id="execution-1",
        provider_id="openrouter",
        model_id="nvidia/nemotron-3-ultra-550b-a55b:free",
        role="engineer",
        prompt="test prompt",
        max_output_chars=256,
    )


class OpenRouterInvocationAdapterTests(unittest.TestCase):
    def test_child_entry_rejects_non_linux_before_parent_guard_or_provider(self):
        with (
            patch("orchestrator.provider_invocation_child_entry.sys.platform", "darwin"),
            patch("orchestrator.provider_invocation_child_entry.install_linux_parent_death_signal") as guard,
            patch("orchestrator.provider_invocation_child_entry.serve_provider_invocation_once") as serve,
        ):
            self.assertEqual(child_entry.main(), 2)
        guard.assert_not_called()
        serve.assert_not_called()

    def test_child_entry_requires_parent_death_guard_success_before_provider(self):
        with (
            patch("orchestrator.provider_invocation_child_entry.sys.platform", "linux"),
            patch("orchestrator.provider_invocation_child_entry.os.environ", {
                "OPENROUTER_API_KEY": "test-key",
            }),
            patch("orchestrator.provider_invocation_child_entry.install_linux_parent_death_signal", return_value=False) as guard,
            patch("orchestrator.provider_invocation_child_entry.serve_provider_invocation_once") as serve,
        ):
            self.assertEqual(child_entry.main(), 2)
        guard.assert_called_once()
        serve.assert_not_called()

    def test_child_entry_serves_only_after_parent_death_guard_is_installed(self):
        order = []
        def guard(*args):
            order.append("guard")
            return True
        def serve(*args, **kwargs):
            order.append("serve")
        with (
            patch("orchestrator.provider_invocation_child_entry.sys.platform", "linux"),
            patch("orchestrator.provider_invocation_child_entry.os.environ", {
                "OPENROUTER_API_KEY": "test-key",
            }),
            patch("orchestrator.provider_invocation_child_entry.install_linux_parent_death_signal", side_effect=guard),
            patch("orchestrator.provider_invocation_child_entry.serve_provider_invocation_once", side_effect=serve),
        ):
            self.assertEqual(child_entry.main(), 0)
        self.assertEqual(order, ["guard", "serve"])

    def test_constructs_existing_adapter_and_calls_generate_once(self):
        request = make_request()
        response = ProviderAdapterResponse("answer", 12, 4)
        fake_adapter = type("FakeAdapter", (), {
            "generate": lambda self, received: self._generate(received),
            "_generate": lambda self, received: response,
        })()
        with patch("orchestrator.openrouter.OpenRouterFreeAdapter", return_value=fake_adapter) as factory:
            adapter = _OpenRouterInvocationAdapter(request, "test-key")
        factory.assert_called_once_with(
            model_id=request.model_id,
            timeout_seconds=90.0,
            max_response_bytes=256_000,
            max_tokens=64,
        )
        result = adapter(request)
        self.assertEqual(result.text, "answer")
        self.assertEqual((result.input_tokens, result.output_tokens), (12, 4))

    def test_rejects_changed_request_identity_before_provider_call(self):
        request = make_request()
        fake_adapter = type("FakeAdapter", (), {
            "generate": lambda self, received: self._generate(received),
            "_generate": lambda self, received: self.fail("provider must not be called"),
        })()
        with patch("orchestrator.openrouter.OpenRouterFreeAdapter", return_value=fake_adapter):
            adapter = _OpenRouterInvocationAdapter(request, "test-key")
        changed = ProviderInvocationRequest(
            task_id="task-2",
            worker_id=request.worker_id,
            lease_generation=request.lease_generation,
            attempt_id=request.attempt_id,
            phase=request.phase,
            request_revision=request.request_revision,
            execution_id=request.execution_id,
            provider_id=request.provider_id,
            model_id=request.model_id,
            role=request.role,
            prompt=request.prompt,
            max_output_chars=request.max_output_chars,
        )
        with self.assertRaises(ValueError):
            adapter(changed)


if __name__ == "__main__":
    unittest.main()
