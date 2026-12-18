import unittest

from orchestrator.providers import (
    GenerationRequest, ProviderConfig, ProviderError, ProviderGateway,
)


class FakeAdapter:
    provider_id = "offline-test"
    model_id = "deterministic-v1"

    def __init__(self, output="test result", error=None):
        self.output = output
        self.error = error
        self.calls = 0

    def generate(self, request):
        self.calls += 1
        if self.error:
            raise self.error
        return self.output


class ProviderGatewayTests(unittest.TestCase):
    def config(self, **kwargs):
        return ProviderConfig("offline-test", "deterministic-v1", **kwargs)

    def test_explicit_adapter_identity_and_result_metadata(self):
        adapter = FakeAdapter()
        gateway = ProviderGateway(self.config(), adapter)
        result = gateway.generate(GenerationRequest("qa", "run tests"))
        self.assertEqual(result.provider_id, "offline-test")
        self.assertEqual(result.model_id, "deterministic-v1")
        self.assertEqual(result.text, "test result")

    def test_rejects_adapter_identity_mismatch(self):
        adapter = FakeAdapter()
        adapter.model_id = "other-model"
        with self.assertRaises(ProviderError):
            ProviderGateway(self.config(), adapter)

    def test_enforces_request_limit(self):
        adapter = FakeAdapter()
        gateway = ProviderGateway(self.config(max_requests_per_run=1), adapter)
        gateway.generate(GenerationRequest("qa", "first"))
        with self.assertRaises(ProviderError):
            gateway.generate(GenerationRequest("qa", "second"))
        self.assertEqual(adapter.calls, 1)

    def test_enforces_input_limit_before_call(self):
        adapter = FakeAdapter()
        gateway = ProviderGateway(self.config(max_input_chars=3), adapter)
        with self.assertRaises(ProviderError):
            gateway.generate(GenerationRequest("qa", "four"))
        self.assertEqual(adapter.calls, 0)

    def test_enforces_output_limit(self):
        adapter = FakeAdapter(output="12345")
        gateway = ProviderGateway(self.config(max_output_chars=4), adapter)
        with self.assertRaises(ProviderError):
            gateway.generate(GenerationRequest("qa", "ok"))

    def test_total_character_budget_counts_input_and_output(self):
        adapter = FakeAdapter(output="1234")
        gateway = ProviderGateway(self.config(max_total_chars_per_run=7), adapter)
        with self.assertRaises(ProviderError):
            gateway.generate(GenerationRequest("qa", "four"))
        self.assertEqual(adapter.calls, 1)

    def test_provider_failure_does_not_trigger_fallback(self):
        adapter = FakeAdapter(error=TimeoutError())
        gateway = ProviderGateway(self.config(), adapter)
        with self.assertRaises(ProviderError):
            gateway.generate(GenerationRequest("qa", "task"))
        self.assertEqual(adapter.calls, 1)

    def test_rejects_invalid_budget_configuration(self):
        with self.assertRaises(ValueError):
            self.config(max_requests_per_run=0)


if __name__ == "__main__":
    unittest.main()
