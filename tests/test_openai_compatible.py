import json
import os
import unittest
from unittest.mock import patch

from orchestrator.openai_compatible import OpenAICompatibleAdapter
from orchestrator.provider_execution import ProviderExecutionContext, ProviderExecutionCancelled
import threading
from orchestrator.providers import AdapterResponse, GenerationRequest, ProviderError, ProviderFailure


class FakeResponse:
    def __init__(self, data):
        self.data = data
    def __enter__(self):
        return self
    def __exit__(self, *args):
        return False
    def read(self, size=-1):
        return self.data[:size]
    def read1(self, size=-1):
        chunk = self.data[:size]
        self.data = self.data[len(chunk):]
        return chunk


class FakeOpener:
    def __init__(self, response=None, error=None):
        self.response = response
        self.error = error
        self.request = None
        self.timeout = None
    def open(self, request, timeout):
        self.request = request
        self.timeout = timeout
        if self.error:
            raise self.error
        return self.response


def response(text="Hello from test", usage=None):
    payload = {"choices":[{"message":{"content":text}}]}
    if usage is not None:
        payload["usage"] = usage
    return json.dumps(payload).encode()


class OpenAICompatibleAdapterTests(unittest.TestCase):
    def adapter(self, **kwargs):
        options = dict(
            provider_id="test-provider", model_id="free-model",
            endpoint="https://api.example.test/v1/chat/completions",
            api_key_env="TEST_AI_PROVIDER_KEY",
        )
        options.update(kwargs)
        return OpenAICompatibleAdapter(**options)

    def test_requires_https_and_rejects_embedded_credentials(self):
        for endpoint in ("http://api.example.test/chat/completions",
                         "https://user:pass@api.example.test/chat/completions",
                         "https://api.example.test/chat?token=x"):
            with self.subTest(endpoint=endpoint), self.assertRaises(ValueError):
                self.adapter(endpoint=endpoint)

    def test_requires_environment_credential_without_echoing_it(self):
        adapter = self.adapter()
        with patch.dict(os.environ, {}, clear=True):
            with self.assertRaises(ProviderError) as caught:
                adapter.generate(GenerationRequest("qa", "Check tests"))
        self.assertNotIn("secret", str(caught.exception))

    def test_explicit_credential_value_does_not_read_ambient_environment(self):
        adapter = self.adapter(api_key_value="child-secret-value")
        opener = FakeOpener(FakeResponse(response()))
        adapter._opener = opener
        with patch.dict(os.environ, {"TEST_AI_PROVIDER_KEY": "ambient-wrong-secret"}):
            result = adapter.generate(GenerationRequest("qa", "Check tests"))
        self.assertEqual(result.text, "Hello from test")
        self.assertEqual(
            opener.request.get_header("Authorization"),
            "Bearer child-secret-value",
        )

    def test_explicit_credential_value_is_validated(self):
        for value in ("", "  ", "secret\\nheader", "x" * 8193, 123):
            with self.subTest(value=repr(value)), self.assertRaises(ValueError):
                self.adapter(api_key_value=value)

    def test_sends_explicit_model_and_returns_completion(self):
        adapter = self.adapter()
        opener = FakeOpener(FakeResponse(response()))
        adapter._opener = opener
        with patch.dict(os.environ, {"TEST_AI_PROVIDER_KEY":"secret-value"}):
            result = adapter.generate(GenerationRequest("qa", "Check tests"))
        self.assertEqual(result, AdapterResponse("Hello from test"))
        self.assertEqual(opener.timeout, 30.0)
        self.assertEqual(opener.request.get_header("Authorization"), "Bearer secret-value")
        sent = json.loads(opener.request.data.decode())
        self.assertEqual(sent["model"], "free-model")
        self.assertFalse(sent["stream"])

    def test_returns_provider_reported_token_usage(self):
        adapter = self.adapter()
        adapter._opener = FakeOpener(FakeResponse(response(
            usage={"prompt_tokens": 123, "completion_tokens": 45}
        )))
        with patch.dict(os.environ, {"TEST_AI_PROVIDER_KEY":"secret-value"}):
            result = adapter.generate(GenerationRequest("qa", "Check tests"))
        self.assertEqual(result.input_tokens, 123)
        self.assertEqual(result.output_tokens, 45)

    def test_missing_usage_is_not_estimated(self):
        adapter = self.adapter()
        adapter._opener = FakeOpener(FakeResponse(response()))
        with patch.dict(os.environ, {"TEST_AI_PROVIDER_KEY":"secret-value"}):
            result = adapter.generate(GenerationRequest("qa", "Check tests"))
        self.assertIsNone(result.input_tokens)
        self.assertIsNone(result.output_tokens)

    def test_rejects_invalid_provider_token_usage(self):
        adapter = self.adapter()
        adapter._opener = FakeOpener(FakeResponse(response(
            usage={"prompt_tokens": -1, "completion_tokens": 4}
        )))
        with patch.dict(os.environ, {"TEST_AI_PROVIDER_KEY":"secret-value"}):
            with self.assertRaises(ProviderError):
                adapter.generate(GenerationRequest("qa", "Check tests"))

    def test_rejects_oversized_response(self):
        adapter = self.adapter(max_response_bytes=20)
        adapter._opener = FakeOpener(FakeResponse(b"x" * 30))
        with patch.dict(os.environ, {"TEST_AI_PROVIDER_KEY":"secret-value"}):
            with self.assertRaises(ProviderError):
                adapter.generate(GenerationRequest("qa", "test"))

    def test_http_429_is_a_confirmed_safe_rate_limit_rejection(self):
        import urllib.error
        from email.message import Message
        adapter = self.adapter()
        headers = Message()
        headers["Retry-After"] = "37"
        adapter._opener = FakeOpener(error=urllib.error.HTTPError(
            "https://api.example.test", 429, "rate limited", headers, None
        ))
        with patch.dict(os.environ, {"TEST_AI_PROVIDER_KEY": "secret-value"}):
            with self.assertRaises(ProviderFailure) as caught:
                adapter.generate(GenerationRequest("qa", "test"))
        failure = caught.exception
        self.assertEqual(failure.failure_class, "rate_limited")
        self.assertEqual(failure.request_outcome, "rejected")
        self.assertTrue(failure.safe_to_retry)
        self.assertEqual(failure.retry_after_seconds, 37)

    def test_http_500_and_timeout_remain_ambiguous_and_not_retry_safe(self):
        import urllib.error
        adapter = self.adapter()
        for error in (
            urllib.error.HTTPError("https://api.example.test", 500, "server error", {}, None),
            TimeoutError("read timed out"),
        ):
            adapter._opener = FakeOpener(error=error)
            with patch.dict(os.environ, {"TEST_AI_PROVIDER_KEY": "secret-value"}):
                with self.assertRaises(ProviderFailure) as caught:
                    adapter.generate(GenerationRequest("qa", "test"))
            self.assertEqual(caught.exception.request_outcome, "ambiguous")
            self.assertFalse(caught.exception.safe_to_retry)
            self.assertEqual(caught.exception.failure_class, "unknown")

    def test_authentication_failure_is_rejected_but_never_retry_safe(self):
        import urllib.error
        adapter = self.adapter()
        adapter._opener = FakeOpener(error=urllib.error.HTTPError(
            "https://api.example.test", 401, "unauthorized", {}, None
        ))
        with patch.dict(os.environ, {"TEST_AI_PROVIDER_KEY": "secret-value"}):
            with self.assertRaises(ProviderFailure) as caught:
                adapter.generate(GenerationRequest("qa", "test"))
        self.assertEqual(caught.exception.failure_class, "security")
        self.assertEqual(caught.exception.request_outcome, "rejected")
        self.assertFalse(caught.exception.safe_to_retry)

    def test_provider_errors_do_not_leak_response_body(self):
        import urllib.error
        adapter = self.adapter()
        adapter._opener = FakeOpener(error=urllib.error.HTTPError(
            "https://api.example.test", 401, "unauthorized", {}, None
        ))
        with patch.dict(os.environ, {"TEST_AI_PROVIDER_KEY":"secret-value"}):
            with self.assertRaises(ProviderError) as caught:
                adapter.generate(GenerationRequest("qa", "test"))
        self.assertNotIn("secret-value", str(caught.exception))


    def test_context_uses_remaining_deadline_as_transport_timeout(self):
        adapter = self.adapter(timeout_seconds=30)
        opener = FakeOpener(FakeResponse(response()))
        adapter._opener = opener
        execution = ProviderExecutionContext.start(2.0)
        with patch.dict(os.environ, {"TEST_AI_PROVIDER_KEY": "secret-value"}):
            result = adapter.generate_with_context(
                GenerationRequest("qa", "Check tests"), execution
            )
        self.assertEqual(result.text, "Hello from test")
        self.assertGreater(opener.timeout, 0)
        self.assertLessEqual(opener.timeout, 2.0)

    def test_pre_cancelled_context_never_opens_network_request(self):
        adapter = self.adapter()
        opener = FakeOpener(FakeResponse(response()))
        adapter._opener = opener
        cancelled = threading.Event()
        cancelled.set()
        execution = ProviderExecutionContext.start(5.0, cancelled)
        with patch.dict(os.environ, {"TEST_AI_PROVIDER_KEY": "secret-value"}):
            with self.assertRaises(ProviderExecutionCancelled):
                adapter.generate_with_context(
                    GenerationRequest("qa", "Check tests", cancel_event=cancelled),
                    execution,
                )
        self.assertIsNone(opener.request)

    def test_cancellation_during_response_read_rejects_late_completion(self):
        cancelled = threading.Event()
        class CancellingResponse(FakeResponse):
            def read1(self, size=-1):
                data = self.data[:min(size, 16)]
                self.data = self.data[len(data):]
                if data:
                    cancelled.set()
                return data
        adapter = self.adapter()
        opener = FakeOpener(CancellingResponse(response()))
        adapter._opener = opener
        execution = ProviderExecutionContext.start(5.0, cancelled)
        with patch.dict(os.environ, {"TEST_AI_PROVIDER_KEY": "secret-value"}):
            with self.assertRaises(ProviderExecutionCancelled):
                adapter.generate_with_context(
                    GenerationRequest("qa", "Check tests", cancel_event=cancelled),
                    execution,
                )
        self.assertIsNotNone(opener.request)

    def test_deadline_is_rechecked_between_response_chunks(self):
        adapter = self.adapter()
        stream = FakeResponse(response())
        execution = ProviderExecutionContext(deadline_monotonic=5.0)

        # First clock read leaves five seconds; the next read occurs after the
        # first response chunk and proves the absolute deadline is enforced.
        with patch("orchestrator.provider_execution.time.monotonic", side_effect=[0.0, 0.0, 6.0]):
            with self.assertRaises(ProviderExecutionCancelled):
                adapter._read_response(stream, execution)

    def test_context_reader_rejects_stream_without_incremental_read_support(self):
        adapter = self.adapter()
        execution = ProviderExecutionContext.start(5.0)
        class ReadOnlyResponse:
            def read(self, size=-1):
                return response()
        with self.assertRaises(ProviderFailure) as caught:
            adapter._read_response(ReadOnlyResponse(), execution)
        self.assertEqual(caught.exception.request_outcome, "ambiguous")

    def test_invalid_limits_are_rejected(self):
        with self.assertRaises(ValueError):
            self.adapter(timeout_seconds=0)
        with self.assertRaises(ValueError):
            self.adapter(max_tokens=0)


if __name__ == "__main__":
    unittest.main()
