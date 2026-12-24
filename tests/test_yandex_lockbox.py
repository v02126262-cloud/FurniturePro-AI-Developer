import json
import unittest
from unittest.mock import patch
from urllib.request import ProxyHandler, Request

from orchestrator.yandex_lockbox import (
    YandexLockboxError,
    _RejectRedirectHandler,
    _build_lockbox_opener,
    load_yandex_lockbox_secrets,
)


METADATA_URL = (
    "http://169.254.169.254/computeMetadata/v1/instance/"
    "service-accounts/default/token"
)
PAYLOAD_PREFIX = (
    "https://payload.lockbox.api.cloud.yandex.net/lockbox/v1/secrets/"
)


class FakeResponse:
    def __init__(self, body, *, status=200):
        self.body = body
        self.status = status
        self.closed = False
        self.read_limit = None

    def read(self, size):
        self.read_limit = size
        return self.body

    def close(self):
        self.closed = True


class YandexLockboxTests(unittest.TestCase):
    def test_default_opener_disables_ambient_proxies_and_redirects(self):
        with patch(
            "orchestrator.yandex_lockbox.build_opener",
            return_value=object(),
        ) as build_opener:
            _build_lockbox_opener()

        handlers = build_opener.call_args.args
        proxy_handlers = [
            handler for handler in handlers
            if isinstance(handler, ProxyHandler)
        ]
        self.assertEqual(len(proxy_handlers), 1)
        self.assertEqual(proxy_handlers[0].proxies, {})
        self.assertTrue(
            any(isinstance(handler, _RejectRedirectHandler) for handler in handlers)
        )

    def test_redirect_handler_refuses_to_follow_metadata_or_lockbox_redirects(self):
        handler = _RejectRedirectHandler()
        request = Request(
            "https://payload.lockbox.api.cloud.yandex.net/lockbox/v1/secrets/secret/payload"
        )
        self.assertIsNone(
            handler.redirect_request(
                request,
                None,
                302,
                "Found",
                {"Location": "https://attacker.example/steal"},
                "https://attacker.example/steal",
            )
        )

    def _valid_payload(self):
        return json.dumps({
            "versionId": "version-1",
            "entries": [
                {"key": "OPENROUTER_API_KEY", "textValue": "provider-secret"},
                {
                    "key": "WORKER_DATABASE_URL",
                    "textValue": "postgresql://worker:db-secret@db.example/app?sslmode=verify-full",
                },
            ],
        }).encode("utf-8")

    def _successful_opener(self, *, payload=None):
        calls = []
        responses = [
            FakeResponse(json.dumps({
                "access_token": "service-account-token",
                "expires_in": 3600,
                "token_type": "Bearer",
            }).encode("utf-8")),
            FakeResponse(self._valid_payload() if payload is None else payload),
        ]

        def opener(request, *, timeout):
            calls.append((request, timeout))
            return responses[len(calls) - 1]

        return opener, calls, responses

    def test_reads_vm_token_then_only_the_fixed_lockbox_payload_endpoint(self):
        opener, calls, responses = self._successful_opener()
        result = load_yandex_lockbox_secrets(
            "secret-id_123",
            version_id="version-1",
            opener=opener,
        )

        self.assertEqual(
            result,
            {
                "OPENROUTER_API_KEY": "provider-secret",
                "WORKER_DATABASE_URL": (
                    "postgresql://worker:db-secret@db.example/app?sslmode=verify-full"
                ),
            },
        )
        self.assertEqual(len(calls), 2)
        metadata_request, metadata_timeout = calls[0]
        payload_request, payload_timeout = calls[1]
        self.assertEqual(metadata_request.full_url, METADATA_URL)
        self.assertEqual(metadata_request.get_method(), "GET")
        self.assertEqual(metadata_request.get_header("Metadata-flavor"), "Google")
        self.assertEqual(metadata_timeout, 5.0)
        self.assertEqual(
            payload_request.full_url,
            PAYLOAD_PREFIX + "secret-id_123/payload?versionId=version-1",
        )
        self.assertEqual(payload_request.get_method(), "GET")
        self.assertEqual(
            payload_request.get_header("Authorization"),
            "Bearer service-account-token",
        )
        self.assertEqual(payload_timeout, 5.0)
        self.assertTrue(all(response.closed for response in responses))
        self.assertEqual(
            [response.read_limit for response in responses],
            [16_385, 32_769],
        )

    def test_rejects_lockbox_payload_for_a_different_pinned_version(self):
        payload = json.dumps({
            "versionId": "unexpected-version",
            "entries": [
                {"key": "OPENROUTER_API_KEY", "textValue": "provider-secret"},
                {"key": "WORKER_DATABASE_URL", "textValue": "postgresql://worker@db/app?sslmode=verify-full"},
            ],
        }).encode("utf-8")
        opener, _calls, responses = self._successful_opener(payload=payload)
        with self.assertRaisesRegex(YandexLockboxError, "different secret version"):
            load_yandex_lockbox_secrets(
                "secret-id",
                version_id="expected-version",
                opener=opener,
            )
        self.assertTrue(all(response.closed for response in responses))

    def test_rejects_bad_secret_id_before_any_network_request(self):
        calls = []
        with self.assertRaises(YandexLockboxError):
            load_yandex_lockbox_secrets(
                "../other-secret",
                opener=lambda *args, **kwargs: calls.append(True),
            )
        self.assertEqual(calls, [])

    def test_rejects_duplicate_json_keys_in_metadata_response(self):
        responses = [
            FakeResponse(
                b'{"access_token":"first","access_token":"second","expires_in":3600}'
            )
        ]
        calls = []

        def opener(request, *, timeout):
            calls.append(request)
            return responses[len(calls) - 1]

        with self.assertRaisesRegex(YandexLockboxError, "invalid JSON"):
            load_yandex_lockbox_secrets("secret-id", opener=opener)
        self.assertEqual(len(calls), 1)
        self.assertTrue(responses[0].closed)

    def test_rejects_non_200_metadata_response_without_exposing_response_body(self):
        response = FakeResponse(b"service-account-token-must-not-leak", status=403)
        with self.assertRaises(YandexLockboxError) as raised:
            load_yandex_lockbox_secrets(
                "secret-id",
                opener=lambda request, **kwargs: response,
            )
        self.assertNotIn("service-account-token", str(raised.exception))
        self.assertTrue(response.closed)

    def test_rejects_duplicate_secret_entries(self):
        payload = json.dumps({
            "entries": [
                {"key": "OPENROUTER_API_KEY", "textValue": "first-secret"},
                {"key": "OPENROUTER_API_KEY", "textValue": "second-secret"},
                {"key": "WORKER_DATABASE_URL", "textValue": "postgresql://worker@db/app?sslmode=verify-full"},
            ],
        }).encode("utf-8")
        opener, _calls, responses = self._successful_opener(payload=payload)
        with self.assertRaisesRegex(YandexLockboxError, "duplicate keys"):
            load_yandex_lockbox_secrets("secret-id", opener=opener)
        self.assertTrue(all(response.closed for response in responses))

    def test_rejects_missing_or_unsupported_secret_keys(self):
        payloads = (
            json.dumps({
                "entries": [
                    {"key": "OPENROUTER_API_KEY", "textValue": "provider-secret"},
                ],
            }).encode("utf-8"),
            json.dumps({
                "entries": [
                    {"key": "OPENROUTER_API_KEY", "textValue": "provider-secret"},
                    {"key": "WORKER_DATABASE_URL", "textValue": "postgresql://worker@db/app?sslmode=verify-full"},
                    {"key": "UNRELATED_SECRET", "textValue": "must-not-pass"},
                ],
            }).encode("utf-8"),
        )
        for payload in payloads:
            with self.subTest(payload_length=len(payload)):
                opener, _calls, _responses = self._successful_opener(payload=payload)
                with self.assertRaises(YandexLockboxError):
                    load_yandex_lockbox_secrets("secret-id", opener=opener)

    def test_rejects_binary_secret_values(self):
        payload = json.dumps({
            "entries": [
                {"key": "OPENROUTER_API_KEY", "binaryValue": "c2VjcmV0"},
                {"key": "WORKER_DATABASE_URL", "textValue": "postgresql://worker@db/app?sslmode=verify-full"},
            ],
        }).encode("utf-8")
        opener, _calls, _responses = self._successful_opener(payload=payload)
        with self.assertRaisesRegex(YandexLockboxError, "text values"):
            load_yandex_lockbox_secrets("secret-id", opener=opener)

    def test_rejects_oversized_payload_before_json_decoding(self):
        opener, _calls, responses = self._successful_opener(
            payload=b" " * 32_769
        )
        with self.assertRaises(YandexLockboxError):
            load_yandex_lockbox_secrets("secret-id", opener=opener)
        self.assertTrue(all(response.closed for response in responses))

    def test_network_exception_text_is_not_disclosed(self):
        def opener(request, *, timeout):
            raise RuntimeError("request failed with service-account-token")

        with self.assertRaises(YandexLockboxError) as raised:
            load_yandex_lockbox_secrets("secret-id", opener=opener)
        self.assertNotIn("service-account-token", str(raised.exception))


if __name__ == "__main__":
    unittest.main()
