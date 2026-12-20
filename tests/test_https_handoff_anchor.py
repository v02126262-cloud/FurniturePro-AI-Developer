import unittest

from orchestrator.handoff_anchor import VersionedAnchor
from orchestrator.https_handoff_anchor import AnchorStoreError, HttpsAnchorStore


class FakeResponse:
    def __init__(self, status, body=b"", headers=None):
        self.status = status
        self.body = body
        self.headers = headers or {}

    def getheader(self, name):
        return self.headers.get(name)

    def read(self, amount=-1):
        return self.body[:amount]


class FakeConnection:
    def __init__(self, response=None, error=None):
        self.response = response
        self.error = error
        self.calls = []
        self.closed = False

    def request(self, method, path, body=None, headers=None):
        self.calls.append((method, path, body, headers))
        if self.error:
            raise self.error

    def getresponse(self):
        return self.response

    def close(self):
        self.closed = True


class HttpsAnchorStoreTests(unittest.TestCase):
    def make_store(self, response, **kwargs):
        self.connection = FakeConnection(response=response)
        return HttpsAnchorStore(
            "https://anchor.example/api", connection_factory=lambda *a, **k: self.connection,
            **kwargs,
        )

    def test_requires_https_and_rejects_url_credentials(self):
        for url in ("http://anchor.example", "https://user:pass@anchor.example",
                    "https://anchor.example?token=x", "https://anchor.example#frag"):
            with self.subTest(url=url), self.assertRaises(ValueError):
                HttpsAnchorStore(url)

    def test_rejects_ambiguous_or_unsafe_base_urls(self):
        for url in (
            "https://anchor.example/api/../admin",
            "https://anchor.example/api/%2e%2e/admin",
            "https://anchor.example/api\\\\admin",
            "https://anchor.example:bad/api",
            "https://[::1",
            "https://anchor.example/line\nbreak",
        ):
            with self.subTest(url=url), self.assertRaises(ValueError):
                HttpsAnchorStore(url)

    def test_rejects_non_printable_bearer_token(self):
        for token in ("bad\x00token", "bad\ttoken", "bad\x7ftoken"):
            with self.subTest(token=repr(token)), self.assertRaises(ValueError):
                HttpsAnchorStore("https://anchor.example", bearer_token=token)

    def test_get_returns_none_for_missing_anchor(self):
        store = self.make_store(FakeResponse(404))
        self.assertIsNone(store.read("journal-1"))
        self.assertEqual(self.connection.calls[0][0], "GET")
        self.assertTrue(self.connection.closed)

    def test_get_returns_payload_and_strong_etag(self):
        store = self.make_store(FakeResponse(200, b"signed-anchor", {"ETag": '"rev-1"'}))
        self.assertEqual(store.read("journal-1"), VersionedAnchor('"rev-1"', b"signed-anchor"))
        self.assertEqual(self.connection.calls[0][1], "/api/v1/anchors/journal-1")

    def test_get_rejects_missing_weak_and_oversized_etag(self):
        for etag in (None, 'W/"weak"', "no-quotes", '"' + "x" * 250 + '"'):
            store = self.make_store(FakeResponse(200, b"payload", {"ETag": etag} if etag else {}))
            with self.subTest(etag=etag), self.assertRaises(AnchorStoreError):
                store.read("journal-1")

    def test_get_rejects_oversized_payload(self):
        store = self.make_store(FakeResponse(200, b"x" * 4097, {"ETag": '"rev"'}))
        with self.assertRaises(AnchorStoreError):
            store.read("journal-1")

    def test_create_uses_if_none_match_and_runtime_bearer_token(self):
        store = self.make_store(FakeResponse(201, headers={"ETag": '"rev-1"'}),
                                bearer_token="runtime-secret")
        revision = store.compare_and_swap("journal-1", None, b"payload")
        self.assertEqual(revision, '"rev-1"')
        headers = self.connection.calls[0][3]
        self.assertEqual(headers["If-None-Match"], "*")
        self.assertEqual(headers["Authorization"], "Bearer runtime-secret")
        self.assertNotIn("runtime-secret", self.connection.calls[0][1])

    def test_update_uses_if_match(self):
        store = self.make_store(FakeResponse(204, headers={"ETag": '"rev-2"'}))
        self.assertEqual(store.compare_and_swap("journal-1", '"rev-1"', b"new"), '"rev-2"')
        self.assertEqual(self.connection.calls[0][3]["If-Match"], '"rev-1"')

    def test_precondition_conflict_is_a_cas_miss(self):
        for status in (409, 412):
            store = self.make_store(FakeResponse(status))
            self.assertIsNone(store.compare_and_swap("journal-1", '"old"', b"new"))

    def test_redirect_and_unexpected_status_fail_closed(self):
        for status in (301, 302, 307, 500):
            store = self.make_store(FakeResponse(status))
            with self.subTest(status=status), self.assertRaises(AnchorStoreError):
                store.read("journal-1")

    def test_transport_failure_is_not_retried(self):
        self.connection = FakeConnection(error=OSError("offline"))
        store = HttpsAnchorStore(
            "https://anchor.example", connection_factory=lambda *a, **k: self.connection,
        )
        with self.assertRaises(AnchorStoreError):
            store.read("journal-1")
        self.assertEqual(len(self.connection.calls), 1)
        self.assertTrue(self.connection.closed)

    def test_rejects_invalid_journal_id_and_payload(self):
        store = self.make_store(FakeResponse(201, headers={"ETag": '"rev"'}))
        with self.assertRaises(AnchorStoreError):
            store.read("../escape")
        with self.assertRaises(AnchorStoreError):
            store.compare_and_swap("journal-1", None, b"")

    def test_invalid_runtime_options_are_rejected(self):
        for token in ("", "bad\rheader", "x" * 4097):
            with self.subTest(token=token[:12]), self.assertRaises(ValueError):
                HttpsAnchorStore("https://anchor.example", bearer_token=token)
        with self.assertRaises(ValueError):
            HttpsAnchorStore("https://anchor.example", timeout_seconds=0)


if __name__ == "__main__":
    unittest.main()
