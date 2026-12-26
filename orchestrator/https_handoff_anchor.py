"""HTTPS compare-and-swap adapter for an independently hosted handoff anchor.

The remote service must implement docs/handoff-anchor-http-contract.md.
TLS verification is provided by http.client.HTTPSConnection. Redirects and retries
are deliberately not followed. Credentials are supplied at runtime and never logged.
"""
from __future__ import annotations

import http.client
import re
import ssl
from typing import Callable
from urllib.parse import quote, urlsplit

from .handoff_anchor import VersionedAnchor

_MAX_PAYLOAD_BYTES = 4096
_MAX_ETAG_CHARS = 256
_ETAG = re.compile(r'^"[\x21\x23-\x7E]{1,240}"$')


class AnchorStoreError(RuntimeError):
    """The remote anchor service failed or violated its HTTP contract."""


class HttpsAnchorStore:
    """Bounded HTTPS AnchorStore using conditional PUT and strong ETags.

    The remote service must implement atomic If-Match / If-None-Match semantics.
    connection_factory is a test seam; production callers should omit it.
    """

    def __init__(
        self,
        base_url: str,
        *,
        bearer_token: str | None = None,
        timeout_seconds: float = 5.0,
        connection_factory: Callable | None = None,
    ) -> None:
        if (not isinstance(base_url, str) or not 1 <= len(base_url) <= 2048
                or any(ord(char) < 32 or ord(char) == 127 for char in base_url)):
            raise ValueError("base_url must be bounded printable HTTPS URL text.")
        try:
            parsed = urlsplit(base_url)
            hostname = parsed.hostname
            port = parsed.port
        except ValueError as exc:
            raise ValueError("base_url contains invalid URL authority syntax.") from exc
        if (
            parsed.scheme.lower() != "https" or not hostname
            or parsed.username is not None or parsed.password is not None
            or parsed.query or parsed.fragment
            or "\\" in parsed.path or "%" in parsed.path
            or "%" in hostname or any(char.isspace() for char in hostname)
            or any(part in (".", "..") for part in parsed.path.split("/"))
        ):
            raise ValueError("base_url must be a safe credential-free HTTPS origin/path.")
        try:
            hostname = hostname.encode("idna").decode("ascii")
        except UnicodeError as exc:
            raise ValueError("base_url hostname is not valid IDNA text.") from exc
        if (
            not isinstance(timeout_seconds, (int, float))
            or isinstance(timeout_seconds, bool)
            or not 0.1 <= timeout_seconds <= 60
        ):
            raise ValueError("timeout_seconds must be between 0.1 and 60.")
        if bearer_token is not None and (
            not isinstance(bearer_token, str) or not bearer_token.strip()
            or len(bearer_token) > 4096
            or any(ord(char) <= 32 or ord(char) == 127 for char in bearer_token)
        ):
            raise ValueError("bearer_token must be bounded non-empty text without line breaks.")
        self._host = hostname
        self._port = port or 443
        self._prefix = parsed.path.rstrip("/")
        self._timeout = float(timeout_seconds)
        self._token = bearer_token
        self._connection_factory = connection_factory or http.client.HTTPSConnection

    @staticmethod
    def _etag(value: str) -> str:
        if (
            not isinstance(value, str)
            or len(value) > _MAX_ETAG_CHARS
            or not _ETAG.fullmatch(value)
        ):
            raise AnchorStoreError("Anchor service returned an invalid or weak ETag.")
        return value

    def _path(self, journal_id: str) -> str:
        if (
            not isinstance(journal_id, str) or not journal_id
            or len(journal_id) > 128
            or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._:-]*", journal_id)
        ):
            raise AnchorStoreError("Invalid journal_id for remote anchor lookup.")
        return f"{self._prefix}/v1/anchors/{quote(journal_id, safe='')}"

    def _request(
        self,
        method: str,
        path: str,
        *,
        payload: bytes | None = None,
        headers: dict | None = None,
    ) -> tuple[int, str | None, bytes]:
        connection = None
        request_headers = {"Accept": "application/octet-stream"}
        if self._token is not None:
            request_headers["Authorization"] = f"Bearer {self._token}"
        if headers:
            request_headers.update(headers)
        if payload is not None:
            request_headers["Content-Type"] = "application/octet-stream"
            request_headers["Content-Length"] = str(len(payload))
        try:
            connection = self._connection_factory(
                self._host, self._port, timeout=self._timeout,
            )
            connection.request(method, path, body=payload, headers=request_headers)
            response = connection.getresponse()
            body = response.read(_MAX_PAYLOAD_BYTES + 1)
            return response.status, response.getheader("ETag"), body
        except (OSError, http.client.HTTPException, ssl.SSLError) as exc:
            raise AnchorStoreError(
                f"Anchor service transport failed: {type(exc).__name__}."
            ) from exc
        finally:
            if connection is not None:
                connection.close()

    def read(self, journal_id: str) -> VersionedAnchor | None:
        status, etag, body = self._request("GET", self._path(journal_id))
        if status == 404:
            return None
        if status != 200:
            raise AnchorStoreError(f"Anchor service GET failed with HTTP {status}.")
        revision = self._etag(etag)
        if not 1 <= len(body) <= _MAX_PAYLOAD_BYTES:
            raise AnchorStoreError("Anchor service returned a missing or oversized payload.")
        return VersionedAnchor(revision=revision, payload=body)

    def compare_and_swap(
        self,
        journal_id: str,
        expected_revision: str | None,
        payload: bytes,
    ) -> str | None:
        if not isinstance(payload, bytes) or not 1 <= len(payload) <= _MAX_PAYLOAD_BYTES:
            raise AnchorStoreError("Anchor payload must be between 1 and 4096 bytes.")
        condition = (
            {"If-None-Match": "*"}
            if expected_revision is None
            else {"If-Match": self._etag(expected_revision)}
        )
        status, etag, _ = self._request(
            "PUT",
            self._path(journal_id),
            payload=payload,
            headers=condition,
        )
        if status in (409, 412):
            return None
        if status not in (200, 201, 204):
            raise AnchorStoreError(
                f"Anchor service conditional PUT failed with HTTP {status}."
            )
        return self._etag(etag)
