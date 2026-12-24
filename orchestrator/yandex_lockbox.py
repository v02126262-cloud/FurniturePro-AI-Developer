"""Fail-closed, in-memory Yandex Lockbox secret retrieval for a VM worker.

The module is opt-in. It uses the VM-attached service account token endpoint
and the fixed Lockbox payload API endpoint; callers cannot supply arbitrary
URLs, headers, or secret names. Secret values are never written to disk or
included in exception messages.
"""
from __future__ import annotations

import json
import re
from typing import Callable
from urllib.parse import quote, urlencode
from urllib.request import HTTPRedirectHandler, ProxyHandler, Request, build_opener


_METADATA_TOKEN_URL = (
    "http://169.254.169.254/computeMetadata/v1/instance/"
    "service-accounts/default/token"
)
_LOCKBOX_PAYLOAD_BASE_URL = (
    "https://payload.lockbox.api.cloud.yandex.net/lockbox/v1/secrets/"
)
_REQUIRED_KEYS = frozenset({"OPENROUTER_API_KEY", "WORKER_DATABASE_URL"})
_RESOURCE_ID = re.compile(r"^[A-Za-z0-9_-]{1,50}$")
_MAX_METADATA_RESPONSE_BYTES = 16_384
_MAX_PAYLOAD_RESPONSE_BYTES = 32_768
_MAX_API_KEY_BYTES = 16_384
_MAX_DATABASE_URL_BYTES = 8_192
_REQUEST_TIMEOUT_SECONDS = 5.0


class YandexLockboxError(RuntimeError):
    """Raised when VM identity or Lockbox secret retrieval is unsafe."""


class _RejectRedirectHandler(HTTPRedirectHandler):
    """Do not allow metadata or credential-bearing API requests to redirect."""

    def redirect_request(self, request, response, code, message, headers, new_url):
        return None


def _build_lockbox_opener():
    """Use direct VM-to-Yandex traffic; never inherit ambient proxy settings."""
    return build_opener(ProxyHandler({}), _RejectRedirectHandler())


def _open_without_redirect(request: Request, *, timeout: float):
    return _build_lockbox_opener().open(request, timeout=timeout)


def _unique_json_object(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate JSON key")
        result[key] = value
    return result


def _reject_json_constant(_value: str) -> object:
    raise ValueError("non-standard JSON constant")


def _decode_json(body: bytes, *, operation: str) -> dict[str, object]:
    try:
        value = json.loads(
            body.decode("utf-8", errors="strict"),
            object_pairs_hook=_unique_json_object,
            parse_constant=_reject_json_constant,
        )
    except (UnicodeDecodeError, ValueError, json.JSONDecodeError):
        raise YandexLockboxError(
            f"Yandex {operation} returned invalid JSON."
        ) from None
    if not isinstance(value, dict):
        raise YandexLockboxError(
            f"Yandex {operation} returned an invalid response."
        )
    return value


def _read_response(
    request: Request,
    *,
    opener: Callable[..., object],
    operation: str,
    max_bytes: int,
) -> bytes:
    response = None
    try:
        response = opener(request, timeout=_REQUEST_TIMEOUT_SECONDS)
        status = getattr(response, "status", None)
        if status != 200:
            raise ValueError("unexpected HTTP status")
        reader = getattr(response, "read", None)
        if not callable(reader):
            raise ValueError("response is not readable")
        body = reader(max_bytes + 1)
        if not isinstance(body, bytes) or not body or len(body) > max_bytes:
            raise ValueError("response body is invalid or too large")
        return body
    except Exception:
        raise YandexLockboxError(
            f"Yandex {operation} request failed or returned an invalid response."
        ) from None
    finally:
        if response is not None:
            try:
                close = getattr(response, "close", None)
                if callable(close):
                    close()
            except Exception:
                pass


def _validate_resource_id(value: str, *, name: str) -> str:
    if not isinstance(value, str) or not _RESOURCE_ID.fullmatch(value):
        raise YandexLockboxError(f"{name} must be a valid Yandex resource ID.")
    return value


def _get_access_token(*, opener: Callable[..., object]) -> str:
    request = Request(
        _METADATA_TOKEN_URL,
        headers={
            "Metadata-Flavor": "Google",
            "Accept": "application/json",
        },
        method="GET",
    )
    body = _read_response(
        request,
        opener=opener,
        operation="VM service-account token",
        max_bytes=_MAX_METADATA_RESPONSE_BYTES,
    )
    payload = _decode_json(body, operation="VM service-account token")
    token = payload.get("access_token")
    try:
        token_size = (
            len(token.encode("utf-8", errors="strict"))
            if isinstance(token, str) else 0
        )
    except UnicodeEncodeError:
        token_size = 0
    if (not isinstance(token, str) or not token.strip()
            or token_size > 8_192 or token_size == 0 or "\x00" in token):
        raise YandexLockboxError(
            "VM metadata did not provide a valid service-account access token."
        )
    return token


def _decode_secret_entries(payload: dict[str, object]) -> dict[str, str]:
    entries = payload.get("entries")
    if not isinstance(entries, list) or not 1 <= len(entries) <= 16:
        raise YandexLockboxError("Lockbox payload entries are missing or invalid.")

    values: dict[str, str] = {}
    for entry in entries:
        if not isinstance(entry, dict):
            raise YandexLockboxError("Lockbox payload contains an invalid entry.")
        key = entry.get("key")
        if not isinstance(key, str) or key not in _REQUIRED_KEYS:
            raise YandexLockboxError("Lockbox payload contains an unsupported key.")
        if key in values:
            raise YandexLockboxError("Lockbox payload contains duplicate keys.")
        if "binaryValue" in entry or "textValue" not in entry:
            raise YandexLockboxError("Lockbox worker secrets must be text values.")
        value = entry.get("textValue")
        limit = (
            _MAX_API_KEY_BYTES
            if key == "OPENROUTER_API_KEY"
            else _MAX_DATABASE_URL_BYTES
        )
        if not isinstance(value, str) or not value.strip() or "\x00" in value:
            raise YandexLockboxError("Lockbox payload contains an invalid secret value.")
        try:
            encoded_size = len(value.encode("utf-8", errors="strict"))
        except UnicodeEncodeError:
            raise YandexLockboxError("Lockbox payload contains an invalid secret value.") from None
        if encoded_size > limit:
            raise YandexLockboxError("Lockbox payload secret exceeds its configured limit.")
        values[key] = value

    if set(values) != _REQUIRED_KEYS:
        raise YandexLockboxError(
            "Lockbox payload must contain exactly the required worker secret keys."
        )
    return values


def load_yandex_lockbox_secrets(
    secret_id: str,
    *,
    version_id: str | None = None,
    opener: Callable[..., object] | None = None,
) -> dict[str, str]:
    """Fetch the two trusted worker values into memory through the VM identity.

    This function is intended to be called only by a worker process running on
    a Yandex Compute Cloud VM with an attached service account. It does not
    write values to environment files, disk, logs, or exception messages.
    """
    secret_id = _validate_resource_id(secret_id, name="Lockbox secret ID")
    if version_id is not None:
        version_id = _validate_resource_id(version_id, name="Lockbox version ID")
    if opener is None:
        opener = _open_without_redirect
    if not callable(opener):
        raise YandexLockboxError("A trusted HTTP opener is required.")

    token = _get_access_token(opener=opener)
    url = _LOCKBOX_PAYLOAD_BASE_URL + quote(secret_id, safe="") + "/payload"
    if version_id is not None:
        url += "?" + urlencode({"versionId": version_id})
    request = Request(
        url,
        headers={
            "Authorization": f"Bearer {token}",
            "Accept": "application/json",
        },
        method="GET",
    )
    body = _read_response(
        request,
        opener=opener,
        operation="Lockbox payload",
        max_bytes=_MAX_PAYLOAD_RESPONSE_BYTES,
    )
    payload = _decode_json(body, operation="Lockbox payload")
    if version_id is not None and payload.get("versionId") != version_id:
        raise YandexLockboxError(
            "Lockbox returned a different secret version than the requested version."
        )
    return _decode_secret_entries(payload)
