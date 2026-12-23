"""Opt-in OpenAI-compatible HTTPS adapter.

The adapter makes one request to one explicitly configured endpoint. It never
selects a provider, retries, redirects, or falls back to another model.
"""
from __future__ import annotations

import json
import os
import urllib.error
import urllib.request
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from urllib.parse import urlparse

from .provider_execution import ProviderExecutionCancelled, ProviderExecutionContext
from .providers import AdapterResponse, GenerationRequest, ProviderError, ProviderFailure


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        raise ProviderFailure(
            "Provider redirects are disabled to protect credentials.",
            failure_class="security", request_outcome="rejected",
        )


class OpenAICompatibleAdapter:
    """Minimal Chat Completions adapter with env-only credentials and strict bounds."""

    def __init__(
        self,
        *,
        provider_id: str,
        model_id: str,
        endpoint: str,
        api_key_env: str,
        api_key_value: str | None = None,
        timeout_seconds: float = 30.0,
        max_response_bytes: int = 256_000,
        max_tokens: int = 2048,
    ) -> None:
        parsed = urlparse(endpoint)
        if parsed.scheme != "https" or not parsed.netloc or parsed.username or parsed.password:
            raise ValueError("Provider endpoint must be an HTTPS URL without embedded credentials.")
        if parsed.query or parsed.fragment:
            raise ValueError("Provider endpoint must not contain a query string or fragment.")
        if not provider_id.strip() or not model_id.strip():
            raise ValueError("Explicit provider and model identifiers are required.")
        if not api_key_env or not api_key_env.replace("_", "").isalnum():
            raise ValueError("api_key_env must be an environment variable name.")
        if api_key_value is not None and (
            not isinstance(api_key_value, str) or not api_key_value.strip()
            or len(api_key_value) > 8192 or any(ch in api_key_value for ch in "\\r\\n\\x00")
        ):
            raise ValueError("api_key_value must be a bounded, non-empty credential when supplied.")
        if not isinstance(timeout_seconds, (int, float)) or isinstance(timeout_seconds, bool) or not 1 <= timeout_seconds <= 120:
            raise ValueError("timeout_seconds must be between 1 and 120.")
        for name, value, maximum in (
            ("max_response_bytes", max_response_bytes, 2_000_000),
            ("max_tokens", max_tokens, 16_384),
        ):
            if not isinstance(value, int) or isinstance(value, bool) or not 1 <= value <= maximum:
                raise ValueError(f"{name} must be between 1 and {maximum}.")
        self.provider_id = provider_id
        self.model_id = model_id
        self.endpoint = endpoint
        self.api_key_env = api_key_env
        # A child runtime can pass its explicitly resolved secret without
        # consulting ambient process environment. None preserves legacy mode.
        self.api_key_value = api_key_value
        self.timeout_seconds = float(timeout_seconds)
        self.max_response_bytes = max_response_bytes
        self.max_tokens = max_tokens
        self._opener = urllib.request.build_opener(_NoRedirect)

    def generate(self, request: GenerationRequest) -> AdapterResponse:
        """Legacy unbounded entry point; use generate_with_context for leased work."""
        return self._generate(request, self.timeout_seconds, None)

    def generate_with_context(
        self, request: GenerationRequest, execution: ProviderExecutionContext,
    ) -> AdapterResponse:
        """Perform one request with a transport timeout bounded by the live deadline."""
        if not isinstance(execution, ProviderExecutionContext):
            raise ProviderFailure(
                "A valid provider execution context is required.",
                failure_class="validation", request_outcome="not_sent",
            )
        execution.raise_if_cancelled()
        connect_timeout, read_timeout = execution.transport_timeout(
            connect_cap=self.timeout_seconds
        )
        # urllib accepts one socket timeout for both connect and reads.
        timeout = min(connect_timeout, read_timeout)
        return self._generate(request, timeout, execution)

    def _read_response(self, response, execution: ProviderExecutionContext | None) -> bytes:
        """Read in bounded chunks, rechecking cancellation and the absolute deadline."""
        if execution is None:
            return response.read(self.max_response_bytes + 1)

        read_chunk = getattr(response, "read1", None)
        if not callable(read_chunk):
            raise ProviderFailure(
                "Provider response stream does not support bounded incremental reads.",
                failure_class="unknown", request_outcome="ambiguous",
            )

        chunks = bytearray()
        while len(chunks) <= self.max_response_bytes:
            execution.raise_if_cancelled()
            remaining = execution.remaining_seconds()
            timeout = self.timeout_seconds if remaining == float("inf") else min(
                self.timeout_seconds, remaining
            )
            if timeout <= 0:
                execution.raise_if_cancelled()

            # urllib's HTTPResponse exposes the active socket through this
            # standard-library response chain. Refresh its timeout before every
            # read so a slow-drip response cannot extend an absolute deadline.
            response_file = getattr(response, "fp", None)
            raw_stream = getattr(response_file, "raw", None)
            response_socket = getattr(raw_stream, "_sock", None)
            set_timeout = getattr(response_socket, "settimeout", None)
            if callable(set_timeout):
                set_timeout(timeout)

            part = read_chunk(min(64 * 1024, self.max_response_bytes + 1 - len(chunks)))
            if not isinstance(part, bytes):
                raise ProviderFailure(
                    "Provider response stream returned invalid data.",
                    failure_class="unknown", request_outcome="ambiguous",
                )
            chunks.extend(part)
            execution.raise_if_cancelled()
            if not part:
                break
        return bytes(chunks)

    def _generate(
        self, request: GenerationRequest, timeout_seconds: float,
        execution: ProviderExecutionContext | None,
    ) -> AdapterResponse:
        if not isinstance(request, GenerationRequest) or not request.prompt.strip():
            raise ProviderFailure(
                "A non-empty GenerationRequest is required.",
                failure_class="validation", request_outcome="not_sent",
            )
        api_key = (
            self.api_key_value
            if self.api_key_value is not None
            else os.environ.get(self.api_key_env)
        )
        if not api_key:
            raise ProviderFailure(
                f"Required credential environment variable {self.api_key_env} is not set.",
                failure_class="security", request_outcome="not_sent",
            )
        payload = json.dumps({
            "model": self.model_id,
            "messages": [
                {"role": "system", "content": f"You are the {request.role} agent. Follow the task scope and report uncertainty."},
                {"role": "user", "content": request.prompt},
            ],
            "max_tokens": self.max_tokens,
            "stream": False,
        }).encode("utf-8")
        http_request = urllib.request.Request(
            self.endpoint,
            data=payload,
            headers={
                "Authorization": f"Bearer {api_key}",
                "Content-Type": "application/json",
                "Accept": "application/json",
                "User-Agent": "FurniturePro-AI-Developer/0.1",
            },
            method="POST",
        )
        try:
            if execution is not None:
                execution.raise_if_cancelled()
            with self._opener.open(http_request, timeout=timeout_seconds) as response:
                raw = self._read_response(response, execution)
            if execution is not None:
                execution.raise_if_cancelled()
            if len(raw) > self.max_response_bytes:
                raise ProviderError("Provider response exceeded the configured byte limit.")
            data = json.loads(raw.decode("utf-8"))
            text = data["choices"][0]["message"]["content"]
            if not isinstance(text, str) or not text.strip():
                raise ProviderError("Provider returned an empty or non-text completion.")
            usage = data.get("usage")
            input_tokens = output_tokens = None
            if usage is not None:
                if not isinstance(usage, dict):
                    raise ProviderError("Provider returned invalid token usage metadata.")
                input_tokens = usage.get("prompt_tokens")
                output_tokens = usage.get("completion_tokens")
                for name, value in (("prompt_tokens", input_tokens),
                                    ("completion_tokens", output_tokens)):
                    if value is not None and (
                        not isinstance(value, int) or isinstance(value, bool) or value < 0
                    ):
                        raise ProviderError("Provider returned invalid token usage metadata.")
            return AdapterResponse(text, input_tokens, output_tokens)
        except ProviderError:
            raise
        except urllib.error.HTTPError as exc:
            status = exc.code
            if status == 429:
                retry_after = None
                raw_retry_after = exc.headers.get("Retry-After") if exc.headers else None
                if raw_retry_after:
                    try:
                        retry_after = max(0, min(86400, int(raw_retry_after.strip())))
                    except (TypeError, ValueError):
                        try:
                            retry_at = parsedate_to_datetime(raw_retry_after)
                            if retry_at.tzinfo is None:
                                retry_at = retry_at.replace(tzinfo=timezone.utc)
                            retry_after = max(
                                0, min(86400, int((retry_at - datetime.now(timezone.utc)).total_seconds()))
                            )
                        except (TypeError, ValueError, OverflowError):
                            retry_after = None
                raise ProviderFailure(
                    "Provider explicitly rejected the request due to rate limiting (HTTP 429).",
                    failure_class="rate_limited", request_outcome="rejected",
                    safe_to_retry=True, retry_after_seconds=retry_after,
                ) from exc
            if 400 <= status < 500 and status not in (408, 425):
                failure_class = "security" if status in (401, 403) else (
                    "validation" if status in (400, 413, 422) else "unknown"
                )
                raise ProviderFailure(
                    f"Provider rejected the request with HTTP status {status}.",
                    failure_class=failure_class, request_outcome="rejected",
                ) from exc
            raise ProviderFailure(
                f"Provider returned ambiguous HTTP status {status}.",
                failure_class="unknown", request_outcome="ambiguous",
            ) from exc
        except ProviderExecutionCancelled:
            # Preserve cooperative cancellation as cancellation, not transport ambiguity.
            raise
        except (urllib.error.URLError, TimeoutError, OSError) as exc:
            if execution is not None:
                execution.raise_if_cancelled()
            raise ProviderFailure(
                f"Provider request failed with an ambiguous transport outcome: {type(exc).__name__}.",
                failure_class="unknown", request_outcome="ambiguous",
            ) from exc
        except (UnicodeDecodeError, json.JSONDecodeError, KeyError, IndexError, TypeError) as exc:
            raise ProviderError("Provider returned an invalid Chat Completions response.") from exc
