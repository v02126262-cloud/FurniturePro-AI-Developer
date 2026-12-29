"""Fixed OpenRouter-only entry point for one supervised provider invocation."""
from __future__ import annotations

import os
import sys

from .provider_invocation_child import ProviderAdapterResponse
from .provider_invocation_envelope import ProviderInvocationRequest
from .provider_invocation_process import serve_provider_invocation_once
from .worker_parent_death import install_linux_parent_death_signal


_API_KEY_ENV = "OPENROUTER_API_KEY"
_PARENT_PID_ENV = "_FURNITUREPRO_PARENT_PID"
_PARENT_TID_ENV = "_FURNITUREPRO_PARENT_TID"
_PARENT_STARTTIME_ENV = "_FURNITUREPRO_PARENT_STARTTIME"
_MAX_EXECUTION_SECONDS = 90.0


class _OpenRouterInvocationAdapter:
    """One explicitly selected free-tier OpenRouter request; no retry/fallback."""

    def __init__(self, request: ProviderInvocationRequest, api_key: str) -> None:
        if request.provider_id != "openrouter" or not request.model_id.endswith(":free"):
            raise ValueError("Provider child accepts only the configured OpenRouter free profile.")
        from .openrouter import OpenRouterFreeAdapter

        max_tokens = min(4096, max(1, (request.max_output_chars + 3) // 4))
        self._adapter = OpenRouterFreeAdapter(
            model_id=request.model_id,
            timeout_seconds=_MAX_EXECUTION_SECONDS,
            max_response_bytes=256_000,
            max_tokens=max_tokens,
        )
        self._request = request

    def __call__(self, request: ProviderInvocationRequest) -> ProviderAdapterResponse:
        if request != self._request:
            raise ValueError("Provider invocation identity changed after adapter construction.")
        from .providers import GenerationRequest

        raw = self._adapter.generate(
            GenerationRequest(role=request.role, prompt=request.prompt),
        )
        return ProviderAdapterResponse(
            text=raw.text,
            input_tokens=raw.input_tokens,
            output_tokens=raw.output_tokens,
        )


def _adapter_factory(request: ProviderInvocationRequest):
    api_key = os.environ.get(_API_KEY_ENV)
    if not isinstance(api_key, str) or not api_key.strip() or len(api_key.encode("utf-8")) > 8192:
        raise RuntimeError("Provider credential is unavailable or invalid.")
    if any(char in api_key for char in "\r\n\x00"):
        raise RuntimeError("Provider credential is unavailable or invalid.")
    return _OpenRouterInvocationAdapter(request, api_key)


def main() -> int:
    """Install mandatory Linux parent-death protection before provider imports."""
    # Defense in depth: do not permit direct/manual entry on platforms where
    # this child cannot guarantee parent-death and descendant containment.
    if not sys.platform.startswith("linux"):
        return 2
    try:
        protected = install_linux_parent_death_signal(
            os.environ.get(_PARENT_PID_ENV, ""),
            os.environ.get(_PARENT_TID_ENV, ""),
            os.environ.get(_PARENT_STARTTIME_ENV, ""),
        )
        if protected is not True:
            return 2
        if _API_KEY_ENV not in os.environ:
            return 2
        serve_provider_invocation_once(
            sys.stdin.buffer,
            sys.stdout.buffer,
            adapter_factory=_adapter_factory,
        )
    except Exception:
        # Never print provider diagnostics, prompts, process metadata, or secrets.
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
