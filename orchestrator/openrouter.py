"""Pinned free-model profile for OpenRouter.

The :free suffix is required to avoid accidentally selecting a paid model.
The provider's pricing and availability can still change; verify before use.
"""
from __future__ import annotations

from .openai_compatible import OpenAICompatibleAdapter


class OpenRouterFreeAdapter(OpenAICompatibleAdapter):
    """OpenRouter adapter that accepts only explicitly named :free model IDs."""

    ENDPOINT = "https://openrouter.ai/api/v1/chat/completions"
    API_KEY_ENV = "OPENROUTER_API_KEY"

    def __init__(
        self,
        model_id: str = "nvidia/nemotron-3-ultra-550b-a55b:free",
        *,
        api_key_value: str | None = None,
        timeout_seconds: float = 30.0,
        max_response_bytes: int = 256_000,
        max_tokens: int = 1024,
    ) -> None:
        if not isinstance(model_id, str) or not model_id.endswith(":free"):
            raise ValueError("OpenRouterFreeAdapter requires a model ID ending in ':free'.")
        super().__init__(
            provider_id="openrouter",
            model_id=model_id,
            endpoint=self.ENDPOINT,
            api_key_env=self.API_KEY_ENV,
            api_key_value=api_key_value,
            timeout_seconds=timeout_seconds,
            max_response_bytes=max_response_bytes,
            max_tokens=max_tokens,
        )
