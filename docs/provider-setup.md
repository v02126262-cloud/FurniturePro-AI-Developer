# Provider adapter setup

## Current adapter

`OpenAICompatibleAdapter` supports providers exposing the OpenAI Chat Completions HTTP shape. It is optional and is never selected automatically.

Security and cost behavior:
- The endpoint must be explicitly supplied and use HTTPS.
- The API key is read from a named environment variable; never place keys in source, task prompts, or commits.
- Redirects are rejected so authorization headers are not forwarded to another host.
- Each request has a bounded timeout, token limit, and response-byte limit.
- There are no automatic retries, provider discovery, or fallback models.
- The gateway enforces request, input-character, output-character, and aggregate-character limits.
- Provider errors do not include response bodies or credentials.
- No provider account is contacted by tests; all adapter tests use mocked responses.

## Important free-tier limitation

`free_tier_only=True` is a local policy declaration, not a way to verify a provider's billing plan. The adapter cannot determine whether a provider account, endpoint, or model is actually free. Before configuring an endpoint, the operator must verify the provider's current pricing and free-tier terms. Configure only a model explicitly confirmed to be free. If that cannot be confirmed, do not configure the adapter. There is no paid fallback.

## Configuration pattern

The following is an illustrative pattern, not a live provider recommendation. Use the provider's official HTTPS endpoint and a model identifier that the provider currently documents as free.

```python
import os

from orchestrator.providers import ProviderConfig, ProviderGateway
from orchestrator.openai_compatible import OpenAICompatibleAdapter
from orchestrator.providers import GenerationRequest

adapter = OpenAICompatibleAdapter(
    provider_id="operator-selected-provider",
    model_id="operator-selected-free-model",
    endpoint="https://provider.example/v1/chat/completions",
    api_key_env="AI_PROVIDER_API_KEY",
    timeout_seconds=30,
    max_response_bytes=256_000,
    max_tokens=1024,
)

gateway = ProviderGateway(
    ProviderConfig(
        provider_id="operator-selected-provider",
        model_id="operator-selected-free-model",
        free_tier_only=True,
        max_requests_per_run=5,
        max_input_chars=12_000,
        max_output_chars=4_000,
        max_total_chars_per_run=24_000,
    ),
    adapter,
)

# Supply AI_PROVIDER_API_KEY through the process environment.
result = gateway.generate(GenerationRequest("technical_lead", "Prepare a bounded plan."))
print(result.provider_id, result.model_id, result.text)
```

Do not commit credentials or paste them into chat. The core does not load a `.env` file, create accounts, or configure billing.
