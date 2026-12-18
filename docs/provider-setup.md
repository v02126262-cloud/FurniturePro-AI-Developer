# Provider adapter setup

## Recommended initial free profile: OpenRouter

The repository includes `OpenRouterFreeAdapter`, a pinned profile for an OpenRouter model whose model ID must end in `:free`. The current pinned default is:

- Provider: OpenRouter
- Model: `nvidia/nemotron-3-ultra-550b-a55b:free`
- Endpoint: `https://openrouter.ai/api/v1/chat/completions`

OpenRouter's current model page lists this model at $0 for input and output and identifies NVIDIA as its serving provider. OpenRouter currently documents free-account limits of 20 requests/minute and 50 requests/day; failed attempts count toward the daily limit. These limits and model availability can change, so verify them before every new deployment. See the [model page](https://openrouter.ai/nvidia/nemotron-3-ultra-550b-a55b%3Afree) and [free-model limits](https://openrouter.ai/pricing/).

The adapter refuses model IDs without the `:free` suffix. It does not use OpenRouter's `openrouter/free` random router, because pinning a specific model makes runs more reproducible.

## Secure behavior

- The endpoint is fixed to OpenRouter's HTTPS Chat Completions endpoint.
- The API key is read from `OPENROUTER_API_KEY`; never put keys in source, task prompts, or commits.
- Redirects are rejected so authorization headers are not forwarded to another host.
- Each request has a bounded timeout, output-token limit, and response-byte limit.
- There are no automatic retries, provider discovery, or fallback models.
- The gateway enforces request, input-character, output-character, and aggregate-character limits.
- Provider errors do not include response bodies or credentials.
- CI tests use mocked responses and never contact a live provider.

## Important billing boundary

The `:free` suffix is a local guard against accidentally selecting a paid model ID, and the linked model page currently shows zero token pricing. It is not a permanent guarantee: providers can change availability, model identifiers, or terms. The adapter cannot inspect account billing state. Do not add credits or enable paid plans. If the selected model stops being listed as free, stop using it and update the pinned profile only after checking current official pricing. There is no paid fallback.

## Configuration pattern

This is an opt-in example. It does not create an account or make a request until your application calls `generate()`.

```python
from orchestrator.providers import ProviderConfig, ProviderGateway, GenerationRequest
from orchestrator.openrouter import OpenRouterFreeAdapter
from orchestrator.quota_ledger import DailyUsageLedger

adapter = OpenRouterFreeAdapter()
ledger = DailyUsageLedger("/persistent-data/provider-quota.sqlite")

gateway = ProviderGateway(
    ProviderConfig(
        provider_id="openrouter",
        model_id="nvidia/nemotron-3-ultra-550b-a55b:free",
        free_tier_only=True,
        max_requests_per_run=5,
        max_input_chars=12_000,
        max_output_chars=4_000,
        max_total_chars_per_run=24_000,
    ),
    adapter,
    usage_ledger=ledger,
)

# Set OPENROUTER_API_KEY in the process environment.
result = gateway.generate(GenerationRequest("technical_lead", "Prepare a bounded plan."))
print(result.provider_id, result.model_id, result.text)
```

Do not commit credentials or paste them into chat. The core does not load a `.env` file, create accounts, or configure billing.

## Persistent daily quota ledger

`DailyUsageLedger` atomically reserves a provider request against a UTC-day ceiling, shared by multiple gateway instances that open the same SQLite database. The default ceiling is 40 requests per provider per UTC day, intentionally below the currently documented 50-request OpenRouter free-account allowance. Failed provider calls still consume a reserved slot, preventing retries from silently spending past the cap.

For any long-lived worker, pass a `DailyUsageLedger` backed by durable storage to `ProviderGateway`. **Do not treat a runner-local SQLite file as durable across GitHub Actions jobs**: hosted runners are ephemeral. The scheduled workflow therefore remains health-check-only until a durable cross-run ledger and task queue are connected and tested. The daily ledger is a local primitive, not yet a cross-run GitHub Actions service.
