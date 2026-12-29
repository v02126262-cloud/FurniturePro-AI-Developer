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
- There are no automatic retries, provider discovery, or fallback models. A confirmed HTTP 429 is exposed as a typed, safe-to-retry rate-limit rejection with a bounded optional Retry-After hint. Every provider request now carries opaque task and workflow-phase identifiers into the append-only request ledger alongside its role, provider, and model. Existing ledgers are upgraded additively; prompts and completions remain excluded. The task/phase index supports focused recovery and audit queries. The gateway journals a confirmed HTTP rejection as a received response (not an unresolved transport failure) and preserves the typed failure metadata for the queue adapter. Ambiguous failures remain in the unresolved-request audit. Authentication/validation rejections are not retry-safe. Timeouts, connection failures, HTTP 408/425, and 5xx responses remain ambiguous and must be reconciled; they are never marked safe to retry.
- The gateway enforces request, input-character, output-character, and aggregate-character limits.
- Provider errors do not include response bodies or credentials.
- CI tests use mocked responses and never contact a live provider.
- Worker execution with an OpenAI-compatible network adapter is blocked unless a durable `SQLiteProviderUsageLedger` is configured; this is enforced before the worker claims a task. Offline fixture adapters may omit the network-request journal.

## Important billing boundary

The `:free` suffix is a local guard against accidentally selecting a paid model ID, and the linked model page currently shows zero token pricing. It is not a permanent guarantee: providers can change availability, model identifiers, or terms. The adapter cannot inspect account billing state. Do not add credits or enable paid plans. If the selected model stops being listed as free, stop using it and update the pinned profile only after checking current official pricing. There is no paid fallback.

## Configuration pattern

This is an opt-in example. It does not create an account or make a request until your application calls `generate()`. The free-tier verification record must be entered only after an operator manually checks the official model and pricing pages; the registry does not verify the source itself.

```python
from datetime import datetime, timedelta, timezone
from orchestrator.providers import ProviderConfig, ProviderGateway, GenerationRequest
from orchestrator.openrouter import OpenRouterFreeAdapter
from orchestrator.quota_ledger import DailyUsageLedger
from orchestrator.token_quota import DailyTokenUsageLedger
from orchestrator.provider_usage import SQLiteProviderUsageLedger
from orchestrator.free_tier_registry import SQLiteFreeTierRegistry

db = "/persistent-data/provider-controls.sqlite"
model = "nvidia/nemotron-3-ultra-550b-a55b:free"
now = datetime.now(timezone.utc)

# Do this only after manually confirming the current official terms.
registry = SQLiteFreeTierRegistry(db)
registry.record_verification(
    provider_id="openrouter", model_id=model, status="free",
    verified_at=now, recheck_after=now + timedelta(days=7),
    source_name="OpenRouter model and pricing pages",
    source_url="https://openrouter.ai/pricing/",
)

adapter = OpenRouterFreeAdapter(model_id=model, max_tokens=1024)
request_ledger = DailyUsageLedger(db)
token_ledger = DailyTokenUsageLedger(db)
telemetry_ledger = SQLiteProviderUsageLedger(db)

gateway = ProviderGateway(
    ProviderConfig(
        provider_id="openrouter", model_id=model, free_tier_only=True,
        max_requests_per_run=5, max_requests_per_day=40,
        max_input_chars=12_000, max_output_chars=4_000,
        max_total_chars_per_run=24_000,
        max_tokens_per_day=25_000, max_tokens_per_request=5_000,
    ),
    adapter, usage_ledger=request_ledger,
    token_usage_ledger=token_ledger, free_tier_registry=registry,
    telemetry_ledger=telemetry_ledger,
)

# Set OPENROUTER_API_KEY in the process environment before calling generate().
result = gateway.generate(GenerationRequest("technical_lead", "Prepare a bounded plan."))
print(result.provider_id, result.model_id, result.text)

# Close these ledgers during application shutdown.
registry.close()
request_ledger.close()
token_ledger.close()
telemetry_ledger.close()
```

Keep the SQLite file on durable, access-controlled storage. The sample's 5,000-token per-request reservation is an operator-declared ceiling; the adapter's provider-side output cap is 1,024 tokens, and actual input usage still depends on the request. Tune the daily ceiling and input limits conservatively. The example uses one database file for all ledgers, but each ledger can also use its own explicit path.

Do not commit credentials or paste them into chat. The core does not load a `.env` file, create accounts, or configure billing.

## Persistent daily quota ledger

`DailyUsageLedger` atomically reserves a provider request against a UTC-day ceiling, shared by multiple gateway instances that open the same SQLite database. The default ceiling is 40 requests per provider per UTC day, intentionally below the currently documented 50-request OpenRouter free-account allowance. Failed provider calls still consume a reserved slot, preventing retries from silently spending past the cap.

For any long-lived worker, pass a `DailyUsageLedger` backed by durable storage to `ProviderGateway`. **Do not treat a runner-local SQLite file as durable across GitHub Actions jobs**: hosted runners are ephemeral. The scheduled workflow therefore remains health-check-only until a durable cross-run ledger and task queue are connected and tested. The daily ledger is a local primitive, not yet a cross-run GitHub Actions service.

## Ambiguous provider requests and recovery

For worker execution with an OpenAI-compatible network adapter, an `SQLiteProviderUsageLedger` is mandatory. The worker fails closed before claiming a task if the durable journal is absent. With that ledger configured, the gateway durably appends a content-free `started` event before network I/O, then records either `response_received` or `transport_error_unknown`. Prompts, completions, credentials, and raw provider error messages are not stored. A process crash after `started`, or a timeout recorded as `transport_error_unknown`, remains unresolved. A transport exception is not proof that the provider never received the request. Do not automatically replay it: the provider may already have accepted and billed the request.

The read-only recovery audit reports both cases:

```bash
python -m orchestrator.recovery_audit --db ./provider-controls.sqlite
```

After checking the provider's own request history, a trusted operator can append a reconciliation attestation:

```bash
python -m orchestrator.reconcile_provider_request --db ./provider-controls.sqlite \\
  --attempt-id <attempt-id> --actor-id <trusted-operator> \\
  --resolution confirmed_not_received --evidence-ref <provider-case-reference>
```

Choose `confirmed_received`, `confirmed_not_received`, or `indeterminate`. An indeterminate result remains unresolved. Reconciliation records are append-only and do not retry requests; even a confirmed-not-received result requires a separate explicit decision before any new task is queued. The CLI does not authenticate the actor or verify the provider's records—it stores the trusted operator's attestation and opaque evidence reference. Do not put credentials, URLs, prompts, or free-form notes in the evidence reference.

The audit never releases token reservations, marks requests resolved, or retries calls. Keep the provider usage and reconciliation ledgers on the same durable, access-controlled database used by the audit, or inspect the ledger directly when using a separate file.
