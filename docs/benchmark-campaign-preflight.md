# Benchmark campaign preflight plans

Use `orchestrator.benchmark_campaign_plan` before starting a multi-model campaign. The planner is deterministic and performs no network calls or provider generation.

```python
from orchestrator.benchmark_campaign_plan import (
    build_benchmark_campaign_plan,
    campaign_plan_json,
)
from orchestrator.engineering_benchmark import BENCHMARK_TASKS

plan = build_benchmark_campaign_plan(
    explicitly_configured_gateways,
    tasks=BENCHMARK_TASKS[:2],
)
print(campaign_plan_json(plan))
```

## What is checked

For every explicitly supplied provider/model gateway, the planner verifies:
- one unique provider/model identity;
- each selected task belongs to the registered, versioned benchmark suite;
- the number of tasks fits the gateway's per-run request ceiling;
- the largest wrapped prompt fits the input-character ceiling;
- the sum of all planned prompt characters plus worst-case output-character reservations fits the configured per-run character ceiling.

The plan reports total provider requests, task IDs and digests, per-model request counts, configured token ceilings (if any), and whether current free-tier verification is required. A canonical SHA-256 digest binds the plan data.

## What it does not do

- It does not call providers, inspect credentials, discover models, retry, or switch providers.
- It does not claim that a model is currently free. A live gateway must still enforce the operator-maintained free-tier verification registry.
- It does not claim that the configured daily token allowance is still available; active reservations and prior usage are enforced by the gateway's durable token ledger at request time.
- It does not estimate monetary cost. Cost requires current, source-attributed pricing data and exact usage.
- It does not reserve provider quota. The plan is a preflight snapshot, not an execution lock or approval.

Use the plan digest in an operator's run record to identify exactly which task/model matrix and declared ceilings were reviewed. Rebuild the plan immediately before execution if the selected gateways or task set change.
