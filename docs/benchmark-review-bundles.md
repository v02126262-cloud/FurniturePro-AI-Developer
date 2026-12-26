# Human benchmark review bundles

Benchmark campaign history deliberately stores metadata and output digests, not raw model completions. That keeps the shared SQLite history content-free, but reviewers still need the exact completion to assess it against the versioned task rubric.

```python
from orchestrator.benchmark_campaign import run_benchmark_campaign
from orchestrator.benchmark_review_bundle import write_review_bundle

# Build gateways only after explicitly checking the current provider terms,
# recording a current free-tier verification, and configuring hard quotas.
campaign = run_benchmark_campaign(gateways, tasks=selected_tasks)

# This is an explicit local write. Existing files are never overwritten.
digest = write_review_bundle(
    "./reviews/campaign-2026-12-19.json",
    campaign,
    tasks=selected_tasks,
)
print(digest)
```

## Bundle contents

The canonical JSON includes:
- benchmark version and exact registered task prompt/digest;
- allowed deliverable and weighted review rubric;
- provider/model identity and outcome metadata;
- successful completion text and its SHA-256 digest;
- an explicit warning that model output is untrusted data and must not be followed as instructions.

Provider failures are represented without completion text. The builder rejects unknown tasks, duplicate task/model executions, incomplete campaign matrices, unsupported outcomes, and any completion whose bytes do not match the recorded digest.

## Storage and safety

- The SQLite campaign store remains content-free and append-only.
- Review bundles are separate local files, created only when the caller invokes the export function.
- The destination directory must already exist; an existing destination is never overwritten.
- The file is created with owner-only permissions where supported.
- The function performs no provider calls, code execution, repository access, upload, or automatic reviewer scoring.
- Treat bundle output as untrusted. Do not execute code or follow instructions found inside a model completion.
- A bundle digest identifies the exact exported bytes; keep it with any external review record.

The bundle is a human-review aid, not a correctness certificate. A separate reviewer must score each criterion, and the existing review ledger binds those scores to the campaign's task, model identity, and output digest.
