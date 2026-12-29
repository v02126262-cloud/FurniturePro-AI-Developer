# Cross-store task resume inspection

## Purpose

`orchestrator.task_resume_coordinator.inspect_task_resume_state` provides a bounded,
read-only recovery report across the SQLite task queue, run store, and provider
request ledger. It is an inspection tool, not a worker or recovery executor.

The three database paths are explicit. They may refer to the same SQLite file
or separate files. The function opens each database with `mode=ro` and
`PRAGMA query_only=ON`; it does not run schema migrations or create files.

## Recovery classifications

- `terminal`: completed or blocked queue task; do not resume.
- `active_lease`: lease has not expired; wait or escalate without stealing it.
- `expired_lease`: any later claim must use the queue's atomic fencing API.
- `scheduled_wait`: persisted retry time is still in the future.
- `provider_outcome_unknown`: a provider start has no definitive safe-to-replay
  evidence, or an ambiguous transport result has not been reconciled. Require
  operator/provider-side reconciliation; never issue the same call again.
- `provider_response_without_artifact`: the provider response was journaled but
  no corresponding accepted artifact is saved. Reconcile manually; do not
  repeat a potentially billable request.
- `saved_artifacts_available`: immutable artifacts exist and should be reused
  before any generation is considered.
- `ready_for_normal_dispatch`: no matching provider request or artifact is
  recorded. This is only permission to enter the existing dispatcher; it does
  not bypass intake, approval, budget, capability, lease, or provider gates.

The report contains task IDs, phases, roles, counts, and classifications only.
It does not expose prompts, completions, artifact content, credentials, or raw
provider errors.

## Fail-closed behavior

Missing tables/columns, invalid provider event sequences, non-monotonic provider
request timestamps, reconciliation timestamps earlier than the latest request
event, partial correlation keys, orphaned rows, malformed run JSON, invalid
leases, and row-limit violations produce an unsuccessful report with no
recommendations. Provider finish and reconciliation writes also reject a
timestamp earlier than the durable event they follow. The
inspector rechecks row counts after reading the three independent snapshots and
fails closed if a store changed during inspection.

Because independent SQLite files do not share a transaction, this is a
consistency check rather than a globally atomic snapshot. Production multi-host
recovery still requires the shared transactional database described in
[durable-state-contract.md](durable-state-contract.md).

## Explicit non-goals

This component does not claim or renew leases, resume tasks, call providers,
retry ambiguous requests, repair journals, change approvals, or modify artifacts.
A human must reconcile uncertain provider outcomes. Only a separate, explicitly
authorized worker may dispatch a task through the existing safety gates.

## CLI

Run the read-only report with explicit database paths:

```sh
python -m orchestrator.inspect_task_resume \
  --queue-db ./state/tasks.sqlite \
  --run-db ./state/tasks.sqlite \
  --provider-db ./state/provider-usage.sqlite \
  --max-rows 20000 --max-items 500
```

The command prints one JSON report and exits with status 0 only when the
inspection succeeds. Invalid invocation or an unsafe/inconsistent store returns
status 2. It never starts a worker or performs recovery actions.

## Worker enforcement

When a worker is configured with a durable provider telemetry ledger, each
iteration performs the read-only cross-store inspection before claiming work
and again after the atomic claim. A task whose current phase has an unresolved
provider attempt, an ambiguous transport result, or a recorded provider
response without a matching saved artifact is blocked before the controller
can issue another provider call. The queue event records a generic reason and
does not include provider response content. If the journal is corrupt or the
cross-store inspection fails, the worker stops before claiming a task.

This enforcement depends on configuring a durable telemetry ledger that records
task and phase correlation. Legacy unscoped unresolved requests cannot be
attributed safely and therefore fail the inspection closed. If no telemetry
ledger is configured, this provider-outcome duplicate-call guard is unavailable;
production workers should always configure it.

A confirmed rejection is terminal evidence that the provider did not return a
successful generation. It is not treated as an unresolved billable response.
The worker still obeys the queue's retry policy: only the typed confirmed 429
case can be automatically scheduled; other rejection classes remain blocked
until an operator takes an explicit action.

## Explicit operator reconciliation

For an ambiguous provider attempt, first inspect the provider-side request
history and obtain a trustworthy provider support/request reference. Then an
operator can record an attestation:

```sh
python -m orchestrator.reconcile_provider_request \
  --provider-database ./state/provider-usage.sqlite \
  --queue-database ./state/tasks.sqlite \
  --attempt-id ATTEMPT_ID \
  --actor-id local-reviewer \
  --resolution confirmed_not_received \
  --evidence-ref provider-case-123
```

Only `confirmed_not_received` can requeue a blocked, correlated task, and the
requeue is recorded in the queue event journal. Reconciliation replay is
idempotent: the exact same actor, resolution, and evidence reference can resume
a crash-interrupted queue requeue or confirm that its matching requeue event
already exists. A conflicting attestation is rejected, an unrelated block
reason is never cleared, and an older attestation cannot requeue a task after a
newer provider attempt has started in the same task phase. `confirmed_received` and
`indeterminate` never requeue; they leave the task for manual recovery.
Unscoped legacy attempts cannot requeue a task. This command records the
operator's evidence reference; it does not independently verify provider-side
facts and never calls the provider.
