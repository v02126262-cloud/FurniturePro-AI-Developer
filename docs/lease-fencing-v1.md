# Portable Lease Fencing v1

**Status:** partially implemented in SQLite. Queue rows and events carry a monotonic generation; fenced claim, renew, assert, finish, heartbeat, and run-persistence APIs are implemented. The controller's queued-resume path requires the original generation-bearing claim returned by `claim_next_fenced`; it never reconstructs a claim from the latest queue row. Legacy worker-ID APIs remain for local compatibility, and SQLite is still the only implemented adapter. This is not a portable distributed-worker implementation.

## Decision

A distributed worker claim must be represented by a claim identity that cannot be confused with a later claim for the same task. Worker ID and lease timestamp are not sufficient: worker IDs can be reused, timestamps are not monotonic fencing values, and a delayed worker can resume after a newer worker has reclaimed the task.

Version 1 uses a monotonically increasing per-task `lease_generation` in SQLite:

- `lease_generation BIGINT NOT NULL DEFAULT 0 CHECK (lease_generation >= 0)` on the queue row.
- Each successful claim or reclaim increments the generation in the same transaction that changes owner, expiry, attempt count, and appends the queue event.
- A claim response carries `task_id`, `worker_id`, `lease_generation`, and `lease_until`.
- Renew, assert, finish, and fenced persistence require the complete claim identity, including generation. Renew does not increment generation; reclaim does.
- A generation mismatch is a stale claim and must be rejected even if the worker ID matches.
- Generation is never reset on requeue or task status changes. Requeue preserves the generation; the next claim increments it.
- Generation overflow is treated as a hard persistence error; it must never wrap.

The generation is a fencing value, not a secret. Authorization still depends on the worker's authenticated identity and the live lease. If bearer-style claims are later needed, add a separate cryptographically random claim token; do not substitute it for the monotonic generation.

## Portable Python contract proposal

The immutable `LeaseClaim` value type is implemented in `orchestrator.task_queue`:

```python
@dataclass(frozen=True)
class LeaseClaim:
    task_id: str
    worker_id: str
    lease_generation: int
    lease_until: str  # ISO-8601 with an explicit UTC offset
```

The SQLite fenced queue API exposes operations shaped around this value rather than accepting a bare worker ID for fenced mutations. `orchestrator.sqlite_execution_store.SQLiteFencedExecutionStore` now composes the queue and run store behind a single-file `FencedExecutionStore` boundary; callers persist a run with `persist_run(run, claim)` and cannot supply a mismatched second database path. This is a local adapter, not a remote backend. Its contract tests cover claim/persist/reload and stale-generation rejection with worker-ID reuse. The queue and run stores still open separate SQLite connections to the same file, and the run-store fence performs the ownership check and run/artifact writes in one `BEGIN IMMEDIATE` transaction.\n\nThe underlying SQLite fenced queue API exposes operations shaped around this value rather than accepting a bare worker ID for fenced mutations:

- `claim_next_fenced(worker_id, lease_seconds=..., now=...) -> LeaseClaim | None`
- `renew_claim(claim, lease_seconds=..., now=...) -> LeaseClaim`
- `assert_claim(claim, now=...) -> QueuedTask`
- `complete_claim(claim, now=...) -> QueuedTask`
- `block_claim(claim, reason=..., now=...) -> QueuedTask`

A queue implementation must validate non-empty identifiers, positive integer generation (booleans are not integers for this contract), timezone-aware timestamps, and a still-live lease. The controller and heartbeat must retain and pass the same original claim value. A controller entrypoint must never reconstruct a claim from a queue row, because a stale process with a reused worker ID could otherwise adopt a later generation. Heartbeat renewal may return an updated expiry but must retain the generation.

## Atomic persistence invariant

Fenced run persistence takes the same `LeaseClaim` and runs in one database transaction:

1. Lock/read the queue row for `task_id`.
2. Verify status is claimed, worker ID matches, generation matches, and lease is live according to the database clock.
3. Persist the run and immutable artifacts.
4. Commit all writes together.

If any check fails, roll back every run/artifact write. Do not first check the lease in one transaction and save the run in another. A read-then-write application check is not a fence.

For PostgreSQL, use a row lock (`SELECT ... FOR UPDATE`) or a conditional write with all claim fields in the predicate, and ensure the queue and run/artifact tables are in the same transactional database. `SKIP LOCKED` is for selecting work during claim; it is not a replacement for the persistence-time ownership check.

## SQLite compatibility

SQLite remains supported and is still the only implemented backend. The migration and current implementation:

- Add `lease_generation` with a safe default for existing queue rows.
- Preserve existing task IDs, status, worker, lease, attempts, and event history.
- Increment generation atomically on every claim/reclaim.
- Add generation to claim-related queue events or a separate immutable claim-history record so audits can distinguish successive owners.
- Update the SQLite run-store fence to compare generation inside its existing shared-file transaction.
- Keep the old worker-ID APIs only as explicitly local/legacy compatibility wrappers during migration; they must not be used by a distributed controller.
- Ensure an old worker cannot write through a legacy path once a task has entered the fenced API. If safe compatibility cannot be guaranteed, remove the legacy write path rather than silently downgrade fencing.

## Rollout sequence

1. Implemented: immutable claim value and `FencedTaskQueueStore` protocol.
2. Implemented: generation migration and SQLite fenced claim/renew/assert/finish methods.
3. Implemented: queued controller resume, heartbeat, and run persistence use the generation-bearing claim.
4. Implemented: stale-generation renew, finish, and save rejection tests, including worker-ID reuse.
5. Implemented: two concurrent SQLite claimers cannot acquire the same task, and exact lease-expiry boundary behavior is tested. Remaining: higher-contention stress and multi-process integration tests.
6. Implemented: a local `FencedExecutionStore` facade (`SQLiteFencedExecutionStore`) that hides the queue/run shared-file path and provides one fenced persistence entrypoint.\n7. Not implemented: PostgreSQL adapter, migrations, or remote DB integration.
7. Remaining: shared adapter contract suite before advertising remote worker support.

## Explicit non-goals

- No claim that exactly-once provider requests are possible. A model request may have an ambiguous outcome independent of database fencing.
- No automatic replay of ambiguous provider requests.
- No remote worker activation, hosted database provisioning, secrets, or GitHub Actions provider calls.
- No replacement of human approval gates or append-only evidence rules.

## Acceptance criteria

The SQLite fencing path rejects stale generations at the persistence boundary in unit tests. Concurrency stress/integration tests and a second adapter are still absent. Only the local SQLite guarantee is implemented; do not advertise remote worker support.
