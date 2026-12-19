# Portable Lease Fencing v1

**Status:** architecture decision / implementation plan. This document does not add fencing to the running queue. The current SQLite queue still uses worker ID plus lease expiry, and the current SQLite run-store fence remains SQLite-specific.

## Decision

A distributed worker claim must be represented by a claim identity that cannot be confused with a later claim for the same task. Worker ID and lease timestamp are not sufficient: worker IDs can be reused, timestamps are not monotonic fencing values, and a delayed worker can resume after a newer worker has reclaimed the task.

Version 1 will use a monotonically increasing per-task `lease_generation`:

- `lease_generation BIGINT NOT NULL DEFAULT 0 CHECK (lease_generation >= 0)` on the queue row.
- Each successful claim or reclaim increments the generation in the same transaction that changes owner, expiry, attempt count, and appends the queue event.
- A claim response carries `task_id`, `worker_id`, `lease_generation`, and `lease_until`.
- Renew, assert, finish, and fenced persistence require the complete claim identity, including generation. Renew does not increment generation; reclaim does.
- A generation mismatch is a stale claim and must be rejected even if the worker ID matches.
- Generation is never reset on requeue or task status changes. Requeue preserves the generation; the next claim increments it.
- Generation overflow is treated as a hard persistence error; it must never wrap.

The generation is a fencing value, not a secret. Authorization still depends on the worker's authenticated identity and the live lease. If bearer-style claims are later needed, add a separate cryptographically random claim token; do not substitute it for the monotonic generation.

## Portable Python contract proposal

Introduce a small immutable value type (name may be finalized during implementation):

```python
@dataclass(frozen=True)
class LeaseClaim:
    task_id: str
    worker_id: str
    lease_generation: int
    lease_until: datetime
```

The portable queue contract should expose operations shaped around this value rather than accepting a bare worker ID for worker-owned mutations:

- `claim_next_fenced(worker_id, lease_seconds=..., now=...) -> LeaseClaim | None`
- `renew_claim(claim, lease_seconds=..., now=...) -> LeaseClaim`
- `assert_claim(claim, now=...) -> None`
- `complete_claim(claim, now=...) -> ...`
- `block_claim(claim, reason=..., now=...) -> ...`

A queue implementation must validate non-empty identifiers, positive integer generation (booleans are not integers for this contract), timezone-aware timestamps, and a still-live lease. The controller and heartbeat must retain and pass the same claim value. Heartbeat renewal may return an updated expiry but must retain the generation.

## Atomic persistence invariant

Fenced run persistence takes the same `LeaseClaim` and runs in one database transaction:

1. Lock/read the queue row for `task_id`.
2. Verify status is claimed, worker ID matches, generation matches, and lease is live according to the database clock.
3. Persist the run and immutable artifacts.
4. Commit all writes together.

If any check fails, roll back every run/artifact write. Do not first check the lease in one transaction and save the run in another. A read-then-write application check is not a fence.

For PostgreSQL, use a row lock (`SELECT ... FOR UPDATE`) or a conditional write with all claim fields in the predicate, and ensure the queue and run/artifact tables are in the same transactional database. `SKIP LOCKED` is for selecting work during claim; it is not a replacement for the persistence-time ownership check.

## SQLite compatibility

SQLite remains supported and is still the only implemented backend. The migration must:

- Add `lease_generation` with a safe default for existing queue rows.
- Preserve existing task IDs, status, worker, lease, attempts, and event history.
- Increment generation atomically on every claim/reclaim.
- Add generation to claim-related queue events or a separate immutable claim-history record so audits can distinguish successive owners.
- Update the SQLite run-store fence to compare generation inside its existing shared-file transaction.
- Keep the old worker-ID APIs only as explicitly local/legacy compatibility wrappers during migration; they must not be used by a distributed controller.
- Ensure an old worker cannot write through a legacy path once a task has entered the fenced API. If safe compatibility cannot be guaranteed, remove the legacy write path rather than silently downgrade fencing.

## Rollout sequence

1. Add the immutable claim value and a new portable `FencedTaskQueueStore` protocol without changing the existing queue behavior.
2. Implement and test generation migration and fenced claim/renew/assert/finish methods in SQLite.
3. Change the controller and heartbeat to carry `LeaseClaim`; make run persistence require the claim generation.
4. Add stale-worker tests: worker A claims generation 1; lease expires; worker B claims generation 2; A's renew, finish, and save must all fail; B's operations succeed.
5. Add race tests for simultaneous claimers and lease-expiry boundaries, plus migration tests for existing databases.
6. Implement the same contract in PostgreSQL with row locking and a shared transaction for queue + run/artifact writes.
7. Run one shared adapter contract suite against both backends before advertising remote worker support.

## Explicit non-goals

- No claim that exactly-once provider requests are possible. A model request may have an ambiguous outcome independent of database fencing.
- No automatic replay of ambiguous provider requests.
- No remote worker activation, hosted database provisioning, secrets, or GitHub Actions provider calls.
- No replacement of human approval gates or append-only evidence rules.

## Acceptance criteria

The change is complete only when stale generations are rejected at the persistence boundary under concurrent integration tests, not merely when a generation column or Python type exists. Until then, the current SQLite-only fence is the only implemented guarantee.
