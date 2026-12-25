# Global supervised worker-process capacity design

## Status

Proposed design; not implemented. The current supervised dispatcher remains bounded to four
children per invocation. This document defines the next coordination layer without changing
existing worker-task leases or enabling a distributed limit prematurely.

## Problem and scope

`MAX_SUPERVISED_FLEET_PARALLEL_WORKERS` limits one call to
`run_supervised_worker_fleet`. Two independent parent processes can each start four children.
The existing SQLite presence registry is a single-host worker-loop registry and is not a
cross-host coordinator. A PostgreSQL task lease is ownership of one queued task; it is not a
reservation for an operating-system child-process slot.

The proposed feature is a separate, opt-in process-slot coordinator shared by independent
supervised dispatchers. Its limit applies to a named fleet scope in one explicitly configured
coordination database. It must not silently infer that scope from the worker's task database.

## Non-goals

- Do not change queue task claim, lease renewal, task fencing, retries, or recovery semantics.
- Do not treat worker presence records or task leases as process-slot reservations.
- Do not change the existing per-dispatch ceiling of four.
- Do not enable a global cap for SQLite workers until a trusted coordinator can be supplied
  independently of the SQLite worker database.
- Do not add production database migration execution, provider calls, or secret-bearing
  configuration to tests.
- Do not claim that a PostgreSQL coordinator is a multi-region consensus service.

## Required lifecycle

1. Validate worker IDs, specs, coordinator configuration, and the requested global capacity
   before resolving provider credentials.
2. The parent dispatcher reserves one process slot transactionally before creating a child.
   A failed reservation must not launch a child.
3. The reservation returns an opaque reservation ID and monotonically increasing generation.
   The generation fences stale renewals and releases.
4. While the child is alive, the parent renews the reservation on a bounded heartbeat cadence.
   A heartbeat failure or lost generation sets the same cancellation signal used by the
   supervised process runner. The process supervisor must then prove the complete child
   process group/job has stopped before the slot can be released.
5. The parent releases the reservation in a `finally` path only after the launcher confirms
   child and contained descendants have stopped. Release is idempotent and generation-fenced.
6. If the parent crashes, the reservation expires after its lease deadline. The child lifecycle
   containment must independently stop descendants: Linux uses the existing parent-death
   process-group guard; Windows uses the existing Job Object kill-on-close behavior.
7. A stale parent must not renew or release a newer reservation generation for the same
   worker identity. An expired reservation may be reclaimed atomically by another dispatcher.

## PostgreSQL coordinator contract

Implement a narrow coordinator interface first, then a PostgreSQL-backed implementation:

- `reserve(scope_id, worker_id, capacity, lease_seconds) -> reservation`
- `renew(reservation_id, generation, lease_seconds) -> renewed | lost`
- `release(reservation_id, generation) -> released | already_released | lost`

The PostgreSQL implementation must:

- use a dedicated migration after 0013; migrations 0001-0013 are immutable;
- serialize capacity decisions for one scope using a transaction-scoped advisory lock;\n- persist one immutable capacity value per scope and reject dispatchers that supply a different value;
- count only unexpired active reservations in that scope;
- reclaim expired rows in the same transaction that checks and reserves capacity;
- reject invalid capacity/lease values and duplicate active worker identities;
- use database time for expiry decisions, not caller clocks;
- use a generation token on every renewal and release;
- keep reservation state separate from task queue and provider quota ledgers;
- avoid storing DSNs, API keys, or other credentials in rows;
- avoid logging raw connection errors or secret-bearing exception text.

The coordinator connection factory must be supplied through an explicit trusted dependency. It must
not reuse a worker DSN implicitly, because SQLite workers currently have no PostgreSQL worker DSN
and a future deployment may intentionally use a separate coordination database.

## Lease and containment policy

The current process supervisor enforces a maximum child wall-clock deadline of 600 seconds even
though the serialized worker spec permits a larger runtime value. The initial lease/heartbeat
defaults must be derived from that enforced deadline and bounded termination grace, not from
the broader spec field. A parent heartbeat must renew well before expiry. If renewal cannot be
confirmed, the parent fails closed and terminates the child.

Lease expiry is recovery from parent loss, not the primary child termination mechanism.
Linux parent-death handling and Windows Job Object containment must remain mandatory for the
trusted launchers. A slot must never be considered safely released merely because the direct
child exited; the existing supervisor contract requires the entire process group/job to stop.

## Security and failure behavior

- No secret values in the process spec, argv, reservation row, report, logs, or raised errors.
- Reservation occurs before provider credentials are resolved.
- No automatic retry of child execution after a reservation or launch failure.
- If reservation storage is unavailable, reject new launches; do not fall back to a per-process
  counter and claim the global limit still holds.
- If a heartbeat is lost, cancel the child and do not release until process cleanup is confirmed.
- If cleanup cannot be confirmed, surface a failure and allow the lease to expire; do not report
  successful slot release.
- Coordinator SQL uses parameterized values; identifiers and scope keys are validated.
- PostgreSQL integration tests use isolated temporary schemas and test credentials only.

## Test and rollout gates

1. Unit-test validation, lease boundaries, stale generations, idempotent release, and error
   sanitization without a live database.
2. Add migration contract tests for ordering, transactional DDL, advisory-lock serialization,
   schema preflight, constraints, and absence of secrets/external dependencies.
3. Test two independent database connections racing for the final slot; exactly one succeeds.
4. Test expired-lease reclamation, duplicate worker identity, stale renew/release rejection,
   and concurrent renewal/release.
5. Test dispatcher integration: reserve-before-launch, no launch on capacity rejection,
   heartbeat-loss cancellation, and release only after confirmed process-group cleanup.
6. Run PostgreSQL integration against supported versions 15-18 and the Windows platform suite.
7. Keep the feature opt-in until independent review confirms process containment and migration
   behavior. Do not merge or deploy as part of this implementation step.

## Current implementation boundary

The current PR already provides a per-invocation ceiling, sanitized parent-side reports,
bounded child execution, Linux parent-death process-group cleanup, and Windows Job Object
supervision. It does not yet provide a shared process-slot registry. This design deliberately
preserves that distinction until every lifecycle gate above is implemented and tested.
