# Global supervised worker-process capacity

## Status

Implemented as an **opt-in** PostgreSQL-backed coordination path on the
`feature/supervised-worker-fleet-refresh-3` branch. The implementation is
covered by unit, dispatcher, migration-contract, and real PostgreSQL integration
tests. CI run 51729141760 passed all seven jobs on commit
`a7dc64605ef6e842c9b337744efa8ec706a9e7e4`, including 1,273 unit tests,
the Windows platform baseline, rootless Docker integration, and PostgreSQL
integration on versions 15, 16, 17, and 18.

This is not enabled by default, merged, or deployed. No production migration
has been run. The existing per-dispatcher ceiling remains independently enforced.

## Problem and scope

`MAX_SUPERVISED_FLEET_PARALLEL_WORKERS` limits one call to
`run_supervised_worker_fleet`. Independent parent processes can otherwise each
start their own children. SQLite presence records and PostgreSQL task leases are
not global operating-system process-slot reservations.

The opt-in coordinator applies a cap only to dispatchers that are explicitly
configured with the same PostgreSQL coordination database and the same
`scope_id`. It is not a universal cap across unrelated databases, scopes, or
dispatchers that do not opt in. It is not a multi-region consensus service.

## Implementation

- Migration `0014_global_worker_process_slot_registry.sql` adds a dedicated
  process-slot reservation table; migrations 0001-0013 remain unchanged.
- `PostgreSQLWorkerProcessSlotRegistry` provides atomic reserve, renew, and
  release operations using database time and a transaction-scoped advisory lock.
- A scope's configured capacity is immutable once recorded. A conflicting
  capacity is rejected.
- Reservations have UUID identities and monotonically increasing generations;
  renewals and releases are generation-fenced.
- Expired active reservations can be reclaimed. Only unexpired active
  reservations count toward the configured scope capacity.
- The dispatcher requires an explicit registry, stable scope identifier, and
  capacity. It reserves before credential resolution and child launch, renews
  while the child runs, and releases only after the trusted launcher confirms
  process containment cleanup.
- If the coordinator is unavailable or a reservation cannot be confirmed, the
  dispatcher fails closed rather than pretending a local counter is global.
- If cleanup cannot be confirmed, the reservation is not reported as released;
  its lease expiry provides recovery after parent loss.
- The registry accepts an explicit connection factory. It applies
  transaction-local `lock_timeout` (default 5 seconds) and
  `statement_timeout` (default 10 seconds) before reservation and lease-update
  SQL. Both values are configurable, validated, and bounded to 120 seconds;
  the lock timeout cannot exceed the statement timeout.
- The registry cannot interrupt a connection factory that blocks before
  returning a connection. Every integration must configure a finite driver
  connection timeout. The trusted PostgreSQL child connector uses
  `connect_timeout=10`, `statement_timeout=90000`, and
  `lock_timeout=30000`, plus an idle-in-transaction timeout of 120 seconds.
  The real PostgreSQL integration DSN also configures bounded connection and
  server-side waits. These defaults are not automatically inherited by an
  arbitrary factory supplied to the optional global slot registry.

## Process containment and recovery boundaries

The process supervisor requires confirmation that the complete contained
process group/job has stopped before normal release.

On Linux, the trusted child installs `PR_SET_PDEATHSIG` and uses a dedicated
signal handler to kill its isolated process group. Tests exercise parent death,
spawning-thread death, and cleanup of an ordinary grandchild. This is process
group containment, **not a cgroup boundary**: a descendant that deliberately
creates a new session/process group can escape it.

On Windows, the trusted launcher places the suspended child into a Job Object
with `KILL_ON_JOB_CLOSE` before resuming it. Existing Windows tests cover Job
Object assignment ordering, rollback after launch failures, cancellation-driven
process-tree termination, and descendant-held-pipe cleanup. The branch now also
adds `test_owner_process_crash_closes_job_and_terminates_descendants`: it
abruptly terminates the launcher-owning helper and waits on retained process
handles for both the worker and its grandchild. The Windows owner-crash regression passed in CI run `51998666310` on commit
`7972f61975a8e2c9d7adae3df0a87db29723d554` (Windows platform baseline job).

Lease expiry is recovery from parent loss, not the primary child termination
mechanism. The coordinator's TTL must not be treated as proof that an orphaned
process has already stopped. Deployment environments must preserve the trusted
launcher and containment assumptions.

## Non-goals and safety

- No changes to queue task claims, task leases, fencing, retries, or recovery.
- No implicit reuse of a worker task DSN as the coordinator connection.
- No credentials in process specs, argv, reservation rows, reports, logs, or
  raised error messages.
- No automatic retry of child execution after reservation or launch failure.
- No fallback to a local counter when global coordination is unavailable.
- No production database migration, provider call, or deployment is performed
  by this implementation.
- No claim of global coordination across different databases or scope IDs.

## Validation

CI run `51729141760` on commit `a7dc64605ef6e842c9b337744efa8ec706a9e7e4`
completed successfully with all seven jobs:

1. Unit tests (1,273 tests).
2. Windows platform baseline.
3. Rootless Docker integration.
4. Real PostgreSQL integration on version 15.
5. Real PostgreSQL integration on version 16.
6. Real PostgreSQL integration on version 17.
7. Real PostgreSQL integration on version 18.

The PostgreSQL integration suite includes reservation concurrency, capacity
enforcement, expiry reclamation, generation fencing, TLS `verify-full` child
execution, and dispatcher-to-registry lifecycle coverage.

The feature remains opt-in and PR #51 remains a draft pending independent
review. Passing CI does not establish live provider or production database
operation, and does not authorize merge or deployment.


## Current-head validation — 2026-12-26

CI run `51998666310` on commit `7972f61975a8e2c9d7adae3df0a87db29723d554` completed successfully with all eight jobs: unit tests, Windows platform baseline, Linux ARM64 process containment, rootless Docker integration, and PostgreSQL integration on versions 15, 16, 17, and 18. The Windows platform baseline includes the owner-crash regression described above.

This validates the tested CI paths only. The global process-slot feature remains opt-in; PostgreSQL runtime activation, production migration, and deployment remain blocked by the documented operational prerequisites.
