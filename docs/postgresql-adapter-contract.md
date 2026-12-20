# PostgreSQL Adapter Contract (Design Draft)

**Status:** two transactional migrations and DB-API adapters for the current persistence domains are implemented. Disposable CI applies migrations and runs real-server integration tests on PostgreSQL 15, 16, 17, and 18. An automated `pg_dump`/`pg_restore` rehearsal verifies the migration ledger/checksums and representative durable records on those versions. This is ephemeral CI evidence only: it is not production backup automation, a complete operator restore runbook, or a production-readiness claim. Supported upgrade paths, broader crash/restart recovery, and SQLite/PostgreSQL adapter-conformance coverage remain open.

This document records the persistence behavior that a future PostgreSQL adapter must preserve. It is based on the current SQLite implementations in `orchestrator/storage.py`, `task_queue.py`, `approvals.py`, `quota_ledger.py`, `token_quota.py`, `provider_usage.py`, and `free_tier_registry.py`.

## 1. Existing persistence domains

| Domain | Current tables | Required behavior |
|---|---|---|
| Run state | `task_runs`, `artifacts` | One run per task ID. Task specification and assignments are immutable after initial save. Workflow state may advance. Artifact IDs and artifact contents are immutable; saved artifacts cannot be removed. Artifacts reference their task run with RESTRICT semantics. |
| Work queue | `queued_tasks`, `queue_events` | Unique task ID; states are pending, claimed, completed, blocked. Claim increments attempts and records a lifecycle event. Only the current, unexpired lease owner may renew or finish. Requeue is an explicit audited action from blocked to pending. |
| Human approvals | `approval_events` | Append-only decisions bound to task ID, stage, actor, exact scope digest, decision, and timestamp. Stages currently include intake, plan, implementation, final_acceptance, sandbox_execution. |
| Request quota | `provider_daily_usage` | Atomic UTC-day counter keyed by provider and date. Reservation consumes a slot before provider I/O and remains counted even if the provider later fails. |
| Token budget | `provider_daily_token_events`, `provider_token_budget_limits`, `provider_token_reservations`, `provider_token_reservation_events` | Append-only policy and usage evidence. Reservation is atomic against the daily limit. Exact usage is settled once; unknown usage is recorded as unmetered and must fail closed for later token-budgeted calls. |
| Provider request journal | `provider_request_events`, `provider_request_reconciliations` | Persist a started event before network I/O; append exactly one terminal event; ambiguous transport outcomes are not retried automatically. Reconciliation is a separate immutable operator attestation. |
| Provider telemetry | `provider_usage_events` | Append-only content-free usage facts; no prompts, outputs, credentials, or secrets. |
| Free-tier evidence | `free_tier_verifications` | Append-only operator verification history. Latest unknown, not-free, absent, or expired evidence blocks verified-free use. |

## 2. Transaction boundaries that must remain atomic

The PostgreSQL implementation must preserve these units of work:

1. **Enqueue:** insert the queued task and its `enqueued` event in one transaction. Duplicate task IDs are rejected; an existing task is never overwritten.
2. **Claim/reclaim:** select one eligible pending or expired task, lock it, update ownership/lease/attempt count, and append `claimed` or `reclaimed` in one transaction. Use `FOR UPDATE SKIP LOCKED` so concurrent workers do not claim the same row.
3. **Lease renewal:** verify current ownership and a still-live lease, update the lease, and append `lease_renewed` in one transaction.
4. **Finish/requeue:** verify allowed source state and current lease/actor, update the task, and append the lifecycle event in one transaction.
5. **Fenced run persistence:** check current queue ownership and persist workflow/artifact changes in the same database transaction. A stale worker must not be able to commit output after its claim has expired or been superseded.
6. **Request quota:** atomically read/check/increment the provider's UTC-day counter. A failed or ambiguous outbound call does not refund the request slot.
7. **Token reservation/settlement:** lock the applicable budget state, account for outstanding reservations and recorded usage, and append reservation/settlement evidence atomically. Crashes must not silently release reserved capacity.
8. **Provider request lifecycle:** append the start marker before network I/O; append terminal/reconciliation evidence under uniqueness and state checks.
9. **Approval and evidence writes:** append immutable decisions and evidence; never update or delete historical records through ordinary application paths.

## 3. PostgreSQL data and index guidance

- Use `timestamptz` for instants and compute quota dates in UTC. Do not rely on lexicographic ordering of arbitrary timestamp strings.
- Use `bigint GENERATED ... AS IDENTITY` (or an equivalent sequence) for event identifiers where the SQLite implementation uses autoincrement IDs. Keep externally meaningful IDs such as `task_id`, `artifact_id`, `attempt_id`, and `reservation_id` as explicit keys.
- Preserve the existing uniqueness rules: primary keys for task/artifact IDs, provider/date request quota, token reservation IDs, and reconciliation attempt IDs.
- Add indexes for queue eligibility/order, queue events by task and event ID, approvals by task/stage/event ID, token usage and reservations by provider/model/UTC date, request events by attempt/event ID, and latest free-tier evidence by provider/model/time/ID.
- Keep serialized task specification, workflow, and assignment data in a representation that preserves the current canonical serialization and digest semantics. A JSONB conversion must not silently change digest inputs or equality behavior.
- Enforce non-negative counters/token values and the current enumerated status/event values with database constraints.
- Make append-only guarantees enforceable by database permissions and/or triggers for queue events, approvals, token evidence, request journal/reconciliation, provider telemetry, and free-tier evidence. The run/artifact invariants must also be protected at the persistence boundary, not only in application code.
- Add a schema-version/migration ledger and make each migration transactional where PostgreSQL permits it. Migration application must be serialized to prevent concurrent workers from applying the same version.

## 4. Fencing contract and remaining distributed-write gap

The repository now defines typed portable `FencedTaskQueueStore` and `FencedRunStore` contracts in `orchestrator/storage_interfaces.py`. The immutable claim identity carries task ID, worker ID, monotonically increasing lease generation, and lease expiry. Queue operations have explicit signatures. The SQLite queue satisfies the structural contract; tests verify that renewal preserves a generation, reclaim advances it, and stale completion is rejected.

`SQLiteFencedRunStoreAdapter` now binds the SQLite-specific same-file database argument behind the portable run-store protocol. It rejects split database paths at construction and delegates the actual claim check plus run/artifact writes to `SQLiteRunStore.save_if_claim_owned`, which performs them in one SQLite transaction. Contract tests verify protocol conformance and rejection of split databases.

The initial `PostgreSQLTaskQueue` implementation exists in `orchestrator/postgresql_task_queue.py`. It accepts an injected DB-API connection factory (so the repository does not force-install a PostgreSQL driver), claims one eligible row using `LIMIT 1 FOR UPDATE SKIP LOCKED`, checks capability/role labels in the query, increments the generation in the same transaction, and writes the lifecycle event atomically. Renewal, assertion, completion, blocking, enqueue, read, and event-history operations use row locks and exact worker/generation checks. The adapter is structurally compatible with `FencedTaskQueueStore` and has fake-connection tests for SQL shape, generation increments, renewal, expiry rejection, and transaction handling.

The initial `PostgreSQLFencedRunStore` implementation now exists in `orchestrator/postgresql_fenced_run_store.py`. It locks the authoritative queue row, verifies task ID, worker ID, exact lease generation, and unexpired database lease, then persists the workflow snapshot and new immutable artifacts on that same connection and transaction. It rejects altered task specifications/assignments and artifact removal or mutation. It rechecks lease validity with PostgreSQL's `clock_timestamp()` immediately before commit and rolls back if the lease expired during persistence. Fake-connection tests verify protocol conformance, successful atomic writes, stale-generation rejection, expired-lease rejection (including expiry during the transaction), and task-ID mismatch rejection.

Initial PostgreSQL adapters for the approval ledger and daily request quota now exist in `orchestrator/postgresql_approvals.py` and `orchestrator/postgresql_quota_ledger.py`. Approval decisions use the append-only event table and preserve latest-decision-per-stage semantics, including exact scope digest matching. Request quota uses a single conditional `INSERT ... ON CONFLICT ... DO UPDATE ... WHERE requests < limit RETURNING requests` so concurrent workers cannot oversubscribe a provider/day limit. Fake-connection tests cover protocol conformance, scope validation, deny-overrides behavior, atomic upsert shape, and quota exhaustion rollback.

The initial `PostgreSQLDailyTokenUsageLedger` now exists in `orchestrator/postgresql_token_quota.py`. It serializes reserve/configure/settle/direct-record operations through a stable per-provider/model guard row locked with `SELECT ... FOR UPDATE`. Reservations count both exact historical usage and outstanding reservations; unknown token usage fails closed. Settlement appends exact or unknown usage and a matching reservation event, then releases the active reservation in one transaction. Fake-connection tests cover protocol conformance, reservation accounting, unknown-usage blocking, budget exhaustion, and settlement.

Initial PostgreSQL adapters for provider request lifecycle, operator reconciliation, content-free telemetry, and free-tier verification now exist in `orchestrator/postgresql_provider_usage.py` and `orchestrator/postgresql_free_tier_registry.py`. Request start and terminal events are separate append-only rows; the start row is locked before terminal/reconciliation decisions, while partial unique indexes enforce one start and one terminal event per attempt. Usage telemetry stores only bounded metadata and exact provider-reported token counts. Free-tier evidence is append-only, source-attributed, and fails closed when absent, non-free, future-dated, or expired. Fake-connection tests cover protocol conformance and core event/evidence flows.

These are initial adapter slices, not a production-ready PostgreSQL backend. Migration execution; real-server integration; and controller/worker migration to the portable boundary remain open. A worker ID or timestamp alone is not a robust fencing token.

## 5. Initial migration scope

`migrations/postgresql/0001_core_persistence.sql` establishes the first PostgreSQL schema slice:

- A version ledger and transaction-scoped advisory lock for serialized migration application.
- Queue task rows with typed timestamps, monotonic fencing generation, lease-state constraints, and pending/expired-lease indexes.
- Lifecycle events with identity keys, task ordering index, and database-enforced append-only trigger.
- Run snapshots with canonical JSON retained as text to avoid silently changing existing serialization/digest semantics.
- Immutable artifacts with task foreign key, uniqueness, lookup index, and database-enforced append-only trigger.

The migration is transactional and intended for a fresh PostgreSQL database. The SQL has not been applied to PostgreSQL in this repository; static tests are not a substitute for server-side migration and concurrency tests.



`migrations/postgresql/0002_approval_quota_provider_ledgers.sql` adds:

- Append-only, exact-scope human approvals.
- Atomic provider/day request counters.
- Exact-token usage events, immutable budget policy history, active reservations, and append-only reservation events.
- A stable per-provider/model guard row. A future adapter must create it if absent and lock it with `SELECT ... FOR UPDATE` before reading usage/reservations or changing the policy, serializing concurrent reservations safely.
- Provider request start/terminal events, a unique start and unique terminal event per attempt, and immutable operator reconciliation.
- Content-free provider telemetry and append-only free-tier verification evidence.

The migration uses the same global advisory lock as migration 0001. The request quota adapter can use a conditional atomic upsert that increments only while below the supplied limit. Reservation settlement must lock the same provider/model guard row before inserting exact or unknown usage and releasing the active reservation. These are required adapter transaction patterns, not implemented adapter code.

`orchestrator/postgresql_migrations.py` now applies migrations through a checksum-aware runner. It computes SHA-256 from the exact UTF-8 migration bytes, verifies every previously applied version/name/checksum, rejects unknown versions and checksum drift, serializes application with the global advisory lock, and inserts the migration ledger row in the same transaction as the migration SQL. The runner fails closed on a legacy ledger without the checksum column. Real PostgreSQL integration tests verify fresh application, idempotent reapplication, checksum-drift rejection, ledger-gap rejection, and transactional rollback after a deliberately failed migration. The runner validates the complete applied migration prefix before changing the database; it never tries to repair a missing earlier version automatically.

## 6. Implementation and verification gates

Do not call the PostgreSQL backend complete until all of the following exist:

- Versioned PostgreSQL migrations matching the current data model and documented invariants.
- PostgreSQL adapters now exist for queue, fenced run/artifact, approvals, request quota, token budget, provider request/usage journal, and free-tier evidence. Current adapter behavior is exercised on PostgreSQL 16 in CI; this does not establish production readiness or coverage of every failure mode.
- A single transaction boundary for lease fencing plus run/artifact persistence.
- Concurrent integration tests for competing claims, lease expiry/reclaim, stale-generation writes, quota races, token reservation races, duplicate terminal events, and immutable ledgers.
- [x] Apply migrations from an empty PostgreSQL 16 schema and verify idempotence, checksum drift, ledger gaps, and atomic rollback of a deliberately failed migration.
- [ ] Define supported upgrade paths from every prior schema version and rehearse each upgrade path. The current disposable CI backup/restore test covers representative data restoration, not every historical upgrade path or production operations.
- Adapter contract tests that run the same behavioral suite against SQLite and PostgreSQL.
- Explicit operator-provisioned connection configuration and secret handling. No hosted database or credentials are provisioned by this project automatically.

PostgreSQL 16 migration application and the current adapter slices are verified in a disposable CI service, including selected concurrent-connection cases. The migration policy is forward-only: no automatic destructive down-migrations. Before an upgrade, an operator must take and verify a restorable backup; if an upgrade fails, the transaction is rolled back and the operator investigates. If a committed migration must be reversed, restore the verified pre-upgrade backup into a controlled recovery environment or ship a reviewed forward corrective migration. Never edit an applied migration or delete its ledger row to force a downgrade. The disposable backup/restore rehearsal now runs in CI on PostgreSQL 15–18 and checks the migration ledger/checksums plus representative durable records. It does not automate production backups, prove a full operator runbook, or cover every historical upgrade path. Supported upgrade paths, additional cross-process races, crash/restart recovery, and production restore operations remain required before production use.
