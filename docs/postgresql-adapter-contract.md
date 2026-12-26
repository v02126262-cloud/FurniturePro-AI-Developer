# PostgreSQL Adapter Contract

**Status:** thirteen ordered, checksum-verified migration files and DB-API adapters for the current persistence domains are present. Migration 0013 adds a generation-fenced Docker recovery journal. A read-only PostgreSQL recovery verifier now checks required enabled guard triggers, generation/event integrity, and stable snapshots without resuming work; PostgreSQL 15–18 CI validation passed. Disposable CI applies the full migration sequence and runs real-server integration tests on PostgreSQL 15, 16, 17, and 18. An automated `pg_dump`/`pg_restore` rehearsal verifies the migration ledger/checksums and representative durable records on those versions. This is ephemeral CI evidence only: it is not production backup automation, a complete operator restore runbook, or a production-readiness claim. Supported historical upgrade paths from pre-ledger production schemas, integration of recovery journals into a supervised worker, complete cross-adapter conformance, and production operations remain open. See the [PostgreSQL operations runbook](postgresql-operations-runbook.md); it documents an operator procedure but does not provide production backup automation.

This document describes the observable persistence contract implemented by the SQLite and PostgreSQL adapters. It is intended to keep their transaction boundaries, fencing rules, append-only evidence, and failure semantics aligned.

## 1. Existing persistence domains

| Domain | Current tables | Required behavior |
|---|---|---|
| Run state | `task_runs`, `artifacts` | One run per task ID. Task specification and assignments are immutable after initial save. Workflow state may advance. Artifact IDs and artifact contents are immutable; saved artifacts cannot be removed. Artifacts reference their task run with RESTRICT semantics. |
| Work queue | `queued_tasks`, `queue_events` | Unique task ID; states are pending, claimed, completed, blocked. Claim increments attempts and records a lifecycle event. Only the current, unexpired lease owner may renew or finish. Requeue is an explicit audited action from blocked to pending. |
| Human approvals | `approval_events` | Append-only decisions bound to task ID, stage, actor, exact scope digest, decision, and timestamp. Stages currently include intake, plan, implementation, final_acceptance, sandbox_execution. |
| Request quota | `provider_daily_usage` | Atomic UTC-day counter keyed by provider and date. Reservation consumes a slot before provider I/O and remains counted even if the provider later fails. |
| Token budget | `provider_daily_token_events`, `provider_token_budget_limits`, `provider_token_reservations`, `provider_token_reservation_events` | Append-only policy and usage evidence. A reservation is a pre-call capacity hold, not a substitute for provider-reported usage. Actual token counts are always recorded even when they exceed the reservation; once recorded usage reaches or exceeds the daily limit, subsequent reservations fail closed. Every active reservation must have one matching start event by commit; each new `settled`/`unknown` terminal event references exact immutable token-usage evidence. A reservation is linked to its provider `attempt_id` where available. A `dispatch_intent` event is committed under the reservation lock immediately before adapter invocation; only an active reservation with no such marker may be released with a zero-token `not_sent` terminal. |
| Provider request journal | `provider_request_events`, `provider_request_reconciliations` | Persist a started event before quota preflight and network I/O; append exactly one terminal event; `not_sent` records a failed preflight before adapter invocation, while ambiguous transport outcomes remain unresolved and are not retried automatically. Reconciliation is a separate immutable operator attestation. |
| Provider telemetry | `provider_usage_events` | Append-only content-free usage facts; no prompts, outputs, credentials, or secrets. |
| Free-tier evidence | `free_tier_verifications` | Append-only operator verification history. Latest unknown, not-free, absent, or expired evidence blocks verified-free use. |
| Agent handoffs | `agent_handoff_events` | Globally ordered, idempotent, append-only role-handoff records with a SHA-256 predecessor chain; UPDATE, DELETE, and TRUNCATE are rejected by database triggers. |

## 2. Transaction boundaries that must remain atomic

The PostgreSQL implementation must preserve these units of work:

1. **Enqueue:** insert the queued task and its `enqueued` event in one transaction. Duplicate task IDs are rejected; an existing task is never overwritten.
2. **Claim/reclaim:** select one eligible pending or expired task, lock it, update ownership/lease/attempt count, and append `claimed` or `reclaimed` in one transaction. Use `FOR UPDATE SKIP LOCKED` so concurrent workers do not claim the same row.
3. **Lease renewal:** verify current ownership and a still-live lease, update the lease, and append `lease_renewed` in one transaction.
4. **Finish/requeue:** verify allowed source state and current lease/actor, update the task, and append the lifecycle event in one transaction.
5. **Fenced run persistence:** check current queue ownership and persist workflow/artifact changes in the same database transaction. A stale worker must not be able to commit output after its claim has expired or been superseded.
6. **Request quota:** atomically read/check/increment the provider's UTC-day counter. A failed or ambiguous outbound call does not refund the request slot.
7. **Token reservation/settlement:** lock the applicable budget state, account for outstanding reservations and recorded usage, and append reservation/settlement evidence atomically. The pre-call reservation is a capacity estimate; exact provider-reported usage remains authoritative even if it exceeds the reserved amount. Record the overrun rather than discarding it, then block later reservations when the daily limit is consumed. Crashes must not silently release reserved capacity. Recovery may release only stale reservations with no durable `dispatch_intent`; reservations with that marker remain held for exact settlement or conservative unknown-usage handling.
8. **Provider request lifecycle:** append the start marker before durable quota reservations; append `not_sent` if preflight fails before adapter invocation; commit the token reservation's `dispatch_intent` marker immediately before invoking the adapter; append terminal/reconciliation evidence under uniqueness and state checks.
9. **Approval and evidence writes:** append immutable decisions and evidence; never update or delete historical records through ordinary application paths.

## 3. PostgreSQL data and index guidance

- Use `timestamptz` for instants and compute quota dates in UTC. Do not rely on lexicographic ordering of arbitrary timestamp strings.
- Use `bigint GENERATED ... AS IDENTITY` (or an equivalent sequence) for event identifiers where the SQLite implementation uses autoincrement IDs. Keep externally meaningful IDs such as `task_id`, `artifact_id`, `attempt_id`, and `reservation_id` as explicit keys.
- Preserve the existing uniqueness rules: primary keys for task/artifact IDs, provider/date request quota, token reservation IDs, and reconciliation attempt IDs.
- Add indexes for queue eligibility/order, queue events by task and event ID, approvals by task/stage/event ID, token usage and reservations by provider/model/UTC date, request events by attempt/event ID, and latest free-tier evidence by provider/model/time/ID.
- Keep serialized task specification, workflow, and assignment data in a representation that preserves the current canonical serialization and digest semantics. A JSONB conversion must not silently change digest inputs or equality behavior.
- Enforce non-negative counters/token values and the current enumerated status/event values with database constraints.
- Enforce append-only guarantees against UPDATE, DELETE, and TRUNCATE for queue events, artifacts, approvals, token evidence, request journal/reconciliation, provider telemetry, free-tier evidence, and GitHub issue intake. Row-level triggers alone are insufficient because TRUNCATE bypasses them. The run/artifact invariants must also be protected at the persistence boundary, not only in application code.
- Add a schema-version/migration ledger and make each migration transactional where PostgreSQL permits it. Migration application must be serialized to prevent concurrent workers from applying the same version.

## 4. Fencing contract and remaining distributed-write gap

The repository now defines typed portable `FencedTaskQueueStore` and `FencedRunStore` contracts in `orchestrator/storage_interfaces.py`. The immutable claim identity carries task ID, worker ID, monotonically increasing lease generation, and lease expiry. Queue operations have explicit signatures. The SQLite and PostgreSQL queues satisfy the structural contract; tests verify generation-preserving renewal, generation-advancing reclaim, and stale-claim rejection.

`SQLiteFencedRunStoreAdapter` now binds the SQLite-specific same-file database argument behind the portable run-store protocol. It rejects split database paths at construction and delegates the actual claim check plus run/artifact writes to `SQLiteRunStore.save_if_claim_owned`, which performs them in one SQLite transaction. Contract tests verify protocol conformance and rejection of split databases.

The `PostgreSQLTaskQueue` in `orchestrator/postgresql_task_queue.py` accepts an injected DB-API connection factory, claims one eligible row using `FOR UPDATE SKIP LOCKED`, checks capability/role labels, increments lease generation and appends the lifecycle event in the same transaction. Production lease timestamps come from PostgreSQL; ownership checks read the database clock after acquiring the task-row lock. Enqueue, claim/reclaim, renewal, assertion, completion, blocking, requeue, and event-history operations use exact worker/generation checks. Multi-statement operations reject autocommit connections. Fake-connection and real-server integration tests cover SQL shape, concurrency, generation increments, expiry rejection, and transaction rollback.

The `PostgreSQLFencedRunStore` in `orchestrator/postgresql_fenced_run_store.py` locks the authoritative queue row, verifies task ID, worker ID, exact lease generation, and unexpired database lease, then persists the workflow snapshot and new immutable artifacts on that same connection and transaction. It rejects altered task specifications/assignments and artifact removal or mutation. It rechecks lease validity with PostgreSQL's `clock_timestamp()` immediately before commit and rolls back if the lease expired during persistence. Fake-connection tests verify protocol conformance, successful atomic writes, stale-generation rejection, expired-lease rejection (including expiry during the transaction), and task-ID mismatch rejection.

The PostgreSQL approval-ledger and daily request-quota adapters live in `orchestrator/postgresql_approvals.py` and `orchestrator/postgresql_quota_ledger.py`. Approval decisions use the append-only event table and preserve latest-decision-per-stage semantics, including exact scope digest matching. Request quota uses a single conditional `INSERT ... ON CONFLICT ... DO UPDATE ... WHERE requests < limit RETURNING requests` so concurrent workers cannot oversubscribe a provider/day limit. Fake-connection tests cover protocol conformance, scope validation, deny-overrides behavior, atomic upsert shape, and quota exhaustion rollback.

The `PostgreSQLHandoffJournal` stores artifact digests—not artifact text—in a global SHA-256 chain. A transaction-scoped advisory lock serializes concurrent writers, idempotency keys reject changed replays, and a read-only verifier checks sequence continuity, predecessor hashes, event hashes, and append-only trigger presence. Migration 0011 adds this ledger. Migration 0012 adds revisioned remediation-cycle snapshots, append-only events, immutable attempt indexes, and approval-bound dispatch receipts. Migration 0013 adds generation-fenced Docker recovery executions and append-only evidence. The PostgreSQL recovery adapter does not accept a caller-supplied lease clock: claim, reclaim, event, and terminal transitions use clock_timestamp() under row locks, while database triggers enforce database-clock expiry, maximum lease duration, and generation fencing. The bounded PostgreSQL worker API verifies this journal before claiming and after claiming a task.

The `PostgreSQLDailyTokenUsageLedger` in `orchestrator/postgresql_token_quota.py` serializes reserve/configure/settle/direct-record operations through a stable per-provider/model guard row locked with `SELECT ... FOR UPDATE`. Reservations count exact historical usage and outstanding reservations; unknown token usage fails closed. Reservation reads the latest append-only persisted daily policy under the same per-provider/model guard lock, so a long-lived gateway cannot bypass a subsequently lowered limit. Policy configuration and reservation are serialized; check-available responses report the effective persisted limit. Settlement appends exact or unknown usage and a matching reservation event, then releases the active reservation in one transaction. The token ledger also appends a row-locked `dispatch_intent` before adapter invocation. Stale reservations can be recovered only when that marker is absent: the recovery transaction appends a zero-token `not_sent` terminal and deletes the active row. A marker-bearing reservation is never auto-released. Legacy or unlinked reservations without an `attempt_id` are also retained fail-closed because their pre-migration dispatch state cannot be proven. SQLite uses `BEGIN IMMEDIATE`; PostgreSQL locks the reservation row and provider/model budget guard, so dispatch marking and release serialize. Fake-connection, shared-contract, and real-server tests cover policy updates, reservation accounting, unknown-usage blocking, budget exhaustion, and settlement.

PostgreSQL adapters for provider request lifecycle, operator reconciliation, content-free telemetry, and free-tier verification live in `orchestrator/postgresql_provider_usage.py` and `orchestrator/postgresql_free_tier_registry.py`. Request start and terminal events are separate append-only rows; `not_sent` is conclusive preflight evidence excluded from manual reconciliation; the start row is locked before terminal/reconciliation decisions, and an operator reconciliation permanently closes the attempt so a late worker cannot append a contradictory terminal event. Partial unique indexes enforce one start and one terminal event per attempt. Usage telemetry stores only bounded metadata and exact provider-reported token counts. Free-tier evidence is append-only, source-attributed, and fails closed when absent, non-free, future-dated, or expired. Fake-connection tests cover protocol conformance and core event/evidence flows.

The PostgreSQL adapters are implemented and covered by disposable real-server CI, but the backend is not deployed or production-ready. No hosted database, credentials, worker service, or autonomous dispatch is provisioned by this repository. Historical upgrade paths, a complete operator backup/restore runbook, broader failure-injection coverage, and end-to-end worker integration remain open. A worker ID or timestamp alone is not a robust fencing token.

## 5. Ordered migration history

`migrations/postgresql/0001_core_persistence.sql` establishes the first PostgreSQL schema slice:

- A version ledger and transaction-scoped advisory lock for serialized migration application.
- Queue task rows with typed timestamps, monotonic fencing generation, lease-state constraints, and pending/expired-lease indexes.
- Lifecycle events with identity keys, task ordering index, and database-enforced append-only trigger.
- Run snapshots with canonical JSON retained as text to avoid silently changing existing serialization/digest semantics.
- Immutable artifacts with task foreign key, uniqueness, lookup index, and database-enforced append-only trigger.

The migration is transactional and intended for a fresh PostgreSQL database. Disposable CI applies it against real PostgreSQL 15–18 servers as the first step of the complete migration chain; this is integration evidence, not a production database deployment.



`migrations/postgresql/0002_approval_quota_provider_ledgers.sql` adds:

- Append-only, exact-scope human approvals.
- Atomic provider/day request counters.
- Exact-token usage events, immutable budget policy history, active reservations, and append-only reservation events.
- A stable per-provider/model guard row used by the implemented adapters to serialize policy changes, reservations, direct usage writes, and settlements.
- Provider request start/terminal events, a unique start and unique terminal event per attempt, and immutable operator reconciliation.
- Content-free provider telemetry and append-only free-tier verification evidence.

The migration uses the same global advisory lock as migration 0001. The request-quota adapter uses a conditional atomic upsert that increments only while below the supplied limit. Token reservation, policy configuration, usage recording, and settlement use the stable provider/model guard row in the same transaction as their writes.



`migrations/postgresql/0003_github_issue_intake.sql` adds the append-only GitHub source-identity ledger. It records repository/issue identity, normalized task digest, deterministic queue task ID, title, URL, and accepted timestamp. Its deferred foreign key allows the source identity row, queue task, and enqueue event to commit atomically; duplicate source identities are handled idempotently and changed content remains a conflict.

`migrations/postgresql/0004_immutable_schema_migration_ledger.sql` adds database triggers rejecting UPDATE, DELETE, and TRUNCATE against `schema_migrations`. The migration runner may append the new version row, but ordinary SQL cannot rewrite or remove applied checksum evidence.

`migrations/postgresql/0005_require_exact_metered_token_counts.sql` tightens the token-event shape constraint: metered rows require both exact non-negative token counts, while explicitly unmetered rows require both counts to be NULL. The explicit `IS NOT NULL` predicates avoid PostgreSQL CHECK's three-valued-logic acceptance of UNKNOWN. A preflight block rejects legacy rows that do not satisfy the new shape before attempting to add the constraint; it never rewrites or deletes append-only evidence. Before upgrading a database with migration 0002 already applied, inspect incompatible rows with:

```sql
SELECT provider_id, model_id, utc_date, input_tokens, output_tokens, metered
FROM provider_daily_token_events
WHERE (metered = true AND (
        input_tokens IS NULL OR output_tokens IS NULL
        OR input_tokens < 0 OR output_tokens < 0
      ))
   OR (metered = false AND (
        input_tokens IS NOT NULL OR output_tokens IS NOT NULL
      ))
ORDER BY provider_id, model_id, utc_date, event_id;
```

If this query returns rows, do not bypass the append-only trigger or invent token counts. Reconcile the original usage from authoritative provider evidence using a separately reviewed, auditable recovery procedure before retrying the migration. The migration intentionally stops rather than silently discarding partial usage evidence.

`orchestrator/postgresql_migrations.py` now applies migrations through a checksum-aware runner. It computes SHA-256 from the exact UTF-8 migration bytes, verifies every previously applied version/name/checksum, rejects unknown versions and checksum drift, serializes application with the global advisory lock, and inserts the migration ledger row in the same transaction as the migration SQL. The runner fails closed on a legacy ledger without the checksum column. Real PostgreSQL integration tests verify fresh application, idempotent reapplication, checksum-drift rejection, ledger-gap rejection, and transactional rollback after a deliberately failed migration. The runner validates the complete applied migration prefix before changing the database; it never tries to repair a missing earlier version automatically.


`migrations/postgresql/0006_protect_append_only_ledgers_from_truncate.sql` adds statement-level `BEFORE TRUNCATE` triggers to every append-only evidence table already protected against row-level updates and deletes. The migration preflights the required tables, verifies migration 0005 identity, and uses the same transaction-scoped advisory lock. This closes the ordinary SQL `TRUNCATE` bypass; superusers and owners able to disable triggers remain privileged operators and must be governed by least-privilege database roles.


`migrations/postgresql/0007_protect_quota_state_and_reservation_lifecycle.sql` protects mutable quota state from rollback. Request counters may only increase under their existing provider/day key and cannot be deleted or truncated. The per-provider/model budget-guard rows are permanent serialization locks and cannot be updated, deleted, or truncated. Active token reservations cannot be updated or truncated, and deletion requires a matching immutable terminal event. The migration preflights historical reservation/event consistency before creating unique start/terminal indexes and insert/delete guards; it fails with an explicit migration error rather than silently accepting or rewriting inconsistent rows.

`migrations/postgresql/0008_link_reservation_terminals_to_usage.sql` strengthens the reservation lifecycle without rewriting old records. A deferred constraint trigger requires every newly inserted active reservation to have a matching `reserved` event at transaction commit. New `settled`/`unknown` events must reference one immutable `provider_daily_token_events.event_id`; trigger validation verifies provider/model/day identity, exact token totals for metered settlements, and the explicit unmetered shape for unknown outcomes. Legacy terminal events retain a NULL link and are not rewritten.

## 6. Implementation status and remaining gates

Do not call the PostgreSQL backend production-ready until all of the following gates are met:

- [x] Versioned PostgreSQL migrations matching the current data model and documented invariants.
- [x] PostgreSQL adapters for queue, fenced run/artifact, approvals, request quota, token budget, provider request/usage journal, free-tier evidence, and issue intake are exercised against real PostgreSQL 15–18 in disposable CI. This does not establish production readiness or coverage of every failure mode.
- [x] A single transaction boundary for lease fencing plus run/artifact persistence.
- [x] Integration tests for competing claims, lease expiry/reclaim, stale-generation writes, quota races, token reservation races, duplicate terminal events, migration crash rollback, and immutable ledgers.
- [x] Apply all thirteen migrations from an empty PostgreSQL schema on versions 15–18; verify idempotence, checksum drift, ledger gaps, and atomic rollback of a deliberately failed migration.
- [ ] Define supported upgrade paths from every prior schema version and rehearse each upgrade path. The current disposable CI backup/restore test covers representative data restoration, not every historical upgrade path or production operations.
- [ ] Complete the full shared behavioral contract suite across SQLite and PostgreSQL. Shared contracts now also cover repository-scoped issue intake, repeated imports, changed-body conflicts, cross-repository issue-number isolation, and preservation of task scheduling metadata. Complete parity remains open.
- [ ] Explicit operator-provisioned connection configuration and secret handling. No hosted database or credentials are provisioned by this project automatically.

The full thirteen-migration chain and current adapter slices are verified in disposable CI services on PostgreSQL 15–18, including selected concurrent-connection cases. The integration suite also starts from each valid applied migration prefix (versions 1 through 12) and upgrades it to the latest version in an isolated schema; this rehearses repository-defined forward prefixes, not every historical deployed production schema. The migration policy is forward-only: no automatic destructive down-migrations. Before an upgrade, an operator must take and verify a restorable backup; if an upgrade fails, the transaction is rolled back and the operator investigates. If a committed migration must be reversed, restore the verified pre-upgrade backup into a controlled recovery environment or ship a reviewed forward corrective migration. Never edit an applied migration or delete its ledger row to force a downgrade. The disposable backup/restore rehearsal now runs in CI on PostgreSQL 15–18 and checks the migration ledger/checksums plus representative durable records. It does not automate production backups or cover every historical upgrade path. The operator-led backup and restore procedure is documented in [PostgreSQL operations runbook](postgresql-operations-runbook.md). Supported upgrade paths, additional cross-process races, crash/restart recovery, and production restore operations remain required before production use.
