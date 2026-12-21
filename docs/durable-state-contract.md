# Durable cross-run state contract

## Status

This document defines the storage contract and rollout gates for shared autonomous task execution state. SQLite remains the local reference backend. PostgreSQL queue, fenced run/artifact, approval, request-quota, token-budget, provider-journal, free-tier, and issue-intake adapters plus an eleven-migration checksum-verified runner are implemented and covered by real-server integration tests on PostgreSQL 15–18. The current migration chain includes durable provider dispatch-intent evidence and fail-closed recovery of reservations proven not to have been dispatched; see the [PostgreSQL operations runbook](postgresql-operations-runbook.md) for backup and restore procedures.

The explicit `orchestrator.ingest_issues` CLI supports both SQLite and opt-in PostgreSQL intake. PostgreSQL mode requires a DSN supplied through a named environment variable; migrations are applied only when the operator passes `--apply-migrations`. Intake only validates and enqueues issues: it does not claim tasks, invoke providers, or execute code. The CLI has dedicated tests for PostgreSQL selection, migration invocation, safe output, and enqueue-only behavior.

The PostgreSQL backend is opt-in: no hosted database service, account, credential, or provider is provisioned by the repository, and no autonomous worker is enabled. Its quota schema also protects monotonic provider/day request counters, permanent per-provider/model serialization rows, and the token-reservation lifecycle: active capacity is released only with a matching immutable terminal event. A configured external PostgreSQL service can provide shared durable state, but it still requires operator-managed access, backups, restore drills, and worker integration.

## Decision

Use a backend-neutral persistence boundary, with a transactional server database as the production shared-state target. PostgreSQL is the initial reference protocol because it provides transactions, row-level locking, uniqueness constraints, and durable server-side storage. The application must not depend on a particular hosted vendor.

Do not use GitHub Issues, labels, Actions cache, or Actions artifacts as a substitute for atomic queue leases or quota reservations. They do not provide the required transaction boundary across queue, run, approval, provider-request, and quota records.

## Required invariants

1. **One transaction boundary.** Queue claim/renew/reclaim/complete, run-state persistence, approval checks, provider request journaling, and token/request reservations that must agree are committed in one database transaction where the operation requires atomicity.
2. **Atomic claims.** Workers claim pending or expired tasks using a transaction and row-level locking (for PostgreSQL, `SELECT ... FOR UPDATE SKIP LOCKED` or an equivalent compare-and-set protocol). Two workers must never own the same live lease.
3. **Fencing.** Every successful claim/reclaim increments a monotonically increasing lease generation. Every heartbeat and state write supplies task ID, worker ID, and generation; stale generations are rejected even if a worker resumes after a long pause.
4. **Idempotent intake.** External issue identity and normalized task-body digest have a unique constraint. Repeated identical intake is a no-op; changed content is a conflict, not an overwrite.
5. **Atomic budget reservation.** Request/token budget reservations are made before provider I/O in a transaction. Unknown outcomes remain charged or reserved until explicit reconciliation; no automatic replay. Ordinary SQL cannot decrease/delete request counters, remove budget-serialization rows, or release an active token reservation without its matching terminal event.
6. **Append-only evidence.** Queue events, approvals, provider request events, reconciliation attestations, and learning evidence remain append-only at the database permission/constraint layer, not merely by convention in Python.
7. **No silent schema drift.** Schema migrations are versioned, serialized, forward-compatible only by explicit policy, and tested against the previous production schema before deployment.
8. **Least privilege.** Worker credentials are scoped to the required database and operations. Secrets are environment-injected; never written to task payloads, logs, artifacts, snapshots, or repository files.
9. **Fail closed.** Missing connectivity, stale schema, transaction conflicts beyond bounded handling, uncertain lease ownership, or unavailable budget state stop provider calls and task execution.
10. **Durable recovery.** Backups are encrypted, access-controlled, retention-bounded, and periodically restore-tested. A backup is recovery protection, not the live coordination mechanism.

## Interface boundary to extract

The backend-neutral protocols and PostgreSQL adapters are implemented for the following use cases; issue-source identity/digest tracking is implemented by the PostgreSQL intake adapter:

- `TaskQueueStore`: enqueue, claim, renew, assert ownership, complete/block/requeue, and event history.
- `RunStore`: save/load run state and immutable artifacts, including fenced save.
- `ApprovalStore`: append and query scope-bound decisions.
- `UsageStore`: atomic request/token reservation and settlement.
- `ProviderRequestJournal`: append request lifecycle and operator reconciliation records.
- `IntakeStore`: idempotent external-source identity and content-digest tracking, committed atomically with the queue task and enqueue event.
- `HandoffJournal`: globally ordered, append-only, hash-chained role-handoff evidence, verified before PostgreSQL worker dispatch.

SQLite implementations remain the local adapter. The remote adapter must implement the same observable semantics, not just the same method names. In particular, lease fencing and run persistence must share the same transaction/session; a pair of independent remote calls is not equivalent.

## Migration sequence

1. [x] Freeze core behavioral contracts with adapter tests using independent connections and concurrent workers. Selected shared behavioral contracts now run against SQLite and PostgreSQL; complete full cross-adapter parity remains open.
2. [x] Introduce narrow Python protocols and type queued controller resume against them while retaining SQLite implementations.
3. [x] Add PostgreSQL schema migrations and a checksum-verified, serialized migration runner.
4. [x] Implement transactional claim, lease-generation fencing, request/token budget reservations, and fenced run/artifact persistence.
5. [x] Port approvals, provider journal/reconciliation, free-tier evidence, atomic PostgreSQL issue-intake idempotency, and the explicit opt-in PostgreSQL ingestion CLI.
6. [x] Add PostgreSQL 15–18 integration coverage for concurrent claims, quota/token races, stale-worker fencing, crash recovery, ordered-prefix upgrades from every valid applied prefix (migrations 1–10), including the PostgreSQL handoff journal, migration rollback, backup/restore rehearsal, and concurrent duplicate issue ingestion. Complete any remaining SQLite/PostgreSQL shared adapter-conformance gaps.
7. [ ] Configure a hosted database only after the user explicitly selects a provider and supplies credentials through the platform's secret manager; no service or credentials are provisioned by this repository.
8. [ ] Enable manual worker dispatch only after operational restore drills, budget enforcement, least-privilege credentials, end-to-end worker integration, and operator stop controls are integrated and reviewed. Keep scheduled provider calls disabled.

## Acceptance gate for enabling GitHub Actions workers

- Two or more independent runners cannot claim the same live task.
- A stale worker cannot renew a lease or persist output after a reclaim.
- A process crash between reservation and provider response leaves a visible, non-replayable ambiguous request.
- Daily request and token limits remain correct under concurrent reservations.
- Repeated issue ingestion is idempotent across separate workflow runs.
- Queue, run, approval, and usage records survive runner destruction and a subsequent workflow run.
- A backup can be restored into a clean database and passes integrity plus application-level consistency checks.
- No provider request is made by CI or maintenance workflows.
- A human can disable dispatch and revoke worker credentials without merging code.

Until every gate passes, the GitHub Actions maintenance workflow remains read-only and no autonomous provider worker is enabled.
