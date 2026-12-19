# Durable cross-run state contract

## Status

This document defines the storage contract required before GitHub Actions workers may share autonomous task execution state. It is an architecture decision, not a connected backend. No database service, account, credential, or provider is provisioned by this change.

The current SQLite stores remain the reference implementation for local development and tests. A runner-local SQLite file, backup archive, GitHub Actions cache, or workflow artifact is not a shared transactional database.

## Decision

Use a backend-neutral persistence boundary, with a transactional server database as the production shared-state target. PostgreSQL is the initial reference protocol because it provides transactions, row-level locking, uniqueness constraints, and durable server-side storage. The application must not depend on a particular hosted vendor.

Do not use GitHub Issues, labels, Actions cache, or Actions artifacts as a substitute for atomic queue leases or quota reservations. They do not provide the required transaction boundary across queue, run, approval, provider-request, and quota records.

## Required invariants

1. **One transaction boundary.** Queue claim/renew/reclaim/complete, run-state persistence, approval checks, provider request journaling, and token/request reservations that must agree are committed in one database transaction where the operation requires atomicity.
2. **Atomic claims.** Workers claim pending or expired tasks using a transaction and row-level locking (for PostgreSQL, `SELECT ... FOR UPDATE SKIP LOCKED` or an equivalent compare-and-set protocol). Two workers must never own the same live lease.
3. **Fencing.** Every successful claim/reclaim increments a monotonically increasing lease generation. Every heartbeat and state write supplies task ID, worker ID, and generation; stale generations are rejected even if a worker resumes after a long pause.
4. **Idempotent intake.** External issue identity and normalized task-body digest have a unique constraint. Repeated identical intake is a no-op; changed content is a conflict, not an overwrite.
5. **Atomic budget reservation.** Request/token budget reservations are made before provider I/O in a transaction. Unknown outcomes remain charged or reserved until explicit reconciliation; no automatic replay.
6. **Append-only evidence.** Queue events, approvals, provider request events, reconciliation attestations, and learning evidence remain append-only at the database permission/constraint layer, not merely by convention in Python.
7. **No silent schema drift.** Schema migrations are versioned, serialized, forward-compatible only by explicit policy, and tested against the previous production schema before deployment.
8. **Least privilege.** Worker credentials are scoped to the required database and operations. Secrets are environment-injected; never written to task payloads, logs, artifacts, snapshots, or repository files.
9. **Fail closed.** Missing connectivity, stale schema, transaction conflicts beyond bounded handling, uncertain lease ownership, or unavailable budget state stop provider calls and task execution.
10. **Durable recovery.** Backups are encrypted, access-controlled, retention-bounded, and periodically restore-tested. A backup is recovery protection, not the live coordination mechanism.

## Interface boundary to extract

The first implementation should define protocols around existing use cases rather than rewrite every SQLite query at once:

- `TaskQueueStore`: enqueue, claim, renew, assert ownership, complete/block/requeue, and event history.
- `RunStore`: save/load run state and immutable artifacts, including fenced save.
- `ApprovalStore`: append and query scope-bound decisions.
- `UsageStore`: atomic request/token reservation and settlement.
- `ProviderRequestJournal`: append request lifecycle and operator reconciliation records.
- `IntakeStore`: idempotent external-source identity and content-digest tracking.

SQLite implementations remain the local adapter. The remote adapter must implement the same observable semantics, not just the same method names. In particular, lease fencing and run persistence must share the same transaction/session; a pair of independent remote calls is not equivalent.

## Migration sequence

1. Freeze the behavioral contract with adapter conformance tests using two independent connections and concurrent workers.
2. Introduce narrow Python protocols and type the controller/gateway against them while retaining SQLite implementations.
3. Add a PostgreSQL schema and migration runner with explicit schema versioning.
4. Implement transactional claim, fencing, budget reservation, and fenced run persistence first.
5. Port approvals, provider journal/reconciliation, and issue-intake idempotency.
6. Run the same conformance suite against SQLite and PostgreSQL; add crash/restart and concurrent-claim tests.
7. Configure a hosted database only after the user explicitly selects a provider and supplies credentials through the platform's secret manager.
8. Enable a manual worker dispatch first. Keep scheduled provider calls disabled until restore drills, concurrency tests, budget enforcement, and operator stop controls pass.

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
