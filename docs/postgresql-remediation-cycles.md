# PostgreSQL remediation-cycle persistence

## Scope

Migration `0011_durable_remediation_cycles.sql` and
`PostgreSQLRemediationCycleStore` provide a PostgreSQL implementation of the
durable remediation-cycle contract introduced by the SQLite adapter.

The adapter persists validated cycle snapshots, revisioned state, append-only
cycle events, immutable attempt indexes, dispatch receipts, and dispatch
events. It does not generate approvals, call providers, start workers, execute
code, or advance the parent workflow.

## Transaction and approval boundary

The cycle store, `PostgreSQLTaskQueue`, and `PostgreSQLApprovalLedger` must
be constructed with the exact same connection-factory object. This explicit
identity check prevents the adapter from pretending that independent database
connections or DSNs form one atomic persistence boundary.

A first-time dispatch runs in one PostgreSQL transaction:

1. Lock and verify the immutable remediation-attempt index and its SHA-256.
2. Lock and validate the parent-cycle snapshot and current pending attempt.
3. Read the latest human `intake` approval and require its exact task-scope
   fingerprint.
4. Insert the pending queue task and append-only `enqueued` queue event.
5. Insert the immutable dispatch receipt and matching dispatch event.
6. Read back the queue row and commit.

A repeated dispatch returns the existing task only if its spec digest,
parent/attempt linkage, receipt, and single dispatch event all match. A task-ID
collision without a receipt fails closed. PostgreSQL row locks serialize
competing dispatches.

Cycle updates use `SELECT ... FOR UPDATE`, expected-revision comparison, and
append-only event insertion in one transaction. Attempt records are immutable
and only appended. Audit updates must equal the deterministic result derived
from a fresh `AuditHandoff`; terminal cycles cannot be reopened.

## Schema protections

Migration 0011 adds database-level guards for:

- exact one-step revision increments;
- cycle-event payload matching the current snapshot revision;
- append-only cycle, attempt, dispatch, and event records;
- immutable attempt IDs and digests;
- dispatch-event matching against its immutable receipt;
- foreign-key retention of parent cycles and attempts.

The migration runner verifies the contiguous migration sequence and immutable
SHA-256 migration ledger. Migration 0011 depends on migration 0010.

## Validation and remaining gates

Real PostgreSQL integration tests cover create/replay, fresh-audit revision
updates, terminal-cycle rejection, exact-scope approval, dispatch idempotency,
latest rejected approval, and concurrent dispatch. CI must pass on PostgreSQL
15, 16, 17, and 18 before this adapter is considered validated.

The adapter is not production-enabled by this PR. Operational rollout still
requires backup/restore drills, migration rehearsal against a production-like
database, monitoring/alerting for failed dispatch and migration drift, and
supervisor recovery tests. SQLite remains supported; this change does not
remove or migrate existing SQLite data.
