# Docker create-attempt outbox migration plan

Status: design only. No schema change or runtime delivery worker is implemented by this document.

## Scope and safety boundary

The outbox is a durable hand-off mechanism between the primary create-attempt journal and the supplemental observation journal. It is not Docker lifecycle authorization, does not retry Docker create, and does not authorize start, stop, remove, or cleanup operations. The existing diagnostic auditor remains read-only. This plan does not enable Docker execution.

## Existing invariants to preserve

- Create intents and first resolutions are append-only and protected by immutable triggers.
- A resolution is one-shot per attempt_id; exact evidence replay is idempotent and a conflicting replay fails closed.
- The supplemental observation journal is append-only and can contain multiple observations for one attempt.
- Supplemental observation IDs are stable caller-supplied 32-character lowercase hexadecimal values; exact duplicate replay is idempotent and conflicting replay fails closed.
- The two SQLite files do not share a transaction or an atomic snapshot.
- Older databases may have no outbox objects. Startup must distinguish a known legacy schema from an unknown or partially modified schema; it must never silently bless unexpected objects.

## Proposed primary-journal schema

Add a STRICT outbox table. SQLite STRICT tables require SQLite 3.37.0 or newer; migration must check `sqlite3.sqlite_version_info` before any schema mutation and fail closed below `(3, 37, 0)`. The current CI pins Python 3.12 but does not declare a separate runtime SQLite floor, so compatibility must be established explicitly before implementation:

- event_id TEXT PRIMARY KEY: stable 32-character lowercase hexadecimal ID.
- attempt_id TEXT NOT NULL REFERENCES docker_create_attempts(attempt_id).
- event_type TEXT NOT NULL CHECK(event_type = 'create_resolution').
- payload_json TEXT NOT NULL: canonical JSON encoding of the immutable resolution evidence.
- payload_sha256 TEXT NOT NULL: lowercase SHA-256 of the canonical UTF-8 payload.
- created_at INTEGER NOT NULL CHECK(created_at >= 0).

Protect the table with BEFORE UPDATE and BEFORE DELETE abort triggers. Delivery state must not mutate this row. Store acknowledgements in a separate append-only table with a unique event_id, acknowledgement timestamp, and validated target-journal identity. Acknowledgements also receive immutable triggers.

The event ID must be deterministically derived from the resolution identity (or be persisted as part of the resolution transaction); it must not be freshly generated on each retry. The event payload must include every semantic field needed to reconstruct the corresponding supplemental observation, excluding observation-only metadata such as operator reason if that metadata was not part of the original resolution. The mapping must be explicit and versioned.

### Version 1 resolution-to-observation mapping

For the existing one-shot resolution model, version 1 uses the globally unique `attempt_id` as both the outbox `event_id` and supplemental `observation_id`. This is deterministic and does not generate a new identity on retry. This version-1 identity mapping assumes one primary create-attempt journal is paired with a given supplemental observation journal; if multiple primary journals can share one supplemental journal, the event/observation ID must instead be a deterministic namespaced digest of a stable primary-journal identity and attempt_id, and that topology must be validated before enabling delivery. The mapping is exact and fixed:

- `attempt_id` → `attempt_id`
- `status` → `status`
- `container_id` → the sole candidate ID when status is `matched`; otherwise `null`
- `candidate_ids_json` → parsed and validated candidate list, preserved exactly as semantic evidence and re-encoded as the canonical compact JSON array for the observation payload. In particular, retain candidate IDs on `ambiguous` resolutions; do not erase partial or conflicting inventory evidence.
- `inventory_complete` → `inventory_complete`
- `observed_daemon_id` → `observed_daemon_id`
- `resolved_at` → `observed_at`
- `source` → fixed literal `resolver`
- `reason` → fixed empty string

The mapping must validate the resolution row's status/container/candidate invariants before delivery. The supplemental journal's evidence digest is computed using its existing canonical JSON algorithm after mapping. The outbox payload format carries an explicit integer schema version; an unknown version is rejected, never guessed. This mapping does not claim that a supplemental observation existed before delivery.

The acknowledgement's target identity must not be a filesystem path (paths can move and aliases can refer to the same database). Before delivery is implemented, define a stable journal identity stored and validated inside the supplemental database, with a one-time identity creation rule for legacy observation journals. If that identity cannot be established unambiguously, delivery and acknowledgement remain disabled.

## Atomic write protocol

Within one primary-database BEGIN IMMEDIATE transaction:

1. Validate the existing intent and requested resolution exactly as today.
2. If a resolution already exists, validate it and its associated outbox event; exact replay returns the persisted resolution and does not create another event. Any missing or mismatched outbox event is a fail-closed integrity error, not an invitation to rewrite history.
3. For a new resolution, insert the immutable resolution row and its immutable outbox event in the same transaction.
4. Read both rows back and validate their semantic equality and digest before COMMIT.
5. On any failure, roll back both inserts.

This makes the resolution and its delivery obligation atomic within the primary database. It does not make the second database atomic.

## Delivery and recovery protocol

1. Read pending outbox rows from the primary journal using a bounded, read-only snapshot.
2. Recompute and verify each payload digest before delivery.
3. Convert the versioned payload into one supplemental observation using the stable event ID as the observation ID (or a separately specified deterministic mapping).
4. Append to the supplemental journal. Exact replay is success; a conflicting row with the same ID is a hard integrity conflict.
5. Read the supplemental row back through the public validated reader and compare the complete mapped semantic payload.
6. Only after successful readback, append the primary-journal acknowledgement in its own transaction.
7. If the process crashes before step 6, replay is safe because step 4 is idempotent.
8. If the acknowledgement exists but the supplemental row is absent or invalid, report corruption and stop; never infer delivery from the acknowledgement alone.

The worker must never delete outbox rows or mutate the original resolution. No automatic repair of either source journal is permitted.

## Migration requirements

- Identify and fingerprint the exact known legacy schema before migration. The current constructor checks object names, column shapes, selected CHECK/FK properties, and trigger SQL fragments; that is useful fail-closed validation but is not yet a complete schema fingerprint and must not be treated as sufficient migration authorization.
- Define one canonical legacy-schema descriptor from sorted non-internal `sqlite_master` rows (`type`, `name`, `tbl_name`, normalized `sql`) plus ordered `PRAGMA table_info`, `foreign_key_list`, `index_list`, and `index_xinfo` results for every expected table/index. Include immutable trigger SQL in full. Compare against a reviewed, test-pinned descriptor or digest; reject any missing, extra, reordered, or semantically different object. Do not silently normalize away meaningful SQL differences.
- Capture the descriptor from both a newly created legacy database and a fixture containing existing intent/resolution history. Verify that opening and closing the fixture does not change its logical rows or schema descriptor. Unknown/partial schemas must be rejected before the first migration DDL statement.
- Keep migration explicit and separate from ordinary journal construction. A caller must invoke a dedicated migration operation; simply opening a legacy journal must not silently mutate its schema. The operation must acquire `BEGIN IMMEDIATE`, re-check the descriptor inside the write transaction, and only then issue DDL.
- Reject unknown objects, partial outbox schemas, altered immutable triggers, and unsupported SQLite versions.
- Use one explicit migration transaction; create outbox and acknowledgement tables plus triggers atomically.
- Existing historical resolutions cannot be backfilled as if they were delivered events unless a deterministic, auditable mapping is proven. The default migration must leave historical rows untouched and classify them as pre-outbox history.
- Reopening an already migrated database must be idempotent and verify exact schema SQL, indexes, constraints, and trigger definitions.
- Inject failures before DDL, between each DDL statement, during backfill (if any), and before COMMIT; after restart the database must be either the exact legacy schema or the exact new schema, never a partial accepted state.
- Preserve all intent and resolution rows byte-for-byte at the logical field level.

## Required tests before implementation can be accepted

1. Legacy empty database migration.
2. Legacy database with multiple intents and resolutions preserves all rows.
3. Unknown schema object rejection.
4. Partial/forged outbox schema rejection.
5. Altered immutable-trigger rejection.
6. Migration interruption at every DDL boundary and restart verification.
7. New resolution and outbox event commit atomically.
8. Injected outbox insert/readback failure rolls back the new resolution.
9. Exact resolution replay verifies the same outbox event without duplication.
10. Conflicting resolution replay fails closed and leaves all rows unchanged.
11. Two delivery workers concurrently deliver the same event; exactly one observation persists and both converge on identical readback.
12. Crash after supplemental commit but before acknowledgement; restart replays safely.
13. Acknowledgement with missing or altered supplemental evidence is reported as corruption.
14. Payload tampering and digest mismatch fail closed.
15. A later independent observation for the same attempt is not mistaken for the original resolution event.
16. Audit remains read-only and reports pending, delivered, orphaned, and inconsistent event states without performing repair.

## Acceptance gates

Do not enable the delivery worker until migration compatibility and all deterministic failure-injection tests pass on the exact branch HEAD. Do not connect this protocol to Docker lifecycle operations. Production enablement additionally requires real-daemon evidence, a separate authorization design for cleanup, and independent security review.