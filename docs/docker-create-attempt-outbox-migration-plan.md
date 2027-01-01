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

Add a STRICT outbox table. SQLite STRICT tables and the descriptor's `PRAGMA table_list` checks require SQLite 3.37.0 or newer; migration must check `sqlite3.sqlite_version_info` before any schema mutation and fail closed below `(3, 37, 0)`. The diagnostic CI probe now enforces this floor. CI currently verifies Python 3.12.16 with SQLite 3.46.1 only; this proves the probe on that runtime, not compatibility with every SQLite release from 3.37.0 onward. Before implementation, define the supported Python/SQLite runtime matrix and exercise its minimum supported SQLite version explicitly:

- event_id TEXT PRIMARY KEY: stable 32-character lowercase hexadecimal ID.
- attempt_id TEXT NOT NULL REFERENCES docker_create_attempts(attempt_id).
- event_type TEXT NOT NULL CHECK(event_type = 'create_resolution').
- payload_json TEXT NOT NULL: canonical JSON encoding of the immutable resolution evidence.
- payload_sha256 TEXT NOT NULL: lowercase SHA-256 of the canonical UTF-8 payload.
- created_at INTEGER NOT NULL CHECK(created_at >= 0).

Protect the table with BEFORE UPDATE and BEFORE DELETE abort triggers. Delivery state must not mutate this row. Store acknowledgements in a separate append-only table with a unique event_id, acknowledgement timestamp, and validated target-journal identity. Acknowledgements also receive immutable triggers.

The event ID must be deterministically derived from the resolution identity (or be persisted as part of the resolution transaction); it must not be freshly generated on each retry. The event payload must include every semantic field needed to reconstruct the corresponding supplemental observation, excluding observation-only metadata such as operator reason if that metadata was not part of the original resolution. The mapping must be explicit and versioned.

### Version 1 resolution-to-observation mapping

Protocol v1 uses the namespaced event identity defined in “Explicit journal identity and pairing contract” below. Raw `attempt_id` is never an event key. The event ID is the first 32 lowercase hexadecimal characters of SHA-256 over UTF-8 bytes of `furniturepro/docker-create-resolution/v1:<primary_journal_id>:<attempt_id>`. The same value is used as the supplemental `observation_id`; the full `primary_journal_id` is also persisted in the event payload and in the supplemental observation as `source_primary_journal_id`. Acknowledgements persist both primary and target supplemental journal IDs. All identities and the derived event ID are verified on every read and replay.

The versioned canonical event payload contains: `schema_version=1`, `primary_journal_id`, `target_supplemental_journal_id`, `event_id`, `attempt_id`, `status`, `container_id`, `candidate_ids`, `inventory_complete`, `observed_daemon_id`, and `resolved_at`. Its SHA-256 digest covers the canonical UTF-8 serialization of all these fields except the digest itself. Unknown schema versions and non-canonical or semantically inconsistent payloads are rejected.

The projection mapping is exact:

- `event_id` → supplemental `observation_id`
- `primary_journal_id` → supplemental `source_primary_journal_id`
- `attempt_id` → `attempt_id`
- `status` → `status`
- `container_id` → the sole candidate ID when status is `matched`; otherwise `null`
- `candidate_ids` → parsed and validated candidate list, preserved exactly as semantic evidence and re-encoded as the canonical compact JSON array. Retain candidate IDs on `ambiguous` resolutions.
- `inventory_complete` → `inventory_complete`
- `observed_daemon_id` → `observed_daemon_id`
- `resolved_at` → `observed_at`
- `source` → fixed literal `resolver`
- `reason` → fixed empty string

The mapping validates all status/container/candidate invariants before delivery. The supplemental evidence digest must include `source_primary_journal_id` as part of its canonical payload. This requires a transactional rebuild of the supplemental observation table, not a simple `ADD COLUMN`: historical rows cannot be assigned fabricated provenance. The rebuild adds an explicit evidence schema version and a nullable source identity whose CHECK constraints require NULL for legacy v1 rows and a valid non-NULL identity for protocol v2 rows. Historical observations remain unchanged and unlinked. The outbox and supplemental migrations must be explicitly versioned and separately transactional; delivery remains disabled until reciprocal journal pairing is read back successfully.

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
3. Convert the versioned payload into one supplemental evidence-v2 observation using the stable event ID as the observation ID.
4. Append to the supplemental journal. Exact replay is success; a conflicting row with the same ID is a hard integrity conflict.
5. Read the supplemental row back through the public validated reader and compare the complete mapped semantic payload.
6. Only after successful readback, append the primary-journal acknowledgement in its own transaction.
7. If the process crashes before step 6, replay is safe because step 4 is idempotent.
8. If the acknowledgement exists but the supplemental row is absent or invalid, report corruption and stop; never infer delivery from the acknowledgement alone.

The worker must never delete outbox rows or mutate the original resolution. No automatic repair of either source journal is permitted.

## Migration requirements

- Identify and fingerprint the exact known legacy schema before migration. The current constructor checks object names, column shapes, selected CHECK/FK properties, and trigger SQL fragments; that is useful fail-closed validation but is not yet a complete schema fingerprint and must not be treated as sufficient migration authorization.
- Define one canonical legacy-schema descriptor from sorted non-internal `sqlite_master` rows (`type`, `name`, `tbl_name`, normalized `sql`) plus `PRAGMA table_xinfo`, `foreign_key_list`, and `index_xinfo` results for every expected table/index. Record `index_list` metadata (name, uniqueness, origin, and partial flag) sorted by index name, excluding its sequence ordinal because that ordinal reflects listing order rather than schema semantics. Include immutable trigger SQL in full. Compare against a reviewed, test-pinned descriptor or digest; reject any missing, extra, or semantically different object. Do not silently normalize away meaningful SQL differences.
- Capture the descriptor from both a newly created legacy database and a fixture containing existing intent/resolution history. Verify that opening and closing the fixture does not change its logical rows or schema descriptor. Unknown/partial schemas must be rejected before the first migration DDL statement.
- CI diagnostic observation (not an approved migration allowlist): on Python 3.12.16 / SQLite 3.46.1 (`sqlite_source_id` `2024-08-13 09:16:08 c9c2ab54ba1f5f46360f1b4f35d849cd3f080e6fc2b6c60e91b16c63f69aalt1`), the disposable freshly initialized primary schema fingerprint was `1014d28b05c082dec73f2263e4006869b351bd5619bb896299069c63bbe72fdf`; the supplemental schema fingerprint was `311fe2b74c6de6a86936b7bfc1350b553c8b437d650bd6f57bbf6b8e09d123e2`. Empty and populated fixtures matched within each journal. These observations describe only the current constructors' newly created schemas; they do not establish historical schema fingerprints, supported runtime compatibility, or migration authorization. Before pinning allowlists, add independently preserved fixtures from every supported released schema and review their full descriptors.
- Keep migration explicit and separate from ordinary journal construction. A caller must invoke a dedicated migration operation; simply opening a legacy journal must not silently mutate its schema. The operation must acquire `BEGIN IMMEDIATE`, re-check the descriptor inside the write transaction, and only then issue DDL.
- Reject unknown objects, partial outbox schemas, altered immutable triggers, and unsupported SQLite versions.
- Use one explicit migration transaction; create outbox and acknowledgement tables plus triggers atomically.
- Existing historical resolutions cannot be backfilled as if they were delivered events unless a deterministic, auditable mapping is proven. The default migration must leave historical rows untouched and classify them as pre-outbox history.
- Reopening an already migrated database must be idempotent and verify exact schema SQL, indexes, constraints, and trigger definitions.
- Inject failures before DDL, between each DDL statement, during backfill (if any), and before COMMIT; after restart the database must be either the exact legacy schema or the exact new schema, never a partial accepted state.
- Preserve all intent and resolution rows byte-for-byte at the logical field level.

## Historical schema lineage discovered in repository history

The journal implementation history provides source-backed schema generations, but the repository evidence reviewed so far does not establish that each generation was a production release. A read-only repository metadata check on 2026-12-31 found no GitHub Releases and no refs under `refs/tags/`; therefore there is currently no tag/release-based supported-schema inventory to derive from this repository. This does not rule out externally deployed copies or untagged deployments. Treat the commits below as historical implementation snapshots only until release/deployment provenance is independently confirmed; do not infer a production support matrix from branch names or source history.

| Snapshot | Source commit | Persisted objects / change | Migration implication |
|---|---|---|---|
| Primary P0 | `7402b98e` (2026-12-31) | `docker_create_attempts`, `docker_create_attempt_resolutions`, and the two immutable-resolution triggers. No immutable-intent triggers. | Recognize only as a historical schema snapshot; do not silently add triggers on open. |
| Primary P1 | `251b0eab` (2026-12-31) | Adds `docker_create_attempts_no_update` and `docker_create_attempts_no_delete`; enables `PRAGMA foreign_keys=ON` on the connection. The two table definitions remain unchanged in the reviewed diff. | Distinct persisted-object fingerprint from P0. The connection pragma is runtime configuration, not a persisted schema object. |
| Supplemental S0 | `f4c62ee7` (2026-12-31) | First `docker_create_attempt_observations` table with immutable update/delete triggers; 10 columns including `evidence_sha256`. | Historical supplemental snapshot; no journal identity, source-primary identity, or event/ack tables. |
| Primary P2+ | `025dbd7b`, `aac7ac83`, `8fffdc06` | Adds stricter constructor object-set, column-layout, CHECK-fragment and FK validation. The reviewed diffs add validation code, not new persisted schema objects. | Validation hardening is not a schema migration and must not be mistaken for a new schema version. |
| Supplemental S1+ | `10706925`, `df60aa19`, `2123e32a`, `a122aa54` | Adds persisted-row validation, table-layout/constraint checks, and stronger readback semantics. The reviewed diffs do not add persisted columns or tables. | Same initial S0 object layout in the reviewed history; preserve exact trigger/table SQL when building fixtures. |

The primary journal history was enumerated from the file-specific Git commit history (initial schema commit `7402b98e`; intent-trigger change `251b0eab`; later validation commits). The supplemental history was enumerated separately (initial schema commit `f4c62ee7`; later validation commits). No GitHub Releases or Git tag refs were present in the repository metadata check, and no deployment manifest/evidence has yet established which untagged commits reached production. This is a repository-history inventory, not evidence that all deployed databases are represented.

The disposable historical-fixture probe passed in workflow #4485 on commit `09a34424cf296993554023959a5d4d44eb9d6026` (Python 3.12.16 / SQLite 3.46.1). After the schema descriptor was extended to include `PRAGMA table_list` metadata (including table type, column count, `WITHOUT ROWID`, and `STRICT` flags), the current canonical descriptor SHA-256 values for the same embedded historical source-snapshot DDL are: Primary P0 `9435b673739b1b3dc27fd72552dc85368a282d05f7ce26bbd9882689f9680bca`; Primary P1 `ec94481b07e261f293c98f1fb024ca7b01304d071fe502f8afd79f1e1fe8b515`; Supplemental S0 `14e0dd9f06c666256875432df952c3ab720eae65228f67757458794a543590a7`. P0 and P1 fingerprints differ as expected. All three fixtures rejected DDL through `mode=ro` and their database bytes remained unchanged. Workflow #4485 completed all 1230 unit tests successfully. These are descriptor-version-specific reproducible fixture baselines for the embedded source-snapshot DDL; they are not production migration allowlists.

**Important compatibility consequence:** current constructors are not safe migration probes. They configure WAL and execute `CREATE ... IF NOT EXISTS` before their final schema checks. A historical P0 database is not equivalent to current P1, and an S0 database must not be assigned protocol-v2 provenance. Build fixtures from the exact DDL at the cited source commits, preserve representative rows, and fingerprint each snapshot through the separate read-only descriptor path before deciding which snapshots are supported.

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

## Explicit journal identity and pairing contract (required before implementation)

The current journals do not persist a journal identity, and a filesystem path is not a safe identity. Protocol v1 always uses the namespaced event-ID derivation below, even when only one journal pair exists. Raw `attempt_id` is never an event ID and must not be inferred as a safe key from topology, paths, caller conventions, or matching rows.

For any topology that supports more than one primary journal, use the following namespaced identity contract:

- Each primary journal has one immutable `primary_journal_id`; each supplemental journal has one immutable `supplemental_journal_id`. Both are generated once as 32-character lowercase hexadecimal identifiers during an explicit, versioned migration/initialization operation. Ordinary journal construction must never create or replace them.
- A primary journal stores its configured `target_supplemental_journal_id`; a supplemental journal stores its configured `paired_primary_journal_id`. Delivery is enabled only when both values exist and the two records are reciprocal. A one-sided or mismatched pairing is an unavailable topology, not a condition to repair automatically.
- Pairing is an explicit administrative operation performed while both journals are quiescent. Because the databases cannot commit atomically together, write and validate the primary-side binding and supplemental-side binding separately; until reciprocal readback succeeds, delivery remains disabled. A crash between writes leaves a detectable incomplete pairing. Re-running the same pairing operation may complete that exact binding; changing either identity or rebinding after any outbox event/receipt exists is forbidden.
- A supplemental journal may pair with exactly one primary journal in this protocol version. A primary journal may target exactly one supplemental journal. Many-to-one and one-to-many topologies are rejected until a separately versioned protocol defines their semantics and tests them.
- Derive the event ID deterministically as the first 32 lowercase hexadecimal characters of SHA-256 over the UTF-8 bytes of the domain-separated canonical string `furniturepro/docker-create-resolution/v1:<primary_journal_id>:<attempt_id>`. Store the full primary journal ID and attempt ID in the outbox payload, enforce the event ID primary key, and verify the derivation on every read. A detected collision or mismatch is a hard integrity error. This gives independent primary journals distinct event namespaces without using paths or random IDs on replay.
- The supplemental observation stores/validates the source primary journal ID alongside the event ID (either as an explicit immutable column or as a required, versioned payload field). The acknowledgement records both journal identities. Audit correlation requires exact event ID, reciprocal journal identity, and full semantic payload equality; attempt ID remains a payload field, never the cross-journal key by itself.
- Legacy journals with no identity remain unpaired. Do not silently mint an identity during ordinary open, backfill historical observations, or infer a pairing from matching rows. The explicit migration/administrative pairing step must report the generated IDs for operator custody and require a deliberate pairing request. Unknown, partial, one-sided, or conflicting identity state fails closed.

### Pairing acceptance tests

1. Opening either legacy journal does not create identity or pairing rows and does not change its schema.
2. Explicit initialization creates one stable identity; repeated exact initialization returns it, while replacement is rejected.
3. Pairing succeeds only after reciprocal readback; a failure between the two database writes leaves delivery disabled and is safely resumable only for the same pair.
4. A wrong target ID, missing counterpart, changed identity, or attempted rebind fails closed without mutation.
5. Two primary journals paired to two supplemental journals derive distinct event IDs for the same attempt ID; duplicate event delivery remains idempotent within the correct pair.
6. Cross-pair delivery, an observation with the right attempt ID but wrong primary identity, and an acknowledgement naming the wrong supplemental identity are reported as conflicts.
7. A supplemental journal already paired to one primary rejects a second primary; a primary rejects a second target.
8. No migration or pairing test contacts a Docker daemon or changes Docker lifecycle state.

This section supersedes every earlier raw-`attempt_id` event-ID shortcut in this document. Protocol v1 has one supported topology (exactly one primary paired with exactly one supplemental journal) and always uses the namespaced event-ID derivation above. It must not fall back to raw `attempt_id` at runtime.


## Supplemental schema delta and two-database rollout order

The current supplemental table has no source-primary identity column. Protocol v1 therefore requires a new supplemental schema version with `evidence_schema_version` and `source_primary_journal_id`. The latter is nullable at the SQL level solely to preserve legacy v1 rows; CHECK constraints require NULL for v1 and a valid non-NULL 32-character lowercase hexadecimal identity for v2. New protocol observations are v2 and always carry the immutable source identity; their canonical digest includes it. Historical observations remain v1, unchanged and unlinked. The supplemental journal's exact schema fingerprint must include the new columns, constraints, indexes, and all immutable trigger definitions. Readers must reject a v2 row with missing, malformed, or mismatched source identity.

The primary schema version adds the immutable outbox and immutable acknowledgement tables plus journal identity/pair metadata. The supplemental schema version adds journal identity/pair metadata and the source-primary identity on protocol-linked observations. Each database migration is atomic within its own SQLite file, but the pair cannot be upgraded atomically across files. The safe rollout order is:

1. Explicitly fingerprint both exact legacy schemas and verify the configured SQLite version floor before mutation.
2. Back up both files and verify backup integrity. Record the backup identifiers outside the databases.
3. Migrate the supplemental file in one transaction; verify exact new fingerprint and preserve every legacy row. It remains delivery-disabled and unpaired.
4. Migrate the primary file in one transaction; verify exact new fingerprint and preserve every legacy row. It remains delivery-disabled and unpaired.
5. Perform explicit pairing while both writers are quiescent: initialize/read back immutable IDs, write the same pair intent to both sides in separate transactions, and verify reciprocal pairing from fresh connections.
6. Enable delivery only after reciprocal pairing and both exact schema fingerprints pass. Any crash or mismatch before step 6 leaves delivery disabled; resume only the exact same pair intent, never invent a replacement identity or infer success.
7. On rollback, disable delivery first and restore both verified backups as a coordinated operator action. Do not downgrade one file independently while the other remains paired or contains protocol events/receipts.

A successful one-file migration does not imply the pair is ready. A mixed legacy/new state, partial pair, unknown schema, or mismatched backup identity is an explicit blocked state. There is no automatic cross-file rollback or repair.


### Exact identity metadata records and legacy observation compatibility

Identity and pairing are represented as separate append-only records, not mutable columns with nullable values:

- Primary identity table: `docker_create_attempt_journal_identity(singleton INTEGER PRIMARY KEY CHECK(singleton=1), journal_id TEXT NOT NULL UNIQUE CHECK(length(journal_id)=32)` plus a lowercase-hex validation CHECK. It contains exactly one row once explicitly initialized.
- Supplemental identity table: `docker_create_observation_journal_identity` with the same singleton/journal-ID constraints.
- Primary pairing table: `docker_create_attempt_journal_pairing(singleton INTEGER PRIMARY KEY CHECK(singleton=1), target_supplemental_journal_id TEXT NOT NULL` plus unique and lowercase-hex validation constraints.
- Supplemental pairing table: `docker_create_observation_journal_pairing(singleton INTEGER PRIMARY KEY CHECK(singleton=1), paired_primary_journal_id TEXT NOT NULL` with the same constraints.
- Each table has immutable UPDATE and DELETE triggers. An absent identity or pairing row means uninitialized/unpaired; no placeholder or NULL row is inserted. Exact same-value initialization/pairing replay is idempotent after readback; any different existing value is a hard conflict.
- Generate each journal ID only during explicit initialization using a cryptographically secure random 128-bit value (equivalent to Python `secrets.token_hex(16)`). Persist it transactionally and return it for the deliberate reciprocal pairing operation. Never generate an ID during normal construction or recovery.

The supplemental table already contains historical observations and has immutable triggers. Adding a NOT NULL source identity column in-place would either fail for existing rows or require fabricating provenance. Therefore the migration must rebuild the supplemental observation table transactionally, preserving every historical row and its existing evidence digest unchanged, while adding:

- `evidence_schema_version INTEGER NOT NULL CHECK(evidence_schema_version IN (1,2))`;
- `source_primary_journal_id TEXT`, nullable only for legacy version-1 observations, with a CHECK requiring NULL for version 1 and a valid 32-character lowercase hexadecimal value for version 2.

Historical rows are copied as `evidence_schema_version=1` and `source_primary_journal_id=NULL`; their original digest bytes are preserved and validated using the existing v1 canonicalization. New outbox-projected rows are written as evidence schema version 2, require a non-NULL source primary journal ID, and include that identity in the v2 canonical digest. Readers dispatch only on the explicit version and reject unknown versions or invalid version/identity combinations. A v1 row is never upgraded or relabeled as v2 merely because a matching attempt ID exists.

The rebuild must preserve primary keys, row values, ordering semantics, all existing CHECK constraints, indexes, and immutable trigger behavior. Create the replacement table and indexes, copy rows, validate counts and per-row v1 digest/readback, replace the old table, and recreate exact immutable triggers inside one `BEGIN IMMEDIATE` transaction. Inject a failure at every DDL/copy/swap/trigger boundary and prove rollback leaves the exact original table and all rows intact. This is a design requirement only; do not implement until the complete legacy schema fingerprint is pinned.


## Migration stage and failure-injection matrix

The following stages are acceptance gates, not permission to implement against an unpinned schema. Every injected failure must be followed by closing all handles, reopening both files through the ordinary read-only verification path, running `PRAGMA integrity_check`, and comparing the exact schema descriptor and logical row digests with the expected pre-stage or post-stage state. A test passes only if the state is exactly one of those two states; a partially accepted state is always a failure.

| Stage | Operation boundary | Required injected failures and assertions |
|---|---|---|
| M0 — preflight | Read both legacy descriptors, SQLite runtime version, journal modes, and integrity | Unknown/extra/missing object; altered table SQL, CHECK, FK, index, or trigger; corrupt file; unsupported SQLite; writer lock. Reject before first schema DDL and preserve both files byte/logically unchanged. |
| M1 — backup | Create and verify independent backups of both files | Backup creation interruption, copy truncation, checksum mismatch, wrong source path, stale backup. Do not start migration unless both backups independently reopen and pass integrity plus exact descriptor checks. |
| M2 — supplemental rebuild | Under supplemental `BEGIN IMMEDIATE`, create replacement table/indexes, copy legacy rows as evidence v1, validate every legacy digest, swap tables, recreate immutable triggers, verify new descriptor | Inject before/after each DDL, during each row-copy batch, before/after swap, during index/trigger recreation, before COMMIT. Transaction must roll back to exact legacy descriptor and all original row values/digests; retry from clean reopen must be deterministic. |
| M3 — primary migration | Under primary `BEGIN IMMEDIATE`, create identity/pairing metadata, outbox, acknowledgement tables, indexes, and immutable triggers; verify descriptor | Inject before/after each DDL and trigger, before COMMIT. Roll back to exact legacy descriptor; no resolution rows changed or historical outbox events synthesized. |
| M4 — identity initialization | Explicitly initialize one identity in each migrated database | Crash before insert, after insert before commit, after commit before response, duplicate exact request, replacement attempt, malformed ID. Only exact committed identity may be returned on replay; no ordinary constructor creates identity. |
| M5 — reciprocal pairing | Write primary target and supplemental source pairing while both writers are quiescent | Crash after first DB commit, before second commit, after second commit before readback; mismatched target, concurrent rebind, second pair attempt. Delivery remains disabled until fresh-connection reciprocal readback confirms the exact same pair. Only retry of that exact pair may resume. |
| M6 — resolution/outbox atomicity | Insert a new immutable resolution and its outbox event in one primary transaction | Fail resolution insert, outbox insert, payload serialization, digest, readback, trigger, or COMMIT. Both rows must be absent after rollback; after success both must exist and validate. Existing legacy resolution replay must not synthesize an outbox event. |
| M7 — supplemental delivery | Append the projected evidence-v2 observation using event ID as observation ID | Crash before supplemental BEGIN, during insert, after insert before commit, after commit before readback; exact concurrent duplicate and conflicting same-ID payload. Retry must converge on one exact row; conflicting content must hard-fail. |
| M8 — acknowledgement | Append primary acknowledgement only after supplemental readback | Crash before ack insert, during insert, after commit before response; duplicate ack; wrong primary/supplemental identity; ack with missing or altered supplemental row. Replay exact ack is idempotent; inconsistent ack/evidence is corruption and never inferred as delivered. |
| M9 — audit | Compare outbox, acknowledgement, supplemental evidence, reciprocal identities, event derivation, and semantic fields using read-only snapshots | Inject corrupt JSON, wrong digest, wrong event ID, wrong pair, missing observation, orphan observation, semantic field mismatch, concurrent writers, and read failures. Report explicit classifications without writes, repair, acknowledgement, or Docker action. |
| M10 — restart/reopen | Restart at every M2–M9 boundary | Reopen ordinary journals and prove no hidden migration, identity generation, pairing, replay, or delivery occurs. Explicit migration/replay may continue only from a fully validated state and exact prior intent. |

Concurrency tests are required at M5–M9: two migration attempts, two identity initializers, two pairers, two resolution writers, two delivery workers, and two acknowledgement writers. Use separate SQLite connections and deterministic barriers; do not rely on sleeps. Assert exact row counts, immutable payload equality, and no double acknowledgement. Cross-database snapshots are never described as atomic: audit must report the two snapshot epochs and treat any concurrent cross-file change as inconclusive/retry-required, not as proof of corruption or success.

The implementation gate is blocked until the legacy schema descriptors are generated from the exact supported Python/SQLite runtime, reviewed, and pinned in migration tests for both empty and populated fixtures. Current constructor validation is not a substitute for those descriptors. The supplemental rebuild must preserve legacy evidence digest bytes; a v1 digest must never be recomputed using v2 fields. The primary migration must not backfill outbox rows for historical resolutions.


## Legacy schema fingerprint extraction boundary

The current journal constructors are not read-only preflight tools. They set WAL mode, begin a write transaction, and execute `CREATE TABLE IF NOT EXISTS` / `CREATE TRIGGER IF NOT EXISTS` before their later structural checks. Therefore they must never be used to inspect an existing user database during migration preflight: opening an incomplete or partially altered file could mutate it before the constructor rejects it. A migration preflight must use a separate read-only SQLite connection (URI `mode=ro`), perform no journal-mode change, and collect the full schema catalog before any write-capable handle is opened.

The repository CI uses Python 3.12 on `ubuntu-latest`. A disposable-fixture probe at `scripts/inspect_docker_recovery_schema.py` emits the Python version, SQLite runtime version/source ID, canonical schema descriptors and SHA-256 fingerprints for both current journal schemas, and verifies that inserting representative rows does not alter either schema fingerprint. It fails closed below SQLite 3.37.0, exercises `PRAGMA table_list`, and, when FTS5 is available, verifies the virtual table plus all expected shadow tables are represented in the descriptor. Workflow #4485 on commit `09a34424cf296993554023959a5d4d44eb9d6026` passed these checks on Python 3.12.16 / SQLite 3.46.1 with FTS5 available; all five expected FTS5 shadow tables were detected, and 1230 unit tests passed. This is one runtime point, not a minimum-version compatibility matrix. The emitted fingerprints are diagnostic baselines, not approved migration allowlists. Before pinning allowlists, review the full descriptors and establish the supported runtime matrix; do not copy a fingerprint from a developer machine or infer one from source SQL alone.

The probe uses only temporary databases and synthetic fixtures. It does not open a user's database, change runtime journal behavior, or exercise Docker. The next acceptance step is to capture its exact CI output, pin the approved Python/SQLite runtime identity and both schema fingerprints in a test-owned catalog, then add read-only negative tests proving that extra/missing objects, changed SQL, changed triggers, altered constraints, and unknown `user_version` values are rejected before any write connection is opened.


The disposable-fixture probe also verifies SQLite URI `mode=ro` behavior for both populated journals: it compares the read-only schema descriptor with the expected fingerprint, attempts a harmless CREATE TABLE statement and requires SQLite to reject it as read-only, then compares the database file SHA-256 before and after inspection. This is a focused test of the SQLite read-only mechanism only; it is not yet a production migration-preflight API and does not establish that a future caller has safely opened the correct user database. CI must pass this probe on the exact commit before the check is considered validated.

## Read-only journal open contract (implemented prerequisite)

Both SQLite journal constructors expose an explicit `read_only=True` mode for diagnostic readers. This mode opens the existing database through SQLite's read-only URI (`mode=ro`), enables `PRAGMA query_only=ON`, runs integrity and complete schema validation, and performs no schema initialization, migration, transaction commit, WAL-mode change, or synchronous-mode change. An empty, partial, unknown, or malformed database is rejected without being initialized or rewritten. Attempted writes through the returned connection fail at SQLite's read-only/query-only boundary.

The default `read_only=False` constructor remains the write-enabled initialization path for the existing schema. It validates the complete resulting schema before committing initialization and changing persistent journal settings. It is not a migration API: schema evolution must remain an explicit, separately reviewed operation as specified above. Callers performing audits or comparisons must opt into read-only mode; they must not instantiate a write-enabled journal merely to inspect it.

Regression coverage verifies byte-for-byte preservation when opening valid journals read-only, rejection without mutation for empty/partial schemas, and failure of write attempts. CI is the execution authority for these tests; passing this suite does not establish historical schema fingerprints or authorize outbox migration, reconciliation, or Docker execution.


## Preflight-to-migration handoff: eliminate path replacement and TOCTOU assumptions

The read-only descriptor probe is a diagnostic gate, not a lock on the database file. Closing its `mode=ro` connection and then opening the same pathname for migration creates a time-of-check/time-of-use window: the path may resolve to a different file, or another writer may alter the schema after the descriptor was approved. A matching preflight fingerprint alone therefore never authorizes DDL.

The explicit migration operation must independently enforce all of the following on the exact SQLite connection that will execute the migration:

1. Open an existing database with URI `mode=rw` (never `rwc` and never a plain path that can silently create a missing file). Reject a missing file before any schema operation.
2. Start `BEGIN IMMEDIATE` before reading the schema catalog. This obtains SQLite's reserved write lock and prevents another writer from changing the database between the migration's final descriptor check and its DDL/COMMIT. Do not hold this transaction while performing network, Docker, backup-copy, or other external I/O.
3. On that same connection and inside that transaction, run `PRAGMA integrity_check`, read the full canonical descriptor and runtime metadata, and compare them with the exact reviewed allowlist. Read-only preflight results from a prior connection may be shown for diagnostics but are not trusted as the migration authorization check.
4. If any value differs, roll back and close without issuing any DDL. In particular, do not call the ordinary journal constructor, because its initialization path executes `CREATE ... IF NOT EXISTS` before complete validation.
5. Only after exact in-transaction validation may the migration issue its DDL. Verify the complete post-migration descriptor and logical row digests on the same connection before COMMIT. Any error rolls back the entire migration transaction.
6. After COMMIT, close the connection and reopen through the public read-only verification path; verify the exact target descriptor, integrity, and preserved logical row digests. A failure at this stage is an operator-visible blocked state; do not silently retry DDL or repair the file.

The write-capable `mode=rw` connection is not used to inspect-and-initialize opportunistically: it is opened only by the explicit migration entry point, performs no mutation before the locked preflight passes, and must never create a database. The read-only probe remains useful for audit/reporting and CI fixture inspection. These two roles must remain separate in the API and tests.

Required tests include: missing path is not created; the migration connection is demonstrably in a transaction before catalog reads; unsupported/unknown schemas roll back without DDL; an external second writer cannot alter schema after `BEGIN IMMEDIATE`; a stale read-only preflight fingerprint is ignored if the locked same-connection descriptor differs; injected failure after every DDL statement rolls back; and a post-commit read-only reopen validates the exact target schema. Do not claim protection against arbitrary filesystem replacement by a privileged process that can replace the database file itself while SQLite has it open; that is a separate filesystem/operational trust boundary and must be documented for deployment.


## Standalone read-only schema preflight (implemented diagnostic API)

`orchestrator.sqlite_schema_preflight.inspect_sqlite_schema_read_only(path, expected_sha256=None)` is a standalone diagnostic API. It opens only an existing regular file through SQLite URI `mode=ro`, enables `query_only`, requires SQLite 3.37.0 or newer, runs `integrity_check` and `foreign_key_check`, and returns the canonical catalog descriptor, runtime/source identity, and SHA-256 fingerprint. The descriptor includes non-internal `sqlite_master` objects and their full SQL, `table_list`, `table_xinfo`, `index_list`, `index_xinfo`, foreign-key metadata, `user_version`, and `application_id`. An optional expected digest makes a mismatch fail closed.

The API does not contain a production or historical allowlist. It can describe an existing empty database, but it rejects a missing path without creating a file. It does not initialize schemas, change journal mode, begin a write transaction, migrate, or authorize DDL. Its fingerprint is diagnostic evidence only: the explicit migration must still reopen with `mode=rw`, acquire `BEGIN IMMEDIATE`, and revalidate the exact allowlisted descriptor on that same connection before issuing DDL, as specified above.

Initial tests cover valid current schema inspection with byte preservation, exact and mismatched expected fingerprints, empty existing files, missing-file non-creation, extra schema objects, and corrupt non-SQLite files. CI on the exact branch head remains the acceptance authority; until both CI jobs pass, this API is not considered validated for use by a migration caller.
