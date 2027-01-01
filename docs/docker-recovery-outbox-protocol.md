# Docker recovery cross-journal outbox protocol (design only)

Status: proposed contract; not implemented and not authorized for production use.

## Decision

Do not try to make two SQLite databases behave like one transaction. The base create-attempt database is the sole source of truth for the one-shot resolution and for a durable outbox event describing that resolution. The supplemental observation database is an append-only projection of that event. A reconciler may replay the projection, but it may not create or change a base resolution.

This protocol is diagnostic/evidence plumbing only. It does not authorize container adoption, deletion, stop, restart, or any Docker lifecycle operation.

## Required records

### Base database: atomic resolution + outbox

A future schema revision may add an append-only `docker_create_attempt_outbox` table with at least:

- `event_id`: the deterministic namespaced 32-character lowercase hexadecimal digest defined by the journal identity prerequisite below;
- `attempt_id`: FK to the immutable create intent;
- `primary_journal_id` and `target_supplemental_journal_id`: the immutable reciprocal pair identities;
- `schema_version`: integer payload version, initially 1;
- the exact resolution evidence: status, canonical candidate ID list, inventory-complete flag, observed daemon ID, and resolved timestamp;
- `payload_sha256`: SHA-256 over the canonical serialization of all immutable event fields, including both journal identities and the derived event ID.

The resolution row and its outbox row MUST be inserted in the same `BEGIN IMMEDIATE` transaction and committed together. An existing resolution replay MUST return the original event only when its immutable evidence matches exactly; it MUST NOT mint a second event ID for a replay. A conflicting resolution remains rejected.

Outbox payload rows are immutable. Delivery bookkeeping, if needed, belongs in a separate append-only receipt table (for example, `event_id`, verified observation digest, receipt timestamp). Do not mutate an outbox row from pending to delivered.

### Supplemental database: idempotent projection

The supplemental observation's `observation_id` MUST equal the outbox `event_id`, and its evidence schema version MUST be 2 with `source_primary_journal_id` equal to the event's `primary_journal_id`. The observation payload must be constructed from the outbox record, not from a fresh Docker inventory or current wall clock. It must preserve the exact attempt ID, status, candidate IDs, completeness flag, daemon ID, and event timestamp; source is `resolver`. The supplemental evidence digest must cover the source primary journal identity. Any additional reason/context must itself be fixed in the outbox payload if it is required for exact replay.

The existing append API's exact-ID replay rule is a useful primitive, but the current API does not yet accept or verify a base outbox event. Do not treat its current ability to append observations as implementation of this protocol.

## Reconciliation algorithm

1. Read a bounded batch of base outbox events lacking a valid delivery receipt. Validate each payload and its digest through public journal readers.
2. For each event, call the supplemental append operation using `event_id` as `observation_id` and only the persisted outbox payload.
3. Read the supplemental record back by event ID. Verify its digest and exact semantic equality with the outbox event. A matching row is success; a different row under the same ID is a hard conflict.
4. Only after successful readback, append an immutable delivery receipt in the base database. Receipt insertion is idempotent for the same event and observation digest; a conflicting receipt fails closed.
5. On restart, repeat from step 1. If the observation already exists and exactly matches, step 3 succeeds and the missing receipt can be written. Never rewrite either journal to make a mismatch disappear.

A receipt is not a claim that the two databases are permanently consistent. The diagnostic audit must still verify that each receipt has its matching supplemental record and that every outbox event has either a matching observation or a reported delivery gap.

## State and crash matrix

| Failure point | Durable state allowed | Restart behavior |
|---|---|---|
| Before base transaction commit | Neither resolution nor outbox event | Re-evaluate only under the caller's existing fenced attempt protocol; no event is presumed |
| After atomic base commit, before supplemental append | Resolution + outbox event | Append the exact projection |
| Supplemental append fails busy/locked/unavailable | Resolution + outbox event; no receipt | Retry with bounded backoff; preserve base evidence |
| Supplemental commit succeeds, process exits before readback | Resolution + outbox event + observation; no receipt | Exact-ID replay, read back, then append receipt |
| Readback finds same event ID with different payload | Both original histories retained; no receipt | Raise a durable audit conflict; never overwrite |
| Receipt commit fails after verified observation | Resolution + outbox event + observation; no receipt | Re-read and verify observation, then retry receipt |
| Two reconcilers process one event concurrently | At most one exact observation; receipt idempotent | Exact replay converges; different payload is rejected |
| Either database is corrupt or fails integrity validation | Existing bytes preserved; no inferred success | Stop reconciliation and surface corruption |
| Later independent observation differs | Both observations retained separately | Compare only the explicitly linked outbox event; later observations are not silently treated as its replacement |

## Audit invariants

- Correlation is by exact `event_id`/observation ID, never by attempt ID alone, timestamp proximity, row order, or `source` label.
- For a correlated event, compare attempt ID, status, canonical candidate IDs, inventory completeness, daemon ID, and event timestamp. A mismatch is a semantic conflict.
- Other observations for the same attempt are independent history and must not be compared as if they were the original resolver event.
- A legacy resolution with no outbox event is reported as legacy/unlinked, not retroactively correlated to an arbitrary observation.
- An observation with no matching outbox event remains an orphan or independently sourced observation; it is not authorization.
- A delivery receipt without an exact matching observation is an audit error.
- The comparator remains read-only. Reconciliation is a separately invoked, narrowly scoped evidence projection; it never repairs or mutates a base resolution.

## Required tests before implementation can be considered

1. Atomic base transaction: injected failure before commit leaves neither resolution nor outbox event; successful commit leaves both.
2. Exact event replay returns the same event ID and payload; conflicting replay is rejected.
3. Crash after base commit but before supplemental append is recovered from the outbox.
4. Crash after supplemental commit but before receipt converges through exact-ID replay.
5. Receipt-write failure is retried without duplicating observations.
6. Same event ID with a different payload is rejected and reported without mutation.
7. Two concurrent reconcilers converge on one observation and one logical receipt.
8. Busy/locked errors, process termination, malformed payload, bad digest, and database corruption fail closed.
9. A later observation with different evidence remains valid history and is not misclassified as the outbox projection.
10. Legacy resolution rows without outbox events remain explicitly unlinked.
11. The diagnostic auditor verifies event-to-observation semantics and receipt integrity using public read APIs only.
12. No test starts, stops, inspects, removes, or otherwise contacts a real Docker daemon.

## Migration and rollout constraints

No schema migration is included in this design commit. Before implementation, inspect every supported journal schema version and pin its exact schema fingerprint/catalog. The supplemental observation migration is a transactional table rebuild with explicit evidence versions: legacy v1 rows keep their original digest and NULL source identity; new v2 rows require a valid source identity included in the digest. Define coordinated backup/rollback behavior and test reopen/replay from every supported prior version. Keep the current comparator diagnostic-only. Keep Docker execution disabled until independent security review and the separate daemon-acceptance fencing proof are complete.


## Journal identity prerequisite

The event-ID and delivery rules above are conditional on an explicit, validated journal pairing. A matching `attempt_id` is not a journal identity and must never be used to infer which primary database owns an observation.

Before any outbox event can be delivered, both databases must have immutable internal journal IDs and reciprocal pairing records as specified in `docker-create-attempt-outbox-migration-plan.md` under “Explicit journal identity and pairing contract”. The supported topology in protocol v1 is exactly one primary journal paired with exactly one supplemental journal. Missing, one-sided, mismatched, or changed pairing state disables delivery and is reported as an integrity/topology issue. Ordinary journal open must not initialize IDs or repair pairing.

For protocol v1, derive the event ID from the domain-separated primary-journal identity and attempt ID as specified in the migration plan, then verify the derivation and reciprocal pair on every delivery, readback, receipt, and audit. New supplemental evidence-v2 rows must persist `source_primary_journal_id` and include it in the evidence digest; the SQL column remains nullable only for preserved legacy evidence-v1 rows. The existing schema does not yet support this versioned contract, therefore the transactional supplemental table rebuild is a prerequisite to delivery. Do not fall back to raw `attempt_id`, row order, timestamp proximity, or matching evidence fields when identity validation fails. Historical rows without pairing remain unlinked legacy history.

The outbox worker and migration remain unimplemented. This identity prerequisite adds no authorization for Docker lifecycle actions and does not change the read-only nature of the diagnostic auditor.


## Paired rollout and blocked states

The two databases are migrated independently and cannot share an atomic commit. Both exact legacy fingerprints and the supported SQLite runtime floor must be verified before either migration begins. Back up and verify both files, migrate the supplemental schema and then the primary schema in separate transactions, verify each exact new fingerprint, and keep delivery disabled until explicit reciprocal pairing has been read back from fresh connections. A partial migration or one-sided pair is a blocked state, not a degraded operating mode. Rollback requires delivery to be disabled and coordinated restoration of both verified backups; never downgrade one side independently after pairing or event creation.

Protocol v1 requires every new supplemental evidence-v2 observation to persist `source_primary_journal_id` and include it in the canonical evidence digest. The SQL column is nullable only for preserved evidence-v1 history; version/identity CHECK constraints require v1 rows to have NULL and v2 rows to have a valid non-NULL source identity. Historical observations do not receive fabricated source identities and remain legacy/unlinked. A linked event is accepted only when the deterministic event ID, event payload, reciprocal journal pair, supplemental source-primary identity, and complete resolution semantics all match.


### Supplemental evidence digest versioning

The existing observation digest format is retained as evidence schema version 1 for historical rows. The transactional table-rebuild migration preserves each legacy row and its original digest unchanged, marks it version 1, and leaves `source_primary_journal_id` NULL. New outbox-projected observations use evidence schema version 2, require a valid `source_primary_journal_id`, and include that field in the canonical digest. Readers must dispatch by the explicit evidence schema version and reject unknown versions or invalid version/identity combinations. Never recalculate a legacy digest as version 2 or infer its source identity from `attempt_id`.


## Required read-only audit classifications

The future event-aware auditor must preserve the current legacy diagnostics and add explicit event-level classifications. These classifications are computed from validated public readers only; they never mutate either database:

- `legacy_unpaired_resolution`: a resolution exists in a journal without initialized reciprocal identity/pairing or without a corresponding outbox event because it predates the protocol. This is historical state, not an automatic migration candidate.
- `outbox_pending`: a valid outbox event exists, the pair is reciprocal, and no acknowledgement exists. This is a delivery obligation, not a Docker action authorization.
- `delivered_verified`: the outbox event, derived event ID, reciprocal pair, supplemental evidence-v2 row, complete semantic projection, evidence digest, and acknowledgement all validate.
- `acknowledgement_missing`: the supplemental evidence-v2 row validates exactly, but the acknowledgement is absent. Delivery may be replayed and acknowledged only by the separately authorized delivery worker; the auditor itself remains read-only.
- `acknowledgement_without_observation`: an acknowledgement exists but the corresponding supplemental row is absent. This is corruption; never infer delivery or recreate evidence during audit.
- `orphan_protocol_observation`: an evidence-v2 observation has no matching outbox event in the reciprocal primary journal. Do not classify legacy evidence-v1 observations this way.
- `event_identity_mismatch`: event ID derivation, source primary identity, target supplemental identity, or reciprocal pairing differs. Hard integrity failure.
- `event_payload_mismatch`: canonical payload, digest, or semantic projection differs between outbox and supplemental observation. Hard integrity failure.
- `duplicate_or_conflicting_acknowledgement`: more than one acknowledgement or an acknowledgement with conflicting immutable identity/evidence is found. Hard integrity failure.
- `cross_database_snapshot_inconclusive`: either database changed during the audit window such that the two independent snapshots cannot support a reliable cross-file conclusion. Report inconclusive and retry; do not label it corruption or success.

The report must include each database's schema fingerprint and snapshot-start marker (for example, a locally captured transaction-start timestamp plus the validated journal identity); these markers are diagnostic metadata, not a claim of a globally atomic snapshot. If the auditor cannot establish that the relevant records were stable for the entire read window, it must emit `cross_database_snapshot_inconclusive`. A clean audit must never suppress pre-existing legacy/unverified classifications, and an event-level `delivered_verified` result must never be represented as proof of container state, lease ownership, approval, or permission to call Docker.
