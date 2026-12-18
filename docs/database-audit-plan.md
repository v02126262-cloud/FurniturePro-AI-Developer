# Furniture PRO database audit plan

This document defines the first read-only technical audit. It is a plan, not evidence that the current application branch has been inspected.

## Scope

Target repository: `v02126262-cloud/FurniturePro`

Approved read target: `feature/database-migrations`

The first audit must not modify files, create branches, run migrations, open PRs, or transmit source to an external model. Begin with repository metadata and a bounded list of text files only after the read-only credential is configured.

## Priority order

1. **Schema and migration inventory**
   - Identify SQLDelight schema files, migration files, schema version declarations, and database initialization paths.
   - Map every supported upgrade path from each historical schema to the current schema.
   - Check whether fresh-install schema and upgraded schema converge to equivalent structures and constraints.

2. **Data integrity**
   - Review foreign keys, orphan handling, uniqueness, nullability, CHECK constraints, indexes, and transaction boundaries.
   - Look for destructive operations, implicit casts, silent truncation, and data loss during conversion.
   - Verify invalid legacy records are preserved or quarantined according to an explicit policy.

3. **Failure recovery**
   - Determine whether migrations are atomic.
   - Establish backup/restore expectations and behavior after interrupted migration.
   - Check that schema version is advanced only after all migration work succeeds.
   - Verify retry behavior after a failed migration.

4. **Platform consistency**
   - Compare Android and Windows Desktop database drivers, pragmas, connection lifecycle, threading, and transaction behavior.
   - Confirm foreign-key enforcement is enabled consistently where required.
   - Check database file location and backup behavior on each platform.

5. **Tests**
   - Inventory common, Android instrumented, and desktop tests.
   - Map each migration to tests for valid data, malformed data, orphaned rows, duplicate rows, missing columns/tables, and interrupted operations.
   - Separate tests that validate fresh installs from tests that validate upgrades.
   - Record exact commands, runtime/device, exit status, and failing test names.

## Read-only evidence report

Every finding must include:
- severity and confidence;
- exact file path and line range, or the relevant test name;
- observed behavior versus expected behavior;
- affected schema versions and platforms;
- data-loss or corruption scenario;
- recommended fix and regression test.

Do not state a suspected defect as confirmed without source or test evidence.

## Stop conditions

Stop and request human review before proceeding if:
- repository identity or branch does not match the fixed allowlist;
- a file exceeds the configured size limit or appears binary;
- credentials or personal/customer data are encountered;
- the audit would require executing application code, database migrations, or external services;
- any proposed step would write to the application repository;
- source would be sent to a model provider whose data handling has not been approved.

## Exit criteria

The read-only audit is complete only when all migration paths, integrity constraints, recovery assumptions, platform differences, and test gaps are documented with traceable evidence. No implementation is authorized by completion of this audit.
