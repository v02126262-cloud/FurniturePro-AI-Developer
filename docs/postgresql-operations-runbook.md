# PostgreSQL backup and restore runbook

## Scope and limits

This runbook is an operator procedure for a separately provisioned PostgreSQL deployment. It does not provision a database, create credentials, schedule backups, or enable workers. The repository's CI backup/restore test is disposable evidence, not a production backup service.

Use this procedure only after an operator has selected the database provider, provisioned TLS and least-privilege roles, and stored connection and encryption material in an approved secret manager. Do not put DSNs, passwords, private age identities, or decrypted dumps in the repository, task payloads, logs, or chat.

The examples use PostgreSQL's service-file mechanism so credentials do not need to be embedded in command arguments. Configure named services in `~/.pg_service.conf` with verified TLS (for example, `sslmode=verify-full`), and use a `~/.pgpass` file with mode `0600` or the platform's credential helper. Keep production and restore-target service names separate.

## Backup procedure

1. Confirm the application dispatcher is stopped or in a maintenance state. A database dump is transactionally consistent, but it does not coordinate with external provider calls or replace a worker stop.
2. Confirm the source service points to the intended database and that the operator is authorized to read every application schema.
3. Use a PostgreSQL client toolchain matching the server's major version. Create a restricted temporary working directory and encrypt the archive as it is produced.

Example using [age](https://age-encryption.org/) recipient encryption:

```bash
set -euo pipefail
umask 077

export PGSERVICE=ai-developer-prod
: "${AGE_RECIPIENT:?Set the approved age recipient public key}"

BACKUP_DIR="/secure-backup-staging"
mkdir -p "$BACKUP_DIR"
chmod 700 "$BACKUP_DIR"
BACKUP_FILE="$BACKUP_DIR/ai-developer-$(date -u +%Y%m%dT%H%M%SZ).dump.age"

pg_dump --format=custom --no-owner --no-acl --dbname="service=$PGSERVICE" \
  | age --encrypt --recipient "$AGE_RECIPIENT" > "$BACKUP_FILE"

test -s "$BACKUP_FILE"
sha256sum "$BACKUP_FILE" > "$BACKUP_FILE.sha256"
```

The recipient is public encryption material; the matching private identity must remain in the approved secret manager. Store the encrypted archive and checksum in access-controlled, retention-bounded storage, preferably in a separate failure domain. Do not leave an unencrypted intermediate archive behind. Apply the organization's retention and deletion policy.

Verify the encrypted archive can be decrypted and parsed before marking the backup successful:

```bash
set -euo pipefail
: "${BACKUP_FILE:?Set the exact encrypted archive path}"
: "${AGE_IDENTITY_FILE:?Set the approved age private identity file path}"
sha256sum --check "$BACKUP_FILE.sha256"
age --decrypt --identity "$AGE_IDENTITY_FILE" "$BACKUP_FILE" \
  | pg_restore --list > /dev/null
```

Record only non-secret metadata: backup timestamp, source environment identifier, PostgreSQL major version, encrypted object URI, archive checksum, operator, and result. Do not record credentials or the decrypted archive.

## Restore rehearsal and incident restore

Restore into a **new, empty database** first. Never test a restore over the live production database.

1. Disable worker dispatch at the deployment control plane. Stop worker processes and scheduled triggers. If credentials may be compromised, revoke them before continuing.
2. Provision an isolated restore target with the intended PostgreSQL major version, TLS, required extensions, and the database roles/privileges required by the deployment. The dump flags above deliberately omit ownership and ACLs; recreate roles and grants through the approved infrastructure procedure.
3. Verify the encrypted archive checksum and archive listing as shown above.
4. Restore the archive in one transaction so a failed restore does not leave a partially populated target.

```bash
set -euo pipefail
: "${BACKUP_FILE:?Set the exact encrypted archive path}"
: "${AGE_IDENTITY_FILE:?Set the approved age private identity file path}"
age --decrypt --identity "$AGE_IDENTITY_FILE" "$BACKUP_FILE" \
  | pg_restore --dbname="service=ai-developer-restore" \
      --exit-on-error --single-transaction --no-owner --no-acl
```

The restore target service must identify the newly created empty database. Do not add `--clean` or point this command at production during a rehearsal.

5. Validate the restored schema ledger and representative records using a read-only session:

```sql
SELECT version, migration_name, checksum_sha256
FROM schema_migrations
ORDER BY version;

SELECT
  count(*) = 15
  AND min(version) = 1
  AND max(version) = 15
  AND count(DISTINCT version) = 15 AS expected_migration_prefix
FROM schema_migrations;

SELECT status, count(*)
FROM queued_tasks
GROUP BY status
ORDER BY status;

SELECT event_type, count(*)
FROM queue_events
GROUP BY event_type
ORDER BY event_type;

SELECT
  (SELECT count(*) FROM task_runs) AS task_runs,
  (SELECT count(*) FROM artifacts) AS artifacts,
  (SELECT count(*) FROM approval_events) AS approval_events,
  (SELECT count(*) FROM provider_request_events) AS provider_request_events,
  (SELECT count(*) FROM provider_token_reservations) AS active_token_reservations;
```

The expected migration prefix above is for the current fifteen-migration repository revision. Compare each ledger name and checksum with the exact migration files from the deployed release; a matching row count alone is insufficient. Run application-level read-only smoke checks against the restored target and confirm expected critical task, artifact, approval, quota, and provider-journal records with the system owner. Do not dispatch tasks or call providers as part of validation.

6. Record the measured restore duration and validation result. A rehearsal is successful only when schema checksums, required records, foreign-key constraints, and application-level invariants have been verified—not merely when `pg_restore` exits successfully.
7. For an actual incident, obtain explicit operator approval before changing the production connection target. Preserve the failed source for investigation where safe, point the application to the validated restored database, and keep dispatch disabled until an authorized smoke test and stop-control check pass.

## Migration and rollback policy

- Take and verify a pre-upgrade encrypted backup before applying migrations.
- Apply migrations only through `PostgreSQLMigrationRunner` with autocommit disabled. The runner verifies the contiguous applied prefix and exact SHA-256 migration checksums, serializes execution with an advisory transaction lock, and commits each migration with its ledger row. A migration-only invocation from the repository root is:

```bash
: "${AI_DEVELOPER_DATABASE_URL:?Set the DSN through the approved secret manager}"
python - <<'PY'
import os
from pathlib import Path
import psycopg
from orchestrator.postgresql_migrations import PostgreSQLMigrationRunner

runner = PostgreSQLMigrationRunner(
    lambda: psycopg.connect(os.environ["AI_DEVELOPER_DATABASE_URL"], connect_timeout=10),
    Path("migrations/postgresql"),
)
applied = runner.apply_all()
print("Applied migration versions:", [item.version for item in applied])
PY
```

Install the repository's supported `psycopg` driver before running this command. The DSN is read from the environment and is never printed.
- Do not apply migration SQL manually, edit an applied migration, delete ledger rows, or attempt a destructive down-migration.
- The issue-ingestion CLI is not a migration-only command: `--apply-migrations` also performs intake. Do not use it as a generic production migration runner.
- If a migration fails, stop and inspect the error and database ledger. Transactional DDL should roll back with its ledger insert. Do not skip a version or repair the ledger by hand. Recover from the verified pre-upgrade backup or apply a reviewed forward-only correction.
- After an upgrade, verify the full migration prefix and run the relevant read-only application checks before any worker is restarted.

## Recovery objectives and operational ownership

The service owner must define and approve numeric recovery point objective (RPO), recovery time objective (RTO), backup frequency, retention, encryption-key custody, restore-test cadence, alerting, and on-call ownership. The repository does not choose these values because they depend on the deployment and business requirements.

A production readiness review must demonstrate:

- encrypted backups in a separate failure domain and access limited to authorized operators;
- successful scheduled backup verification and periodic restore into an isolated database;
- documented key recovery and rotation, including a tested path when the primary operator is unavailable;
- least-privilege application roles and a tested way to stop dispatch and revoke credentials;
- a measured restore drill with schema checksum and application-level consistency evidence;
- no provider calls during CI, backup, restore, or validation.

Until these controls are configured and a restore drill is signed off, PostgreSQL persistence remains opt-in and autonomous worker dispatch stays disabled.
