-- PostgreSQL migration 0004: make the migration checksum ledger immutable.
-- New ledger entries remain insertable by the migration runner; existing
-- entries cannot be rewritten, removed, or truncated by ordinary SQL paths.
BEGIN;

SELECT pg_advisory_xact_lock(731904221, 0);

DO $migration$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM schema_migrations
        WHERE version = 3 AND migration_name = '0003_github_issue_intake'
    ) THEN
        RAISE EXCEPTION 'PostgreSQL migration 0003 must be applied before migration 0004';
    END IF;
    IF EXISTS (
        SELECT 1 FROM schema_migrations
        WHERE version = 4 AND migration_name <> '0004_immutable_schema_migration_ledger'
    ) THEN
        RAISE EXCEPTION 'PostgreSQL migration 0004 identity mismatch';
    END IF;
END
$migration$;

CREATE TRIGGER schema_migrations_no_update_or_delete
    BEFORE UPDATE OR DELETE ON schema_migrations
    FOR EACH ROW EXECUTE FUNCTION reject_append_only_mutation();

CREATE TRIGGER schema_migrations_no_truncate
    BEFORE TRUNCATE ON schema_migrations
    FOR EACH STATEMENT EXECUTE FUNCTION reject_append_only_mutation();

COMMIT;
