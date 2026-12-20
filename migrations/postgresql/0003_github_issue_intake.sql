-- PostgreSQL migration 0003: idempotent GitHub issue intake identity.
-- Source identity, normalized task digest and queue insertion share one transaction.
BEGIN;

SELECT pg_advisory_xact_lock(731904221, 0);

DO $migration$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM schema_migrations
        WHERE version = 2 AND migration_name = '0002_approval_quota_provider_ledgers'
    ) THEN
        RAISE EXCEPTION 'PostgreSQL migration 0002 must be applied first';
    END IF;
    IF EXISTS (
        SELECT 1 FROM schema_migrations
        WHERE version = 3 AND migration_name <> '0003_github_issue_intake'
    ) THEN
        RAISE EXCEPTION 'PostgreSQL migration 0003 identity mismatch';
    END IF;
END
$migration$;

CREATE TABLE IF NOT EXISTS github_issue_intake (
    repository text NOT NULL CHECK (repository ~ '^[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+$'),
    issue_number bigint NOT NULL CHECK (issue_number > 0),
    content_sha256 char(64) NOT NULL CHECK (content_sha256 ~ '^[0-9a-f]{64}$'),
    task_id varchar(64) NOT NULL UNIQUE REFERENCES queued_tasks(task_id) ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED,
    issue_title varchar(200) NOT NULL,
    issue_url text NOT NULL,
    accepted_at timestamptz NOT NULL,
    PRIMARY KEY (repository, issue_number),
    CHECK (issue_url = 'https://github.com/' || repository || '/issues/' || issue_number::text)
);

CREATE INDEX IF NOT EXISTS github_issue_intake_task_idx
    ON github_issue_intake (task_id);

DROP TRIGGER IF EXISTS github_issue_intake_no_update_or_delete ON github_issue_intake;
CREATE TRIGGER github_issue_intake_no_update_or_delete
    BEFORE UPDATE OR DELETE ON github_issue_intake
    FOR EACH ROW EXECUTE FUNCTION reject_append_only_mutation();

COMMIT;
