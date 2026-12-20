-- PostgreSQL migration 0001: durable core run state and fenced task queue.
-- Apply the complete file in one transaction. No extension or paid service is required.
BEGIN;

SELECT pg_advisory_xact_lock(731904221, 0);

CREATE TABLE IF NOT EXISTS schema_migrations (
    version integer PRIMARY KEY CHECK (version > 0),
    migration_name text NOT NULL UNIQUE,
    applied_at timestamptz NOT NULL DEFAULT now()
);

DO $migration$
BEGIN
    IF EXISTS (
        SELECT 1 FROM schema_migrations
        WHERE version = 1
          AND migration_name <> '0001_core_persistence'
    ) THEN
        RAISE EXCEPTION 'PostgreSQL migration 0001 identity/checksum mismatch';
    END IF;
END
$migration$;

CREATE TABLE IF NOT EXISTS queued_tasks (
    task_id varchar(64) PRIMARY KEY,
    spec_json text NOT NULL,
    status text NOT NULL CHECK (status IN ('pending', 'claimed', 'completed', 'blocked')),
    created_at timestamptz NOT NULL,
    updated_at timestamptz NOT NULL,
    worker_id varchar(100),
    lease_until timestamptz,
    attempts integer NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    lease_generation bigint NOT NULL DEFAULT 0 CHECK (lease_generation >= 0),
    next_attempt_at timestamptz,
    CHECK (
        (status = 'claimed' AND worker_id IS NOT NULL AND lease_until IS NOT NULL)
        OR status <> 'claimed'
    )
);

CREATE INDEX IF NOT EXISTS queued_tasks_pending_order_idx
    ON queued_tasks (created_at, task_id)
    WHERE status = 'pending';

CREATE INDEX IF NOT EXISTS queued_tasks_expired_lease_idx
    ON queued_tasks (lease_until, created_at, task_id)
    WHERE status = 'claimed';

CREATE TABLE IF NOT EXISTS queue_events (
    event_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    task_id varchar(64) NOT NULL REFERENCES queued_tasks(task_id) ON DELETE RESTRICT,
    event_type text NOT NULL CHECK (event_type IN (
        'enqueued', 'claimed', 'reclaimed', 'lease_renewed', 'completed',
        'blocked', 'requeued', 'retry_scheduled'
    )),
    actor_id varchar(100) NOT NULL,
    occurred_at timestamptz NOT NULL,
    previous_status text CHECK (
        previous_status IS NULL OR previous_status IN ('pending', 'claimed', 'completed', 'blocked')
    ),
    new_status text NOT NULL CHECK (new_status IN ('pending', 'claimed', 'completed', 'blocked')),
    attempt integer NOT NULL CHECK (attempt >= 0),
    reason text,
    lease_generation bigint NOT NULL DEFAULT 0 CHECK (lease_generation >= 0)
);

CREATE INDEX IF NOT EXISTS queue_events_task_order_idx
    ON queue_events (task_id, event_id);

CREATE OR REPLACE FUNCTION reject_append_only_mutation()
RETURNS trigger
LANGUAGE plpgsql
AS $function$
BEGIN
    RAISE EXCEPTION '% is append-only', TG_TABLE_NAME
        USING ERRCODE = '55000';
END
$function$;

DROP TRIGGER IF EXISTS queue_events_no_update_or_delete ON queue_events;
CREATE TRIGGER queue_events_no_update_or_delete
    BEFORE UPDATE OR DELETE ON queue_events
    FOR EACH ROW EXECUTE FUNCTION reject_append_only_mutation();

CREATE TABLE IF NOT EXISTS task_runs (
    task_id varchar(64) PRIMARY KEY,
    spec_json text NOT NULL,
    workflow_json text NOT NULL,
    assignments_json text NOT NULL
);

CREATE OR REPLACE FUNCTION reject_run_identity_mutation()
RETURNS trigger
LANGUAGE plpgsql
AS $function$
BEGIN
    IF NEW.spec_json IS DISTINCT FROM OLD.spec_json
       OR NEW.assignments_json IS DISTINCT FROM OLD.assignments_json THEN
        RAISE EXCEPTION 'task run specification and assignments are immutable'
            USING ERRCODE = '55000';
    END IF;
    RETURN NEW;
END
$function$;

DROP TRIGGER IF EXISTS task_runs_identity_immutable ON task_runs;
CREATE TRIGGER task_runs_identity_immutable
    BEFORE UPDATE OF spec_json, assignments_json ON task_runs
    FOR EACH ROW EXECUTE FUNCTION reject_run_identity_mutation();

CREATE TABLE IF NOT EXISTS artifacts (
    artifact_id varchar(128) PRIMARY KEY,
    task_id varchar(64) NOT NULL REFERENCES task_runs(task_id) ON DELETE RESTRICT,
    role text NOT NULL,
    kind text NOT NULL,
    content text NOT NULL,
    phase text NOT NULL,
    CONSTRAINT artifacts_task_role_kind_uq UNIQUE (task_id, role, kind)
);

CREATE INDEX IF NOT EXISTS artifacts_task_order_idx
    ON artifacts (task_id, artifact_id);

DROP TRIGGER IF EXISTS artifacts_no_update_or_delete ON artifacts;
CREATE TRIGGER artifacts_no_update_or_delete
    BEFORE UPDATE OR DELETE ON artifacts
    FOR EACH ROW EXECUTE FUNCTION reject_append_only_mutation();

INSERT INTO schema_migrations (version, migration_name)
VALUES (1, '0001_core_persistence')
ON CONFLICT (version) DO NOTHING;

COMMIT;
