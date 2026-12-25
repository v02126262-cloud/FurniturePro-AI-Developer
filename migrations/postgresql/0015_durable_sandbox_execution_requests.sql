-- PostgreSQL migration 0015: durable, revisioned sandbox execution requests.
BEGIN;

SELECT pg_advisory_xact_lock(731904221, 0);

DO $migration$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM schema_migrations
        WHERE version = 14
          AND migration_name = '0014_global_worker_process_slot_registry'
    ) THEN
        RAISE EXCEPTION
            'PostgreSQL migration 0014 must be applied before migration 0015'
            USING ERRCODE = 'P0001';
    END IF;
    IF EXISTS (
        SELECT 1 FROM schema_migrations
        WHERE version = 15
          AND migration_name <> '0015_durable_sandbox_execution_requests'
    ) THEN
        RAISE EXCEPTION 'PostgreSQL migration 0015 identity mismatch'
            USING ERRCODE = 'P0001';
    END IF;
END
$migration$;

CREATE TABLE sandbox_execution_requests (
    request_id varchar(128) NOT NULL
        CHECK (request_id ~ '^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$'),
    revision integer NOT NULL CHECK (revision > 0),
    task_id varchar(64) NOT NULL REFERENCES queued_tasks(task_id) ON DELETE RESTRICT,
    scope_digest char(64) NOT NULL CHECK (scope_digest ~ '^[0-9a-f]{64}$'),
    request_digest char(64) NOT NULL CHECK (request_digest ~ '^[0-9a-f]{64}$'),
    request_json jsonb NOT NULL,
    state varchar(32) NOT NULL CHECK (state IN
        ('proposed','awaiting_human_approval','approved','rejected',
         'executing','completed','blocked')),
    created_by varchar(100) NOT NULL CHECK (length(btrim(created_by)) BETWEEN 1 AND 100),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    approval_event_id bigint REFERENCES approval_events(approval_id) ON DELETE RESTRICT,
    PRIMARY KEY (request_id, revision),
    CHECK (
        (state IN ('approved','executing','completed') AND approval_event_id IS NOT NULL)
        OR state NOT IN ('approved','executing','completed')
    ),
    CHECK (request_json ?& ARRAY[
        'task_spec_digest','plan','source_revision','image_digest',
        'command','resource_limits','writable_paths'
    ]),
    CHECK (request_json->>'task_spec_digest' = scope_digest::text)
);

CREATE INDEX sandbox_execution_requests_task_idx
    ON sandbox_execution_requests(task_id, request_id, revision);

CREATE TABLE sandbox_execution_request_events (
    event_id bigserial PRIMARY KEY,
    request_id varchar(128) NOT NULL,
    revision integer NOT NULL,
    event_type varchar(32) NOT NULL CHECK (event_type IN
        ('request_created','approval_linked','state_changed')),
    actor_id varchar(100) NOT NULL CHECK (length(btrim(actor_id)) BETWEEN 1 AND 100),
    payload_json jsonb NOT NULL,
    occurred_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    FOREIGN KEY(request_id, revision)
        REFERENCES sandbox_execution_requests(request_id, revision)
        ON DELETE RESTRICT
);

CREATE INDEX sandbox_execution_request_events_idx
    ON sandbox_execution_request_events(request_id, revision, event_id);

CREATE FUNCTION protect_sandbox_request_revision() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    PERFORM pg_advisory_xact_lock(731904221, hashtext(NEW.task_id));
    IF NEW.request_id IS DISTINCT FROM OLD.request_id
       OR NEW.revision IS DISTINCT FROM OLD.revision
       OR NEW.task_id IS DISTINCT FROM OLD.task_id
       OR NEW.scope_digest IS DISTINCT FROM OLD.scope_digest
       OR NEW.request_digest IS DISTINCT FROM OLD.request_digest
       OR NEW.request_json IS DISTINCT FROM OLD.request_json
       OR NEW.created_by IS DISTINCT FROM OLD.created_by
       OR NEW.created_at IS DISTINCT FROM OLD.created_at THEN
        RAISE EXCEPTION 'sandbox request revision content is immutable';
    END IF;
    IF OLD.approval_event_id IS NOT NULL
       AND NEW.approval_event_id IS DISTINCT FROM OLD.approval_event_id THEN
        RAISE EXCEPTION 'sandbox request approval binding is immutable';
    END IF;
    IF NEW.state IS DISTINCT FROM OLD.state THEN
        IF NOT (
            (OLD.state = 'proposed' AND NEW.state IN ('awaiting_human_approval','blocked'))
            OR (OLD.state = 'awaiting_human_approval' AND NEW.state IN ('approved','rejected','blocked'))
            OR (OLD.state = 'approved' AND NEW.state IN ('executing','rejected','blocked'))
            OR (OLD.state = 'executing' AND NEW.state IN ('completed','blocked'))
        ) THEN
            RAISE EXCEPTION 'illegal sandbox request state transition';
        END IF;
    END IF;
    IF NEW.state IN ('approved','executing','completed') THEN
        IF NOT EXISTS (
            SELECT 1 FROM approval_events a
            WHERE a.approval_id = NEW.approval_event_id
              AND a.task_id = NEW.task_id
              AND a.stage = 'sandbox_execution'
              AND a.approved = true
              AND a.scope_digest = NEW.scope_digest::text
              AND a.approval_id = (
                  SELECT max(latest.approval_id) FROM approval_events latest
                  WHERE latest.task_id = NEW.task_id
                    AND latest.stage = 'sandbox_execution'
              )
        ) THEN
            RAISE EXCEPTION 'latest exact human sandbox approval is required';
        END IF;
    END IF;
    NEW.updated_at = clock_timestamp();
    RETURN NEW;
END;
$$;

CREATE TRIGGER sandbox_execution_requests_guard
    BEFORE UPDATE ON sandbox_execution_requests
    FOR EACH ROW EXECUTE FUNCTION protect_sandbox_request_revision();

CREATE TRIGGER sandbox_execution_requests_no_delete
    BEFORE DELETE ON sandbox_execution_requests
    FOR EACH ROW EXECUTE FUNCTION reject_append_only_mutation();

CREATE TRIGGER sandbox_execution_requests_no_truncate
    BEFORE TRUNCATE ON sandbox_execution_requests
    FOR EACH STATEMENT EXECUTE FUNCTION reject_append_only_mutation();

CREATE TRIGGER sandbox_execution_request_events_no_update_or_delete
    BEFORE UPDATE OR DELETE ON sandbox_execution_request_events
    FOR EACH ROW EXECUTE FUNCTION reject_append_only_mutation();

CREATE TRIGGER sandbox_execution_request_events_no_truncate
    BEFORE TRUNCATE ON sandbox_execution_request_events
    FOR EACH STATEMENT EXECUTE FUNCTION reject_append_only_mutation();

COMMIT;
