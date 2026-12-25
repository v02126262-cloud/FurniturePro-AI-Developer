-- PostgreSQL migration 0013: generation-fenced Docker recovery journal.
BEGIN;

SELECT pg_advisory_xact_lock(731904221, 0);

DO $migration$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM schema_migrations
        WHERE version = 12
          AND migration_name = '0012_durable_remediation_cycles'
    ) THEN
        RAISE EXCEPTION
            'PostgreSQL migration 0012 must be applied before migration 0013'
            USING ERRCODE = 'P0001';
    END IF;
END
$migration$;

CREATE TABLE docker_recovery_executions (
    execution_id varchar(128) PRIMARY KEY
        CHECK (execution_id ~ '^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$'),
    container_id char(64) NOT NULL CHECK (container_id ~ '^[0-9a-f]{64}$'),
    status text NOT NULL CHECK (status IN ('reserved','completed','blocked')),
    worker_id varchar(128)
        CHECK (worker_id IS NULL OR worker_id ~ '^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$'),
    lease_until bigint,
    generation bigint NOT NULL CHECK (generation >= 1),
    updated_at bigint NOT NULL CHECK (updated_at >= 0),
    CHECK (
        (status = 'reserved' AND worker_id IS NOT NULL AND lease_until IS NOT NULL)
        OR (status IN ('completed','blocked') AND worker_id IS NULL AND lease_until IS NULL)
    )
);

CREATE OR REPLACE FUNCTION guard_docker_recovery_execution_insert()
RETURNS trigger
LANGUAGE plpgsql
AS $function$
DECLARE
    database_now bigint;
BEGIN
    database_now := floor(extract(epoch from clock_timestamp()))::bigint;
    NEW.updated_at := database_now;
    IF NEW.status <> 'reserved' OR NEW.generation <> 1
       OR NEW.worker_id IS NULL OR NEW.lease_until IS NULL
       OR NEW.lease_until < database_now + 29
       OR NEW.lease_until > database_now + 3600 THEN
        RAISE EXCEPTION 'Docker recovery executions must start with generation one and a live owner'
            USING ERRCODE = '55000';
    END IF;
    RETURN NEW;
END
$function$;

CREATE TRIGGER docker_recovery_executions_insert_guard
    BEFORE INSERT ON docker_recovery_executions
    FOR EACH ROW EXECUTE FUNCTION guard_docker_recovery_execution_insert();

CREATE OR REPLACE FUNCTION guard_docker_recovery_execution_transition()
RETURNS trigger
LANGUAGE plpgsql
AS $function$
DECLARE
    database_now bigint;
BEGIN
    database_now := floor(extract(epoch from clock_timestamp()))::bigint;
    NEW.updated_at := database_now;
    IF NEW.execution_id IS DISTINCT FROM OLD.execution_id
       OR NEW.container_id IS DISTINCT FROM OLD.container_id
       OR database_now < OLD.updated_at
       OR OLD.status <> 'reserved' THEN
        RAISE EXCEPTION 'Docker recovery execution identity or terminal state is immutable'
            USING ERRCODE = '55000';
    END IF;
    IF NEW.status = 'reserved' THEN
        IF NEW.generation <> OLD.generation + 1 OR OLD.lease_until > database_now
           OR NEW.lease_until < database_now + 29
           OR NEW.lease_until > database_now + 3600 THEN
            RAISE EXCEPTION 'Docker recovery reclaim requires an expired lease and one generation advance'
                USING ERRCODE = '55000';
        END IF;
    ELSIF NEW.status IN ('completed','blocked') THEN
        IF NEW.generation <> OLD.generation OR OLD.lease_until <= database_now THEN
            RAISE EXCEPTION 'Docker recovery terminal transition requires a live lease and stable generation'
                USING ERRCODE = '55000';
        END IF;
    ELSE
        RAISE EXCEPTION 'Invalid Docker recovery state transition'
            USING ERRCODE = '55000';
    END IF;
    RETURN NEW;
END
$function$;

CREATE TRIGGER docker_recovery_executions_transition_guard
    BEFORE UPDATE ON docker_recovery_executions
    FOR EACH ROW EXECUTE FUNCTION guard_docker_recovery_execution_transition();

CREATE TRIGGER docker_recovery_executions_no_delete
    BEFORE DELETE ON docker_recovery_executions
    FOR EACH ROW EXECUTE FUNCTION reject_append_only_mutation();

CREATE TRIGGER docker_recovery_executions_no_truncate
    BEFORE TRUNCATE ON docker_recovery_executions
    FOR EACH STATEMENT EXECUTE FUNCTION reject_append_only_mutation();

CREATE TABLE docker_recovery_events (
    event_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    idempotency_key char(64) NOT NULL UNIQUE CHECK (idempotency_key ~ '^[0-9a-f]{64}$'),
    execution_id varchar(128) NOT NULL
        REFERENCES docker_recovery_executions(execution_id) ON DELETE RESTRICT,
    container_id char(64) NOT NULL CHECK (container_id ~ '^[0-9a-f]{64}$'),
    worker_id varchar(128) NOT NULL
        CHECK (worker_id ~ '^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$'),
    generation bigint NOT NULL CHECK (generation >= 1),
    event_type text NOT NULL CHECK (event_type IN
        ('reserved','candidate_recorded','rejected_recorded',
         'completed','blocked','lease_expired')),
    payload_json text NOT NULL CHECK (jsonb_typeof(payload_json::jsonb) = 'object'),
    occurred_at bigint NOT NULL CHECK (occurred_at >= 0)
);

CREATE OR REPLACE FUNCTION guard_docker_recovery_event_claim()
RETURNS trigger
LANGUAGE plpgsql
AS $function$
DECLARE
    current_execution docker_recovery_executions%ROWTYPE;
    database_now bigint;
BEGIN
    database_now := floor(extract(epoch from clock_timestamp()))::bigint;
    NEW.occurred_at := database_now;
    SELECT * INTO current_execution
    FROM docker_recovery_executions
    WHERE execution_id = NEW.execution_id
    FOR UPDATE;
    IF NOT FOUND
       OR current_execution.container_id <> NEW.container_id
       OR current_execution.worker_id <> NEW.worker_id
       OR current_execution.generation <> NEW.generation
       OR current_execution.status <> 'reserved'
       OR (NEW.event_type = 'lease_expired' AND current_execution.lease_until > database_now)
       OR (NEW.event_type <> 'lease_expired' AND current_execution.lease_until <= database_now) THEN
        RAISE EXCEPTION 'Docker recovery event is not bound to the current live generation'
            USING ERRCODE = '55000';
    END IF;
    RETURN NEW;
END
$function$;

CREATE TRIGGER docker_recovery_events_claim_guard
    BEFORE INSERT ON docker_recovery_events
    FOR EACH ROW EXECUTE FUNCTION guard_docker_recovery_event_claim();

CREATE TRIGGER docker_recovery_events_no_update_or_delete
    BEFORE UPDATE OR DELETE ON docker_recovery_events
    FOR EACH ROW EXECUTE FUNCTION reject_append_only_mutation();

CREATE TRIGGER docker_recovery_events_no_truncate
    BEFORE TRUNCATE ON docker_recovery_events
    FOR EACH STATEMENT EXECUTE FUNCTION reject_append_only_mutation();

CREATE INDEX docker_recovery_events_execution_idx
    ON docker_recovery_events(execution_id, event_id);

COMMIT;
