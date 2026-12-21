-- PostgreSQL migration 0012: durable remediation cycles and atomic approved dispatch.
BEGIN;

SELECT pg_advisory_xact_lock(731904221, 0);

DO $migration$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM schema_migrations
        WHERE version = 11
          AND migration_name = '0011_agent_handoff_journal'
    ) THEN
        RAISE EXCEPTION
            'PostgreSQL migration 0011 must be applied before migration 0012'
            USING ERRCODE = 'P0001';
    END IF;
END
$migration$;

CREATE TABLE remediation_cycles (
    parent_task_id varchar(64) PRIMARY KEY,
    cycle_json text NOT NULL CHECK (jsonb_typeof(cycle_json::jsonb) = 'object'),
    revision bigint NOT NULL CHECK (revision >= 1),
    updated_at timestamptz NOT NULL
);

CREATE OR REPLACE FUNCTION guard_remediation_cycle_revision()
RETURNS trigger
LANGUAGE plpgsql
AS $function$
BEGIN
    IF NEW.parent_task_id IS DISTINCT FROM OLD.parent_task_id
       OR NEW.revision <> OLD.revision + 1 THEN
        RAISE EXCEPTION 'remediation cycle revision must advance exactly once'
            USING ERRCODE = '55000';
    END IF;
    RETURN NEW;
END
$function$;

CREATE TRIGGER remediation_cycles_revision_guard
    BEFORE UPDATE ON remediation_cycles
    FOR EACH ROW EXECUTE FUNCTION guard_remediation_cycle_revision();

CREATE TRIGGER remediation_cycles_no_delete
    BEFORE DELETE ON remediation_cycles
    FOR EACH ROW EXECUTE FUNCTION reject_append_only_mutation();

CREATE TABLE remediation_cycle_events (
    event_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    parent_task_id varchar(64) NOT NULL
        REFERENCES remediation_cycles(parent_task_id) ON DELETE RESTRICT,
    event_type text NOT NULL CHECK (event_type IN
        ('created', 'audit_recorded', 'attempt_authorized')),
    actor_id varchar(100) NOT NULL CHECK (length(btrim(actor_id)) > 0),
    occurred_at timestamptz NOT NULL,
    revision bigint NOT NULL CHECK (revision >= 1),
    idempotency_key varchar(200) NOT NULL UNIQUE CHECK (length(btrim(idempotency_key)) > 0),
    payload_json text NOT NULL CHECK (jsonb_typeof(payload_json::jsonb) = 'object'),
    UNIQUE(parent_task_id, revision)
);

CREATE OR REPLACE FUNCTION guard_remediation_cycle_event_snapshot()
RETURNS trigger
LANGUAGE plpgsql
AS $function$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM remediation_cycles
        WHERE parent_task_id = NEW.parent_task_id
          AND revision = NEW.revision
          AND cycle_json = NEW.payload_json
    ) THEN
        RAISE EXCEPTION 'remediation event must match its cycle snapshot'
            USING ERRCODE = '55000';
    END IF;
    RETURN NEW;
END
$function$;

CREATE TRIGGER remediation_cycle_event_snapshot_guard
    BEFORE INSERT ON remediation_cycle_events
    FOR EACH ROW EXECUTE FUNCTION guard_remediation_cycle_event_snapshot();

CREATE TRIGGER remediation_cycle_events_no_update_or_delete
    BEFORE UPDATE OR DELETE ON remediation_cycle_events
    FOR EACH ROW EXECUTE FUNCTION reject_append_only_mutation();

CREATE TRIGGER remediation_cycle_events_no_truncate
    BEFORE TRUNCATE ON remediation_cycle_events
    FOR EACH STATEMENT EXECUTE FUNCTION reject_append_only_mutation();

CREATE INDEX remediation_cycle_events_parent_idx
    ON remediation_cycle_events(parent_task_id, event_id);

CREATE TABLE remediation_attempt_index (
    remediation_id varchar(64) PRIMARY KEY,
    parent_task_id varchar(64) NOT NULL
        REFERENCES remediation_cycles(parent_task_id) ON DELETE RESTRICT,
    attempt integer NOT NULL CHECK (attempt >= 1),
    request_json text NOT NULL CHECK (jsonb_typeof(request_json::jsonb) = 'object'),
    request_digest char(64) NOT NULL CHECK (request_digest ~ '^[0-9a-f]{64}$'),
    UNIQUE(parent_task_id, attempt)
);

CREATE TRIGGER remediation_attempt_index_no_update_or_delete
    BEFORE UPDATE OR DELETE ON remediation_attempt_index
    FOR EACH ROW EXECUTE FUNCTION reject_append_only_mutation();

CREATE TRIGGER remediation_attempt_index_no_truncate
    BEFORE TRUNCATE ON remediation_attempt_index
    FOR EACH STATEMENT EXECUTE FUNCTION reject_append_only_mutation();

CREATE TABLE remediation_dispatches (
    remediation_id varchar(64) PRIMARY KEY
        REFERENCES remediation_attempt_index(remediation_id) ON DELETE RESTRICT,
    parent_task_id varchar(64) NOT NULL
        REFERENCES remediation_cycles(parent_task_id) ON DELETE RESTRICT,
    attempt integer NOT NULL CHECK (attempt >= 1),
    task_digest char(64) NOT NULL CHECK (task_digest ~ '^[0-9a-f]{64}$'),
    approval_id bigint NOT NULL REFERENCES approval_events(approval_id) ON DELETE RESTRICT,
    queued_at timestamptz NOT NULL
);

CREATE TRIGGER remediation_dispatches_no_update_or_delete
    BEFORE UPDATE OR DELETE ON remediation_dispatches
    FOR EACH ROW EXECUTE FUNCTION reject_append_only_mutation();

CREATE TRIGGER remediation_dispatches_no_truncate
    BEFORE TRUNCATE ON remediation_dispatches
    FOR EACH STATEMENT EXECUTE FUNCTION reject_append_only_mutation();

CREATE TABLE remediation_dispatch_events (
    event_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    remediation_id varchar(64) NOT NULL
        REFERENCES remediation_dispatches(remediation_id) ON DELETE RESTRICT,
    parent_task_id varchar(64) NOT NULL
        REFERENCES remediation_cycles(parent_task_id) ON DELETE RESTRICT,
    actor_id varchar(100) NOT NULL CHECK (length(btrim(actor_id)) > 0),
    occurred_at timestamptz NOT NULL,
    task_digest char(64) NOT NULL CHECK (task_digest ~ '^[0-9a-f]{64}$'),
    approval_id bigint NOT NULL REFERENCES approval_events(approval_id) ON DELETE RESTRICT,
    idempotency_key varchar(200) NOT NULL UNIQUE CHECK (length(btrim(idempotency_key)) > 0)
);

CREATE OR REPLACE FUNCTION guard_remediation_dispatch_event_receipt()
RETURNS trigger
LANGUAGE plpgsql
AS $function$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM remediation_dispatches
        WHERE remediation_id = NEW.remediation_id
          AND parent_task_id = NEW.parent_task_id
          AND task_digest = NEW.task_digest
          AND approval_id = NEW.approval_id
    ) THEN
        RAISE EXCEPTION 'dispatch event must match immutable dispatch receipt'
            USING ERRCODE = '55000';
    END IF;
    RETURN NEW;
END
$function$;

CREATE TRIGGER remediation_dispatch_event_receipt_guard
    BEFORE INSERT ON remediation_dispatch_events
    FOR EACH ROW EXECUTE FUNCTION guard_remediation_dispatch_event_receipt();

CREATE TRIGGER remediation_dispatch_events_no_update_or_delete
    BEFORE UPDATE OR DELETE ON remediation_dispatch_events
    FOR EACH ROW EXECUTE FUNCTION reject_append_only_mutation();

CREATE TRIGGER remediation_dispatch_events_no_truncate
    BEFORE TRUNCATE ON remediation_dispatch_events
    FOR EACH STATEMENT EXECUTE FUNCTION reject_append_only_mutation();

COMMIT;
