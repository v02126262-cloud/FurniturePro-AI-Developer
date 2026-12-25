-- PostgreSQL migration 0011: durable append-only agent handoff journal.
-- The advisory lock serializes the global hash chain across independent workers.
BEGIN;

SELECT pg_advisory_xact_lock(731904221, 0);

DO $migration$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM schema_migrations
        WHERE version = 10
          AND migration_name = '0010_token_reservation_dispatch_recovery'
    ) THEN
        RAISE EXCEPTION
            'PostgreSQL migration 0010 must be applied before migration 0011'
            USING ERRCODE = 'P0001';
    END IF;
END
$migration$;

CREATE TABLE agent_handoff_events (
    sequence bigint PRIMARY KEY CHECK (sequence > 0),
    idempotency_key varchar(128) NOT NULL UNIQUE,
    task_id varchar(128) NOT NULL,
    from_agent varchar(128) NOT NULL,
    to_agent varchar(128) NOT NULL,
    phase varchar(128) NOT NULL,
    artifact_digests_json text NOT NULL
        CHECK (jsonb_typeof(artifact_digests_json::jsonb) = 'array'),
    occurred_at bigint NOT NULL CHECK (occurred_at >= 0),
    previous_hash char(64) NOT NULL
        CHECK (previous_hash ~ '^[0-9a-f]{64}$'),
    event_hash char(64) NOT NULL UNIQUE
        CHECK (event_hash ~ '^[0-9a-f]{64}$'),
    CHECK (from_agent <> to_agent)
);

CREATE INDEX agent_handoff_events_task_sequence_idx
    ON agent_handoff_events(task_id, sequence);

CREATE TRIGGER agent_handoff_events_no_update_or_delete
    BEFORE UPDATE OR DELETE ON agent_handoff_events
    FOR EACH ROW EXECUTE FUNCTION reject_append_only_mutation();

CREATE TRIGGER agent_handoff_events_no_truncate
    BEFORE TRUNCATE ON agent_handoff_events
    FOR EACH STATEMENT EXECUTE FUNCTION reject_append_only_mutation();

COMMIT;
