-- PostgreSQL migration 0016: durable provider attempt state and terminal replay identity.
-- Keep existing provider request/token journals append-only; this table is the
-- lockable lifecycle projection used by the future single-transaction coordinator.
BEGIN;

SELECT pg_advisory_xact_lock(731904221, 0);

DO $migration$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM schema_migrations
        WHERE version = 15
          AND migration_name = '0015_durable_sandbox_execution_requests'
    ) THEN
        RAISE EXCEPTION
            'PostgreSQL migration 0015 must be applied before migration 0016'
            USING ERRCODE = 'P0001';
    END IF;
    IF EXISTS (
        SELECT 1 FROM schema_migrations
        WHERE version = 16
          AND migration_name <> '0016_durable_provider_attempt_state'
    ) THEN
        RAISE EXCEPTION 'PostgreSQL migration 0016 identity mismatch'
            USING ERRCODE = 'P0001';
    END IF;

    IF to_regclass(format('%I.%I', current_schema(), 'queued_tasks')) IS NULL
       OR to_regclass(format('%I.%I', current_schema(), 'provider_request_events')) IS NULL
       OR to_regclass(format('%I.%I', current_schema(), 'provider_token_reservations')) IS NULL
       OR to_regclass(format('%I.%I', current_schema(), 'provider_token_reservation_events')) IS NULL THEN
        RAISE EXCEPTION
            'PostgreSQL migration 0016 blocked: required queue/provider journal tables are missing'
            USING ERRCODE = 'P0001';
    END IF;

    IF NOT EXISTS (
        SELECT 1
        FROM information_schema.columns
        WHERE table_schema = current_schema()
          AND table_name = 'provider_token_reservations'
          AND column_name = 'attempt_id'
    ) THEN
        RAISE EXCEPTION
            'PostgreSQL migration 0016 blocked: provider_token_reservations.attempt_id is missing'
            USING ERRCODE = 'P0001';
    END IF;

    IF EXISTS (
        SELECT attempt_id
        FROM provider_token_reservations
        WHERE attempt_id IS NOT NULL
        GROUP BY attempt_id
        HAVING COUNT(*) > 1
    ) THEN
        RAISE EXCEPTION
            'PostgreSQL migration 0016 blocked: active token reservations contain duplicate attempt IDs'
            USING ERRCODE = 'P0001';
    END IF;
END
$migration$;

CREATE UNIQUE INDEX provider_token_reservation_active_attempt_once_idx
    ON provider_token_reservations (attempt_id)
    WHERE attempt_id IS NOT NULL;

CREATE TABLE provider_attempt_states (
    attempt_id varchar(64) PRIMARY KEY
        CHECK (attempt_id ~ '^[A-Za-z0-9][A-Za-z0-9._:-]{0,63}$'),
    task_id varchar(64) NOT NULL
        REFERENCES queued_tasks(task_id) ON DELETE RESTRICT,
    worker_id varchar(100) NOT NULL
        CHECK (length(btrim(worker_id)) BETWEEN 1 AND 100),
    lease_generation bigint NOT NULL CHECK (lease_generation > 0),
    provider_id text NOT NULL CHECK (length(btrim(provider_id)) > 0),
    model_id text NOT NULL CHECK (length(btrim(model_id)) > 0),
    role text NOT NULL CHECK (length(btrim(role)) > 0),
    phase text CHECK (phase IS NULL OR length(btrim(phase)) > 0),
    request_digest char(64) NOT NULL CHECK (request_digest ~ '^[0-9a-f]{64}$'),
    utc_date date NOT NULL,
    request_limit bigint NOT NULL CHECK (request_limit > 0),
    daily_request_count bigint NOT NULL CHECK (daily_request_count > 0),
    token_daily_limit bigint CHECK (token_daily_limit IS NULL OR token_daily_limit > 0),
    token_reservation_id varchar(64) UNIQUE,
    reserved_tokens bigint CHECK (reserved_tokens IS NULL OR reserved_tokens > 0),
    state varchar(24) NOT NULL CHECK (state IN (
        'prepared','dispatch_intent','success','failure','unknown','not_sent'
    )),
    terminal_digest char(64)
        CHECK (terminal_digest IS NULL OR terminal_digest ~ '^[0-9a-f]{64}$'),
    input_tokens bigint CHECK (input_tokens IS NULL OR input_tokens >= 0),
    output_tokens bigint CHECK (output_tokens IS NULL OR output_tokens >= 0),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    CHECK ((token_daily_limit IS NULL) = (token_reservation_id IS NULL)),
    CHECK ((token_reservation_id IS NULL) = (reserved_tokens IS NULL)),
    CHECK ((input_tokens IS NULL) = (output_tokens IS NULL)),
    CHECK (
        (state IN ('prepared','dispatch_intent') AND terminal_digest IS NULL
            AND input_tokens IS NULL AND output_tokens IS NULL)
        OR
        (state IN ('success','failure','unknown','not_sent') AND terminal_digest IS NOT NULL)
    ),
    CHECK (
        state <> 'not_sent' OR (input_tokens IS NULL AND output_tokens IS NULL)
    ),
    CHECK (
        state <> 'unknown' OR (input_tokens IS NULL AND output_tokens IS NULL)
    )
);

CREATE INDEX provider_attempt_states_task_idx
    ON provider_attempt_states(task_id, created_at, attempt_id);
CREATE INDEX provider_attempt_states_recovery_idx
    ON provider_attempt_states(state, updated_at, attempt_id)
    WHERE state IN ('prepared','dispatch_intent');

CREATE TABLE provider_attempt_state_events (
    event_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    attempt_id varchar(64) NOT NULL
        REFERENCES provider_attempt_states(attempt_id) ON DELETE RESTRICT,
    event_type varchar(24) NOT NULL CHECK (event_type IN (
        'prepared','dispatch_intent','success','failure','unknown','not_sent'
    )),
    event_digest char(64) NOT NULL CHECK (event_digest ~ '^[0-9a-f]{64}$'),
    occurred_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE (attempt_id, event_type)
);
CREATE INDEX provider_attempt_state_events_attempt_idx
    ON provider_attempt_state_events(attempt_id, event_id);

CREATE FUNCTION validate_provider_attempt_state_event() RETURNS trigger
LANGUAGE plpgsql AS $function$
DECLARE
    current_attempt provider_attempt_states%ROWTYPE;
    expected_digest char(64);
BEGIN
    SELECT * INTO current_attempt
    FROM provider_attempt_states
    WHERE attempt_id = NEW.attempt_id
    FOR UPDATE;

    IF NOT FOUND OR current_attempt.state IS DISTINCT FROM NEW.event_type THEN
        RAISE EXCEPTION
            'Provider attempt event does not match the durable attempt state'
            USING ERRCODE = '55000';
    END IF;

    expected_digest := CASE
        WHEN NEW.event_type IN ('prepared','dispatch_intent')
            THEN current_attempt.request_digest
        ELSE current_attempt.terminal_digest
    END;

    IF expected_digest IS NULL OR NEW.event_digest IS DISTINCT FROM expected_digest THEN
        RAISE EXCEPTION
            'Provider attempt event digest does not match its durable state'
            USING ERRCODE = '55000';
    END IF;

    RETURN NEW;
END
$function$;

CREATE TRIGGER provider_attempt_state_events_validate_insert
    BEFORE INSERT ON provider_attempt_state_events
    FOR EACH ROW EXECUTE FUNCTION validate_provider_attempt_state_event();

CREATE FUNCTION validate_provider_attempt_state_insert() RETURNS trigger
LANGUAGE plpgsql AS $function$
BEGIN
    IF NEW.state <> 'prepared'
       OR NEW.terminal_digest IS NOT NULL
       OR NEW.input_tokens IS NOT NULL
       OR NEW.output_tokens IS NOT NULL THEN
        RAISE EXCEPTION
            'A provider attempt must be created in prepared state without terminal evidence'
            USING ERRCODE = '55000';
    END IF;
    RETURN NEW;
END
$function$;

CREATE TRIGGER provider_attempt_states_validate_insert
    BEFORE INSERT ON provider_attempt_states
    FOR EACH ROW EXECUTE FUNCTION validate_provider_attempt_state_insert();

CREATE FUNCTION protect_provider_attempt_state() RETURNS trigger
LANGUAGE plpgsql AS $function$
BEGIN
    IF NEW.attempt_id IS DISTINCT FROM OLD.attempt_id
       OR NEW.task_id IS DISTINCT FROM OLD.task_id
       OR NEW.worker_id IS DISTINCT FROM OLD.worker_id
       OR NEW.lease_generation IS DISTINCT FROM OLD.lease_generation
       OR NEW.provider_id IS DISTINCT FROM OLD.provider_id
       OR NEW.model_id IS DISTINCT FROM OLD.model_id
       OR NEW.role IS DISTINCT FROM OLD.role
       OR NEW.phase IS DISTINCT FROM OLD.phase
       OR NEW.request_digest IS DISTINCT FROM OLD.request_digest
       OR NEW.utc_date IS DISTINCT FROM OLD.utc_date
       OR NEW.request_limit IS DISTINCT FROM OLD.request_limit
       OR NEW.daily_request_count IS DISTINCT FROM OLD.daily_request_count
       OR NEW.token_daily_limit IS DISTINCT FROM OLD.token_daily_limit
       OR NEW.token_reservation_id IS DISTINCT FROM OLD.token_reservation_id
       OR NEW.reserved_tokens IS DISTINCT FROM OLD.reserved_tokens
       OR NEW.created_at IS DISTINCT FROM OLD.created_at THEN
        RAISE EXCEPTION 'provider attempt identity and reservation policy are immutable'
            USING ERRCODE = '55000';
    END IF;

    IF OLD.state IN ('success','failure','unknown','not_sent') THEN
        RAISE EXCEPTION 'terminal provider attempt state is immutable'
            USING ERRCODE = '55000';
    END IF;

    IF NOT (
        (OLD.state = 'prepared' AND NEW.state IN ('dispatch_intent','not_sent'))
        OR (OLD.state = 'dispatch_intent' AND NEW.state IN ('success','failure','unknown'))
    ) THEN
        RAISE EXCEPTION 'illegal provider attempt state transition: % -> %',
            OLD.state, NEW.state USING ERRCODE = '55000';
    END IF;

    IF NEW.state IN ('success','failure','unknown','not_sent')
       AND NEW.terminal_digest IS NULL THEN
        RAISE EXCEPTION 'terminal provider attempt state requires an outcome digest'
            USING ERRCODE = '55000';
    END IF;

    NEW.updated_at = clock_timestamp();
    RETURN NEW;
END
$function$;

CREATE TRIGGER provider_attempt_states_protect_update
    BEFORE UPDATE ON provider_attempt_states
    FOR EACH ROW EXECUTE FUNCTION protect_provider_attempt_state();
CREATE TRIGGER provider_attempt_states_no_delete
    BEFORE DELETE ON provider_attempt_states
    FOR EACH ROW EXECUTE FUNCTION reject_append_only_mutation();
CREATE TRIGGER provider_attempt_states_no_truncate
    BEFORE TRUNCATE ON provider_attempt_states
    FOR EACH STATEMENT EXECUTE FUNCTION reject_append_only_mutation();

CREATE TRIGGER provider_attempt_state_events_no_update_or_delete
    BEFORE UPDATE OR DELETE ON provider_attempt_state_events
    FOR EACH ROW EXECUTE FUNCTION reject_append_only_mutation();
CREATE TRIGGER provider_attempt_state_events_no_truncate
    BEFORE TRUNCATE ON provider_attempt_state_events
    FOR EACH STATEMENT EXECUTE FUNCTION reject_append_only_mutation();

COMMIT;
