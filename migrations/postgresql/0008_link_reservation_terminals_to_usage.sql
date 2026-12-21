-- PostgreSQL migration 0008: bind reservation settlement to exact token usage.
-- Every active reservation needs start evidence at commit. New terminal
-- reservation events must reference one immutable provider-usage row.
BEGIN;

SELECT pg_advisory_xact_lock(731904221, 0);

DO $migration$
DECLARE
    required_table text;
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM schema_migrations
        WHERE version = 7
          AND migration_name = '0007_protect_quota_state_and_reservation_lifecycle'
    ) THEN
        RAISE EXCEPTION
            'PostgreSQL migration 0007 must be applied before migration 0008'
            USING ERRCODE = 'P0001';
    END IF;

    FOREACH required_table IN ARRAY ARRAY[
        'provider_daily_token_events',
        'provider_token_reservations',
        'provider_token_reservation_events'
    ]
    LOOP
        IF to_regclass(format('%I.%I', current_schema(), required_table)) IS NULL THEN
            RAISE EXCEPTION
                'PostgreSQL migration 0008 blocked: required token-budget table % is missing',
                required_table
                USING ERRCODE = 'P0001';
        END IF;
    END LOOP;

    IF EXISTS (
        SELECT 1
        FROM provider_token_reservations active
        WHERE NOT EXISTS (
            SELECT 1
            FROM provider_token_reservation_events reserved
            WHERE reserved.reservation_id = active.reservation_id
              AND reserved.event_type = 'reserved'
              AND reserved.provider_id = active.provider_id
              AND reserved.model_id = active.model_id
              AND reserved.utc_date = active.utc_date
              AND reserved.token_count = active.reserved_tokens
        )
    ) THEN
        RAISE EXCEPTION
            'PostgreSQL migration 0008 blocked: an active token reservation lacks matching start evidence'
            USING ERRCODE = 'P0001';
    END IF;

    IF EXISTS (
        SELECT 1
        FROM provider_token_reservation_events terminal
        WHERE terminal.event_type IN ('settled', 'unknown')
          AND NOT EXISTS (
              SELECT 1
              FROM provider_token_reservation_events reserved
              WHERE reserved.reservation_id = terminal.reservation_id
                AND reserved.event_type = 'reserved'
                AND reserved.provider_id = terminal.provider_id
                AND reserved.model_id = terminal.model_id
                AND reserved.utc_date = terminal.utc_date
          )
    ) THEN
        RAISE EXCEPTION
            'PostgreSQL migration 0008 blocked: a terminal token reservation event lacks matching start evidence'
            USING ERRCODE = 'P0001';
    END IF;
END
$migration$;

ALTER TABLE provider_token_reservation_events
    ADD COLUMN usage_event_id bigint
    REFERENCES provider_daily_token_events(event_id) ON DELETE RESTRICT;

ALTER TABLE provider_token_reservation_events
    ADD CONSTRAINT provider_token_reservation_usage_event_shape_chk
    CHECK (usage_event_id IS NULL OR event_type IN ('settled', 'unknown'));

CREATE UNIQUE INDEX provider_token_reservation_usage_event_once_idx
    ON provider_token_reservation_events (usage_event_id)
    WHERE usage_event_id IS NOT NULL;

CREATE OR REPLACE FUNCTION require_provider_token_reservation_start_event()
RETURNS trigger
LANGUAGE plpgsql
AS $function$
DECLARE
    start_event provider_token_reservation_events%ROWTYPE;
BEGIN
    SELECT *
    INTO start_event
    FROM provider_token_reservation_events
    WHERE reservation_id = NEW.reservation_id
      AND event_type = 'reserved';

    IF NOT FOUND THEN
        RAISE EXCEPTION
            'Token reservation % cannot commit without a reserved event',
            NEW.reservation_id
            USING ERRCODE = '55000';
    END IF;

    IF start_event.provider_id IS DISTINCT FROM NEW.provider_id
       OR start_event.model_id IS DISTINCT FROM NEW.model_id
       OR start_event.utc_date IS DISTINCT FROM NEW.utc_date
       OR start_event.token_count IS DISTINCT FROM NEW.reserved_tokens THEN
        RAISE EXCEPTION
            'Token reservation % does not match its reserved event',
            NEW.reservation_id
            USING ERRCODE = '55000';
    END IF;

    RETURN NULL;
END
$function$;

CREATE CONSTRAINT TRIGGER provider_token_reservations_require_start_event
    AFTER INSERT ON provider_token_reservations
    DEFERRABLE INITIALLY DEFERRED
    FOR EACH ROW EXECUTE FUNCTION require_provider_token_reservation_start_event();

CREATE OR REPLACE FUNCTION validate_provider_token_reservation_event()
RETURNS trigger
LANGUAGE plpgsql
AS $function$
DECLARE
    active_reservation provider_token_reservations%ROWTYPE;
    usage_event provider_daily_token_events%ROWTYPE;
BEGIN
    SELECT *
    INTO active_reservation
    FROM provider_token_reservations
    WHERE reservation_id = NEW.reservation_id
    FOR UPDATE;

    IF NOT FOUND THEN
        RAISE EXCEPTION
            'Reservation event % has no active reservation row',
            NEW.reservation_id
            USING ERRCODE = '55000';
    END IF;

    IF NEW.provider_id IS DISTINCT FROM active_reservation.provider_id
       OR NEW.model_id IS DISTINCT FROM active_reservation.model_id
       OR NEW.utc_date IS DISTINCT FROM active_reservation.utc_date THEN
        RAISE EXCEPTION
            'Reservation event % does not match its active reservation identity',
            NEW.reservation_id
            USING ERRCODE = '55000';
    END IF;

    IF NEW.event_type = 'reserved' THEN
        IF NEW.usage_event_id IS NOT NULL THEN
            RAISE EXCEPTION
                'A reserved event cannot reference a settled usage event'
                USING ERRCODE = '55000';
        END IF;
        IF NEW.token_count <> active_reservation.reserved_tokens THEN
            RAISE EXCEPTION
                'Reservation-start event % must equal the active reserved token count',
                NEW.reservation_id
                USING ERRCODE = '55000';
        END IF;
        IF EXISTS (
            SELECT 1 FROM provider_token_reservation_events
            WHERE reservation_id = NEW.reservation_id
              AND event_type = 'reserved'
        ) THEN
            RAISE EXCEPTION
                'Reservation % already has a start event',
                NEW.reservation_id
                USING ERRCODE = '55000';
        END IF;
        RETURN NEW;
    END IF;

    IF NEW.event_type NOT IN ('settled', 'unknown') THEN
        RAISE EXCEPTION
            'Unsupported token reservation lifecycle event %',
            NEW.event_type
            USING ERRCODE = '55000';
    END IF;

    IF NEW.usage_event_id IS NULL THEN
        RAISE EXCEPTION
            'A terminal token reservation event must reference exact usage evidence'
            USING ERRCODE = '55000';
    END IF;

    IF NOT EXISTS (
        SELECT 1
        FROM provider_token_reservation_events reserved
        WHERE reserved.reservation_id = NEW.reservation_id
          AND reserved.event_type = 'reserved'
          AND reserved.provider_id = NEW.provider_id
          AND reserved.model_id = NEW.model_id
          AND reserved.utc_date = NEW.utc_date
          AND reserved.token_count = active_reservation.reserved_tokens
    ) THEN
        RAISE EXCEPTION
            'Reservation % cannot be settled without its matching start event',
            NEW.reservation_id
            USING ERRCODE = '55000';
    END IF;

    SELECT *
    INTO usage_event
    FROM provider_daily_token_events
    WHERE event_id = NEW.usage_event_id;

    IF NOT FOUND THEN
        RAISE EXCEPTION
            'Terminal token reservation event references missing usage evidence'
            USING ERRCODE = '55000';
    END IF;

    IF usage_event.provider_id IS DISTINCT FROM NEW.provider_id
       OR usage_event.model_id IS DISTINCT FROM NEW.model_id
       OR usage_event.utc_date IS DISTINCT FROM NEW.utc_date THEN
        RAISE EXCEPTION
            'Terminal token reservation event does not match the usage event identity'
            USING ERRCODE = '55000';
    END IF;

    IF NEW.event_type = 'settled' THEN
        IF usage_event.metered IS DISTINCT FROM true
           OR usage_event.input_tokens IS NULL
           OR usage_event.output_tokens IS NULL
           OR usage_event.input_tokens + usage_event.output_tokens <> NEW.token_count THEN
            RAISE EXCEPTION
                'Settled reservation token count must match exact metered usage'
                USING ERRCODE = '55000';
        END IF;
    ELSE
        IF usage_event.metered IS DISTINCT FROM false
           OR usage_event.input_tokens IS NOT NULL
           OR usage_event.output_tokens IS NOT NULL
           OR NEW.token_count <> 0 THEN
            RAISE EXCEPTION
                'Unknown reservation outcome must reference an unmetered usage event'
                USING ERRCODE = '55000';
        END IF;
    END IF;

    IF EXISTS (
        SELECT 1
        FROM provider_token_reservation_events terminal
        WHERE terminal.reservation_id = NEW.reservation_id
          AND terminal.event_type IN ('settled', 'unknown')
    ) THEN
        RAISE EXCEPTION
            'Reservation % already has a terminal event',
            NEW.reservation_id
            USING ERRCODE = '55000';
    END IF;

    RETURN NEW;
END
$function$;

COMMIT;
