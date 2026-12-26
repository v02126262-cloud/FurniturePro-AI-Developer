-- PostgreSQL migration 0007: protect quota state and reservation lifecycle.
-- Preserve monotonic request counters and stable budget-lock rows. An active
-- token reservation can only be released after a matching terminal event.
BEGIN;

SELECT pg_advisory_xact_lock(731904221, 0);

DO $migration$
DECLARE
    required_table text;
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM schema_migrations
        WHERE version = 6
          AND migration_name = '0006_protect_append_only_ledgers_from_truncate'
    ) THEN
        RAISE EXCEPTION
            'PostgreSQL migration 0006 must be applied before migration 0007'
            USING ERRCODE = 'P0001';
    END IF;
    IF EXISTS (
        SELECT 1 FROM schema_migrations
        WHERE version = 7
          AND migration_name <> '0007_protect_quota_state_and_reservation_lifecycle'
    ) THEN
        RAISE EXCEPTION 'PostgreSQL migration 0007 identity mismatch'
            USING ERRCODE = 'P0001';
    END IF;

    FOREACH required_table IN ARRAY ARRAY[
        'provider_daily_usage',
        'provider_token_budget_guard',
        'provider_token_reservations',
        'provider_token_reservation_events'
    ]
    LOOP
        IF to_regclass(format('%I.%I', current_schema(), required_table)) IS NULL THEN
            RAISE EXCEPTION
                'PostgreSQL migration 0007 blocked: required quota table % is missing',
                required_table
                USING ERRCODE = 'P0001';
        END IF;
    END LOOP;

    IF EXISTS (
        SELECT reservation_id
        FROM provider_token_reservation_events
        WHERE event_type = 'reserved'
        GROUP BY reservation_id
        HAVING COUNT(*) > 1
    ) THEN
        RAISE EXCEPTION
            'PostgreSQL migration 0007 blocked: duplicate reservation-start events exist'
            USING ERRCODE = 'P0001';
    END IF;

    IF EXISTS (
        SELECT reservation_id
        FROM provider_token_reservation_events
        WHERE event_type IN ('settled', 'unknown')
        GROUP BY reservation_id
        HAVING COUNT(*) > 1
    ) THEN
        RAISE EXCEPTION
            'PostgreSQL migration 0007 blocked: duplicate reservation-terminal events exist'
            USING ERRCODE = 'P0001';
    END IF;

    IF EXISTS (
        SELECT 1
        FROM provider_token_reservation_events
        WHERE event_type = 'unknown' AND token_count <> 0
    ) THEN
        RAISE EXCEPTION
            'PostgreSQL migration 0007 blocked: unknown reservation outcomes contain token counts'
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
            'PostgreSQL migration 0007 blocked: terminal reservation events lack a matching start event'
            USING ERRCODE = 'P0001';
    END IF;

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
        OR EXISTS (
            SELECT 1
            FROM provider_token_reservation_events terminal
            WHERE terminal.reservation_id = active.reservation_id
              AND terminal.event_type IN ('settled', 'unknown')
        )
    ) THEN
        RAISE EXCEPTION
            'PostgreSQL migration 0007 blocked: an active reservation has inconsistent lifecycle evidence'
            USING ERRCODE = 'P0001';
    END IF;

    IF EXISTS (
        SELECT 1
        FROM provider_token_reservation_events reserved
        WHERE reserved.event_type = 'reserved'
          AND NOT EXISTS (
              SELECT 1
              FROM provider_token_reservations active
              WHERE active.reservation_id = reserved.reservation_id
                AND active.provider_id = reserved.provider_id
                AND active.model_id = reserved.model_id
                AND active.utc_date = reserved.utc_date
                AND active.reserved_tokens = reserved.token_count
          )
          AND NOT EXISTS (
              SELECT 1
              FROM provider_token_reservation_events terminal
              WHERE terminal.reservation_id = reserved.reservation_id
                AND terminal.provider_id = reserved.provider_id
                AND terminal.model_id = reserved.model_id
                AND terminal.utc_date = reserved.utc_date
                AND terminal.event_type IN ('settled', 'unknown')
          )
    ) THEN
        RAISE EXCEPTION
            'PostgreSQL migration 0007 blocked: a reservation-start event has no active reservation or terminal event'
            USING ERRCODE = 'P0001';
    END IF;
END
$migration$;

CREATE UNIQUE INDEX provider_token_reservation_reserved_once_idx
    ON provider_token_reservation_events (reservation_id)
    WHERE event_type = 'reserved';

CREATE UNIQUE INDEX provider_token_reservation_terminal_once_idx
    ON provider_token_reservation_events (reservation_id)
    WHERE event_type IN ('settled', 'unknown');

CREATE OR REPLACE FUNCTION prevent_provider_daily_usage_rollback()
RETURNS trigger
LANGUAGE plpgsql
AS $function$
BEGIN
    IF NEW.provider_id IS DISTINCT FROM OLD.provider_id
       OR NEW.utc_date IS DISTINCT FROM OLD.utc_date
       OR NEW.requests < OLD.requests THEN
        RAISE EXCEPTION
            'provider daily usage counters cannot be reset or re-keyed'
            USING ERRCODE = '55000';
    END IF;
    RETURN NEW;
END
$function$;

CREATE TRIGGER provider_daily_usage_no_rollback
    BEFORE UPDATE ON provider_daily_usage
    FOR EACH ROW EXECUTE FUNCTION prevent_provider_daily_usage_rollback();

CREATE TRIGGER provider_daily_usage_no_delete
    BEFORE DELETE ON provider_daily_usage
    FOR EACH ROW EXECUTE FUNCTION reject_append_only_mutation();

CREATE TRIGGER provider_daily_usage_no_truncate
    BEFORE TRUNCATE ON provider_daily_usage
    FOR EACH STATEMENT EXECUTE FUNCTION reject_append_only_mutation();

CREATE TRIGGER provider_token_budget_guard_no_update_or_delete
    BEFORE UPDATE OR DELETE ON provider_token_budget_guard
    FOR EACH ROW EXECUTE FUNCTION reject_append_only_mutation();

CREATE TRIGGER provider_token_budget_guard_no_truncate
    BEFORE TRUNCATE ON provider_token_budget_guard
    FOR EACH STATEMENT EXECUTE FUNCTION reject_append_only_mutation();

CREATE TRIGGER provider_token_reservations_no_update
    BEFORE UPDATE ON provider_token_reservations
    FOR EACH ROW EXECUTE FUNCTION reject_append_only_mutation();

CREATE OR REPLACE FUNCTION validate_provider_token_reservation_event()
RETURNS trigger
LANGUAGE plpgsql
AS $function$
DECLARE
    active_reservation provider_token_reservations%ROWTYPE;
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

    IF NEW.event_type = 'unknown' AND NEW.token_count <> 0 THEN
        RAISE EXCEPTION
            'Unknown token reservation outcomes must have a zero token count'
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

CREATE TRIGGER provider_token_reservation_events_validate_insert
    BEFORE INSERT ON provider_token_reservation_events
    FOR EACH ROW EXECUTE FUNCTION validate_provider_token_reservation_event();

CREATE OR REPLACE FUNCTION require_terminal_provider_token_reservation_event()
RETURNS trigger
LANGUAGE plpgsql
AS $function$
BEGIN
    IF NOT EXISTS (
        SELECT 1
        FROM provider_token_reservation_events terminal
        WHERE terminal.reservation_id = OLD.reservation_id
          AND terminal.provider_id = OLD.provider_id
          AND terminal.model_id = OLD.model_id
          AND terminal.utc_date = OLD.utc_date
          AND terminal.event_type IN ('settled', 'unknown')
    ) THEN
        RAISE EXCEPTION
            'Token reservation % cannot be released without a matching terminal event',
            OLD.reservation_id
            USING ERRCODE = '55000';
    END IF;
    RETURN OLD;
END
$function$;

CREATE TRIGGER provider_token_reservations_delete_requires_terminal_event
    BEFORE DELETE ON provider_token_reservations
    FOR EACH ROW EXECUTE FUNCTION require_terminal_provider_token_reservation_event();

CREATE TRIGGER provider_token_reservations_no_truncate
    BEFORE TRUNCATE ON provider_token_reservations
    FOR EACH STATEMENT EXECUTE FUNCTION reject_append_only_mutation();

COMMIT;
