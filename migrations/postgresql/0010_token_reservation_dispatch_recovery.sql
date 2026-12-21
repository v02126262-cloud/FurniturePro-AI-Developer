-- PostgreSQL migration 0010: prove pre-dispatch token reservation release.
-- A durable dispatch_intent is committed before adapter invocation. Only a
-- reservation without that marker may receive a not_sent terminal and be freed.
BEGIN;

SELECT pg_advisory_xact_lock(731904221, 0);

DO $migration$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM schema_migrations
        WHERE version = 9
          AND migration_name = '0009_provider_request_not_sent'
    ) THEN
        RAISE EXCEPTION
            'PostgreSQL migration 0009 must be applied before migration 0010'
            USING ERRCODE = 'P0001';
    END IF;
END
$migration$;

ALTER TABLE provider_token_reservations
    ADD COLUMN attempt_id varchar(64);
ALTER TABLE provider_token_reservation_events
    ADD COLUMN attempt_id varchar(64);

ALTER TABLE provider_token_reservation_events
    DROP CONSTRAINT IF EXISTS provider_token_reservation_events_event_type_check;
ALTER TABLE provider_token_reservation_events
    ADD CONSTRAINT provider_token_reservation_events_event_type_check
    CHECK (event_type IN ('reserved', 'dispatch_intent', 'settled', 'unknown', 'not_sent'));

ALTER TABLE provider_token_reservation_events
    DROP CONSTRAINT IF EXISTS provider_token_reservation_usage_event_shape_chk;
ALTER TABLE provider_token_reservation_events
    ADD CONSTRAINT provider_token_reservation_usage_event_shape_chk
    CHECK (usage_event_id IS NULL OR event_type IN ('settled', 'unknown'));

DROP INDEX IF EXISTS provider_token_reservation_terminal_once_idx;
CREATE UNIQUE INDEX provider_token_reservation_terminal_once_idx
    ON provider_token_reservation_events (reservation_id)
    WHERE event_type IN ('settled', 'unknown', 'not_sent');
CREATE UNIQUE INDEX provider_token_reservation_dispatch_once_idx
    ON provider_token_reservation_events (reservation_id)
    WHERE event_type = 'dispatch_intent';
CREATE UNIQUE INDEX provider_token_reservation_attempt_once_idx
    ON provider_token_reservation_events (attempt_id)
    WHERE event_type = 'reserved' AND attempt_id IS NOT NULL;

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
        RAISE EXCEPTION 'Reservation event % has no active reservation row', NEW.reservation_id
            USING ERRCODE = '55000';
    END IF;

    IF NEW.provider_id IS DISTINCT FROM active_reservation.provider_id
       OR NEW.model_id IS DISTINCT FROM active_reservation.model_id
       OR NEW.utc_date IS DISTINCT FROM active_reservation.utc_date
       OR NEW.attempt_id IS DISTINCT FROM active_reservation.attempt_id THEN
        RAISE EXCEPTION 'Reservation event % does not match its active reservation identity', NEW.reservation_id
            USING ERRCODE = '55000';
    END IF;

    IF NEW.event_type = 'reserved' THEN
        IF NEW.usage_event_id IS NOT NULL
           OR NEW.token_count <> active_reservation.reserved_tokens THEN
            RAISE EXCEPTION 'Reservation start event shape is invalid'
                USING ERRCODE = '55000';
        END IF;
        IF EXISTS (
            SELECT 1 FROM provider_token_reservation_events
            WHERE reservation_id = NEW.reservation_id AND event_type = 'reserved'
        ) THEN
            RAISE EXCEPTION 'Reservation % already has a start event', NEW.reservation_id
                USING ERRCODE = '55000';
        END IF;
        RETURN NEW;
    END IF;

    IF NOT EXISTS (
        SELECT 1 FROM provider_token_reservation_events reserved
        WHERE reserved.reservation_id = NEW.reservation_id
          AND reserved.event_type = 'reserved'
          AND reserved.provider_id = NEW.provider_id
          AND reserved.model_id = NEW.model_id
          AND reserved.utc_date = NEW.utc_date
          AND reserved.attempt_id IS NOT DISTINCT FROM NEW.attempt_id
          AND reserved.token_count = active_reservation.reserved_tokens
    ) THEN
        RAISE EXCEPTION 'Reservation % lacks matching start evidence', NEW.reservation_id
            USING ERRCODE = '55000';
    END IF;

    IF NEW.event_type = 'dispatch_intent' THEN
        IF NEW.token_count <> 0 OR NEW.usage_event_id IS NOT NULL
           OR EXISTS (
               SELECT 1 FROM provider_token_reservation_events dispatched
               WHERE dispatched.reservation_id = NEW.reservation_id
                 AND dispatched.event_type = 'dispatch_intent'
           )
           OR EXISTS (
               SELECT 1 FROM provider_token_reservation_events terminal
               WHERE terminal.reservation_id = NEW.reservation_id
                 AND terminal.event_type IN ('settled', 'unknown', 'not_sent')
           ) THEN
            RAISE EXCEPTION 'Dispatch intent event shape or lifecycle is invalid'
                USING ERRCODE = '55000';
        END IF;
        RETURN NEW;
    END IF;

    IF NEW.event_type = 'not_sent' THEN
        IF NEW.attempt_id IS NULL
           OR NEW.token_count <> 0 OR NEW.usage_event_id IS NOT NULL
           OR EXISTS (
               SELECT 1 FROM provider_token_reservation_events dispatched
               WHERE dispatched.reservation_id = NEW.reservation_id
                 AND dispatched.event_type = 'dispatch_intent'
           ) THEN
            RAISE EXCEPTION 'Not-sent release requires proof that dispatch intent was never committed'
                USING ERRCODE = '55000';
        END IF;
    ELSIF NEW.event_type IN ('settled', 'unknown') THEN
        IF NEW.usage_event_id IS NULL THEN
            RAISE EXCEPTION 'A terminal token reservation event must reference exact usage evidence'
                USING ERRCODE = '55000';
        END IF;
        SELECT * INTO usage_event
        FROM provider_daily_token_events
        WHERE event_id = NEW.usage_event_id;
        IF NOT FOUND
           OR usage_event.provider_id IS DISTINCT FROM NEW.provider_id
           OR usage_event.model_id IS DISTINCT FROM NEW.model_id
           OR usage_event.utc_date IS DISTINCT FROM NEW.utc_date THEN
            RAISE EXCEPTION 'Terminal reservation event has mismatched usage evidence'
                USING ERRCODE = '55000';
        END IF;
        IF NEW.event_type = 'settled' THEN
            IF usage_event.metered IS DISTINCT FROM true
               OR usage_event.input_tokens IS NULL
               OR usage_event.output_tokens IS NULL
               OR usage_event.input_tokens + usage_event.output_tokens <> NEW.token_count THEN
                RAISE EXCEPTION 'Settled reservation must match exact metered usage'
                    USING ERRCODE = '55000';
            END IF;
        ELSE
            IF usage_event.metered IS DISTINCT FROM false
               OR usage_event.input_tokens IS NOT NULL
               OR usage_event.output_tokens IS NOT NULL
               OR NEW.token_count <> 0 THEN
                RAISE EXCEPTION 'Unknown reservation outcome must reference unmetered usage'
                    USING ERRCODE = '55000';
            END IF;
        END IF;
    ELSE
        RAISE EXCEPTION 'Unsupported token reservation lifecycle event %', NEW.event_type
            USING ERRCODE = '55000';
    END IF;

    IF EXISTS (
        SELECT 1 FROM provider_token_reservation_events terminal
        WHERE terminal.reservation_id = NEW.reservation_id
          AND terminal.event_type IN ('settled', 'unknown', 'not_sent')
    ) THEN
        RAISE EXCEPTION 'Reservation % already has a terminal event', NEW.reservation_id
            USING ERRCODE = '55000';
    END IF;

    RETURN NEW;
END
$function$;

CREATE OR REPLACE FUNCTION require_terminal_provider_token_reservation_event()
RETURNS trigger
LANGUAGE plpgsql
AS $function$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM provider_token_reservation_events terminal
        WHERE terminal.reservation_id = OLD.reservation_id
          AND terminal.provider_id = OLD.provider_id
          AND terminal.model_id = OLD.model_id
          AND terminal.utc_date = OLD.utc_date
          AND terminal.event_type IN ('settled', 'unknown', 'not_sent')
    ) THEN
        RAISE EXCEPTION 'Token reservation % cannot be released without a matching terminal event',
            OLD.reservation_id USING ERRCODE = '55000';
    END IF;
    RETURN OLD;
END
$function$;

COMMIT;
