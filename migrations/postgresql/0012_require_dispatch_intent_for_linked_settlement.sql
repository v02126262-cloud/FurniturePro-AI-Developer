-- PostgreSQL migration 0012: require dispatch proof before linked settlement.
-- Legacy reservations without attempt_id retain their historical settlement path.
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
        -- Linked attempts must prove that dispatch intent committed before
        -- any usage event can release the reservation. NULL attempt_id is the
        -- explicit legacy compatibility path.
        IF NEW.attempt_id IS NOT NULL AND NOT EXISTS (
            SELECT 1 FROM provider_token_reservation_events dispatched
            WHERE dispatched.reservation_id = NEW.reservation_id
              AND dispatched.event_type = 'dispatch_intent'
              AND dispatched.attempt_id = NEW.attempt_id
        ) THEN
            RAISE EXCEPTION 'Linked token reservation cannot settle before dispatch intent'
                USING ERRCODE = '55000';
        END IF;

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

COMMIT;
