-- PostgreSQL migration 0013: allow confirmed not-sent release after an ambiguous marker commit.
-- The provider request journal is append-only; release requires an exact attempt,
-- provider, model and UTC-day match in both ledgers.
BEGIN;

SELECT pg_advisory_xact_lock(731904221, 0);

DO $migration$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM schema_migrations
        WHERE version = 12
          AND migration_name = '0012_require_dispatch_intent_for_linked_settlement'
    ) THEN
        RAISE EXCEPTION
            'PostgreSQL migration 0012 must be applied before migration 0013'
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
        -- A committed dispatch marker is releasable only with an immutable,
        -- identity-matched provider journal terminal proving the request was not sent.
        IF NEW.attempt_id IS NULL
           OR NEW.token_count <> 0 OR NEW.usage_event_id IS NOT NULL
           OR (
               EXISTS (
                   SELECT 1 FROM provider_token_reservation_events dispatched
                   WHERE dispatched.reservation_id = NEW.reservation_id
                     AND dispatched.event_type = 'dispatch_intent'
               )
               AND NOT EXISTS (
                   SELECT 1
                   FROM provider_request_events started
                   JOIN provider_request_events terminal
                     ON terminal.attempt_id = started.attempt_id
                   WHERE started.attempt_id = NEW.attempt_id
                     AND started.event_type = 'started'
                     AND terminal.event_type = 'not_sent'
                     AND started.provider_id = NEW.provider_id
                     AND terminal.provider_id = NEW.provider_id
                     AND started.model_id = NEW.model_id
                     AND terminal.model_id = NEW.model_id
                     AND (started.occurred_at AT TIME ZONE 'UTC')::date = NEW.utc_date
               )
           ) THEN
            RAISE EXCEPTION 'Not-sent release requires matching immutable provider journal evidence'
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
