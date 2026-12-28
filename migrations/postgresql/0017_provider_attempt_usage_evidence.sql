-- PostgreSQL migration 0017: bind terminal provider attempts to immutable token usage evidence.
-- Keep the event linkage even when token-budget reservation is disabled.
BEGIN;

SELECT pg_advisory_xact_lock(731904221, 0);

DO $migration$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM schema_migrations
        WHERE version = 16
          AND migration_name = '0016_durable_provider_attempt_state'
    ) THEN
        RAISE EXCEPTION
            'PostgreSQL migration 0016 must be applied before migration 0017'
            USING ERRCODE = 'P0001';
    END IF;

    IF EXISTS (
        SELECT 1
        FROM provider_attempt_states
        WHERE state IN ('success','failure','unknown','not_sent')
    ) THEN
        RAISE EXCEPTION
            'PostgreSQL migration 0017 blocked: terminal attempts already exist without linked usage evidence'
            USING ERRCODE = 'P0001';
    END IF;
END
$migration$;

ALTER TABLE provider_attempt_states
    ADD COLUMN usage_event_id bigint
    REFERENCES provider_daily_token_events(event_id) ON DELETE RESTRICT;

ALTER TABLE provider_attempt_states
    ADD CONSTRAINT provider_attempt_usage_event_state_chk
    CHECK (
        (state IN ('success','failure','unknown') AND usage_event_id IS NOT NULL)
        OR
        (state IN ('prepared','dispatch_intent','not_sent') AND usage_event_id IS NULL)
    );

CREATE FUNCTION validate_provider_attempt_usage_event()
RETURNS trigger
LANGUAGE plpgsql
AS $function$
DECLARE
    usage_event provider_daily_token_events%ROWTYPE;
BEGIN
    IF NEW.state IN ('prepared','dispatch_intent','not_sent') THEN
        IF NEW.usage_event_id IS NOT NULL THEN
            RAISE EXCEPTION
                'A non-metered or non-terminal provider attempt cannot link token usage'
                USING ERRCODE = '55000';
        END IF;
        RETURN NEW;
    END IF;

    SELECT *
    INTO usage_event
    FROM provider_daily_token_events
    WHERE event_id = NEW.usage_event_id;

    IF NOT FOUND
       OR usage_event.provider_id IS DISTINCT FROM NEW.provider_id
       OR usage_event.model_id IS DISTINCT FROM NEW.model_id
       OR usage_event.utc_date IS DISTINCT FROM NEW.utc_date THEN
        RAISE EXCEPTION
            'Provider attempt usage evidence does not match attempt identity'
            USING ERRCODE = '55000';
    END IF;

    IF NEW.state IN ('success','failure') THEN
        IF usage_event.metered IS DISTINCT FROM true
           OR usage_event.input_tokens IS DISTINCT FROM NEW.input_tokens
           OR usage_event.output_tokens IS DISTINCT FROM NEW.output_tokens THEN
            RAISE EXCEPTION
                'Metered provider attempt does not match exact token usage evidence'
                USING ERRCODE = '55000';
        END IF;
    ELSIF NEW.state = 'unknown' THEN
        IF usage_event.metered IS DISTINCT FROM false
           OR usage_event.input_tokens IS NOT NULL
           OR usage_event.output_tokens IS NOT NULL
           OR NEW.input_tokens IS NOT NULL
           OR NEW.output_tokens IS NOT NULL THEN
            RAISE EXCEPTION
                'Unknown provider attempt must link an unmetered usage event'
                USING ERRCODE = '55000';
        END IF;
    ELSE
        RAISE EXCEPTION 'Unsupported provider attempt usage state %', NEW.state
            USING ERRCODE = '55000';
    END IF;

    RETURN NEW;
END
$function$;

CREATE TRIGGER provider_attempt_states_validate_usage_event
    BEFORE UPDATE OF state,usage_event_id,input_tokens,output_tokens
    ON provider_attempt_states
    FOR EACH ROW EXECUTE FUNCTION validate_provider_attempt_usage_event();

COMMIT;
