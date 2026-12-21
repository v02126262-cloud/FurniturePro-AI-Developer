-- PostgreSQL migration 0009: record conclusive provider preflight failures.
-- A not_sent terminal proves the adapter was never invoked; it is not an
-- ambiguous provider outcome and must not enter manual reconciliation.
BEGIN;

SELECT pg_advisory_xact_lock(731904221, 0);

DO $migration$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM schema_migrations
        WHERE version = 8
          AND migration_name = '0008_link_reservation_terminals_to_usage'
    ) THEN
        RAISE EXCEPTION
            'PostgreSQL migration 0008 must be applied before migration 0009'
            USING ERRCODE = 'P0001';
    END IF;

    IF to_regclass(format('%I.%I', current_schema(), 'provider_request_events')) IS NULL THEN
        RAISE EXCEPTION
            'PostgreSQL migration 0009 blocked: provider_request_events is missing'
            USING ERRCODE = 'P0001';
    END IF;
END
$migration$;

ALTER TABLE provider_request_events
    DROP CONSTRAINT IF EXISTS provider_request_events_event_type_check;
ALTER TABLE provider_request_events
    ADD CONSTRAINT provider_request_events_event_type_check
    CHECK (event_type IN (
        'started', 'response_received', 'transport_error_unknown',
        'provider_rejected', 'not_sent'
    ));

COMMIT;
