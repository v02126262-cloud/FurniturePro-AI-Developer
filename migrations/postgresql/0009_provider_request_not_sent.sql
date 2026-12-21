BEGIN;

-- A preflight attempt may be durably started before quota reservations.
-- Record a conclusive no-network outcome when a later reservation fails.
ALTER TABLE provider_request_events
    DROP CONSTRAINT IF EXISTS provider_request_events_event_type_check;
ALTER TABLE provider_request_events
    ADD CONSTRAINT provider_request_events_event_type_check
    CHECK (event_type IN (
        'started', 'response_received', 'transport_error_unknown',
        'provider_rejected', 'not_sent'
    ));

COMMIT;
