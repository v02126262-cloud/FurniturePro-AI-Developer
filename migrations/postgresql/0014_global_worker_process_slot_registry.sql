-- PostgreSQL migration 0014: coordinate supervised child-process slots across dispatchers.
-- This registry is deliberately separate from queued-task leases and provider quotas.
BEGIN;

SELECT pg_advisory_xact_lock(731904221, 0);

DO $migration$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM schema_migrations
        WHERE version = 13
          AND migration_name = '0013_release_dispatch_reservation_on_confirmed_not_sent'
    ) THEN
        RAISE EXCEPTION
            'PostgreSQL migration 0013 must be applied before migration 0014'
            USING ERRCODE = 'P0001';
    END IF;
END
$migration$;

CREATE TABLE worker_process_slot_reservations (
    scope_id varchar(128) NOT NULL
        CHECK (scope_id ~ '^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$'),
    worker_id varchar(100) NOT NULL
        CHECK (worker_id ~ '^[A-Za-z0-9][A-Za-z0-9._:-]{0,99}$'),
    reservation_id uuid NOT NULL UNIQUE,
    capacity integer NOT NULL CHECK (capacity BETWEEN 1 AND 256),
    generation bigint NOT NULL CHECK (generation > 0),
    status varchar(16) NOT NULL CHECK (status IN ('active', 'released')),
    reserved_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    expires_at timestamptz NOT NULL,
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (scope_id, worker_id)
);

CREATE INDEX worker_process_slot_active_scope_expiry_idx
    ON worker_process_slot_reservations(scope_id, expires_at)
    WHERE status = 'active';

COMMIT;
