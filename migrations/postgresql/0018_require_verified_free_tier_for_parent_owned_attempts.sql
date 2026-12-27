-- PostgreSQL migration 0018: persist whether a provider attempt requires verified free-tier evidence.
BEGIN;

SELECT pg_advisory_xact_lock(731904221, 0);

DO $migration$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM schema_migrations
        WHERE version = 17
          AND migration_name = '0017_provider_attempt_usage_evidence'
    ) THEN
        RAISE EXCEPTION
            'PostgreSQL migration 0017 must be applied before migration 0018'
            USING ERRCODE = 'P0001';
    END IF;
END
$migration$;

ALTER TABLE provider_attempt_states
    ADD COLUMN require_verified_free_tier boolean NOT NULL DEFAULT false;

ALTER TABLE provider_attempt_states
    ADD CONSTRAINT provider_attempt_verified_free_tier_bool_chk
    CHECK (require_verified_free_tier IN (true,false));

COMMIT;
