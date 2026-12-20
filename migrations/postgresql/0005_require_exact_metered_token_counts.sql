-- PostgreSQL migration 0005: require complete token counts for metered usage.
-- Unknown usage remains representable only as explicitly unmetered evidence.
BEGIN;

SELECT pg_advisory_xact_lock(731904221, 0);

DO $migration$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM schema_migrations
        WHERE version = 4
          AND migration_name = '0004_immutable_schema_migration_ledger'
    ) THEN
        RAISE EXCEPTION 'PostgreSQL migration 0004 must be applied before migration 0005';
    END IF;
    IF EXISTS (
        SELECT 1 FROM schema_migrations
        WHERE version = 5
          AND migration_name <> '0005_require_exact_metered_token_counts'
    ) THEN
        RAISE EXCEPTION 'PostgreSQL migration 0005 identity mismatch';
    END IF;
END
$migration$;

-- PostgreSQL CHECK constraints accept UNKNOWN. Explicit IS NOT NULL predicates
-- are therefore required so a metered row cannot hide a missing token count.
ALTER TABLE provider_daily_token_events
    ADD CONSTRAINT provider_daily_token_metering_shape_chk
    CHECK (
        (metered = false AND input_tokens IS NULL AND output_tokens IS NULL)
        OR (
            metered = true
            AND input_tokens IS NOT NULL
            AND output_tokens IS NOT NULL
            AND input_tokens >= 0
            AND output_tokens >= 0
        )
    );

COMMIT;