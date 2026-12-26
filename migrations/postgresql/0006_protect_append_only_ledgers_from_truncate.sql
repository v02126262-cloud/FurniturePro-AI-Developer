-- PostgreSQL migration 0006: prevent TRUNCATE from bypassing append-only ledgers.
-- Row-level UPDATE/DELETE triggers do not fire for TRUNCATE; protect the same
-- evidence tables at statement level so ordinary table truncation is rejected.
BEGIN;

SELECT pg_advisory_xact_lock(731904221, 0);

DO $migration$
DECLARE
    protected_table text;
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM schema_migrations
        WHERE version = 5
          AND migration_name = '0005_require_exact_metered_token_counts'
    ) THEN
        RAISE EXCEPTION 'PostgreSQL migration 0005 must be applied before migration 0006';
    END IF;
    IF EXISTS (
        SELECT 1 FROM schema_migrations
        WHERE version = 6
          AND migration_name <> '0006_protect_append_only_ledgers_from_truncate'
    ) THEN
        RAISE EXCEPTION 'PostgreSQL migration 0006 identity mismatch';
    END IF;

    FOREACH protected_table IN ARRAY ARRAY[
        'queue_events',
        'artifacts',
        'approval_events',
        'provider_daily_token_events',
        'provider_token_budget_limits',
        'provider_token_reservation_events',
        'provider_request_events',
        'provider_request_reconciliations',
        'provider_usage_events',
        'free_tier_verifications',
        'github_issue_intake'
    ]
    LOOP
        IF to_regclass(format('%I.%I', current_schema(), protected_table)) IS NULL THEN
            RAISE EXCEPTION
                'PostgreSQL migration 0006 blocked: required append-only table % is missing',
                protected_table;
        END IF;
    END LOOP;
END
$migration$;

CREATE TRIGGER queue_events_no_truncate
    BEFORE TRUNCATE ON queue_events
    FOR EACH STATEMENT EXECUTE FUNCTION reject_append_only_mutation();

CREATE TRIGGER artifacts_no_truncate
    BEFORE TRUNCATE ON artifacts
    FOR EACH STATEMENT EXECUTE FUNCTION reject_append_only_mutation();

CREATE TRIGGER approval_events_no_truncate
    BEFORE TRUNCATE ON approval_events
    FOR EACH STATEMENT EXECUTE FUNCTION reject_append_only_mutation();

CREATE TRIGGER provider_daily_token_no_truncate
    BEFORE TRUNCATE ON provider_daily_token_events
    FOR EACH STATEMENT EXECUTE FUNCTION reject_append_only_mutation();

CREATE TRIGGER provider_token_budget_no_truncate
    BEFORE TRUNCATE ON provider_token_budget_limits
    FOR EACH STATEMENT EXECUTE FUNCTION reject_append_only_mutation();

CREATE TRIGGER provider_token_reservation_events_no_truncate
    BEFORE TRUNCATE ON provider_token_reservation_events
    FOR EACH STATEMENT EXECUTE FUNCTION reject_append_only_mutation();

CREATE TRIGGER provider_request_no_truncate
    BEFORE TRUNCATE ON provider_request_events
    FOR EACH STATEMENT EXECUTE FUNCTION reject_append_only_mutation();

CREATE TRIGGER provider_reconciliation_no_truncate
    BEFORE TRUNCATE ON provider_request_reconciliations
    FOR EACH STATEMENT EXECUTE FUNCTION reject_append_only_mutation();

CREATE TRIGGER provider_usage_no_truncate
    BEFORE TRUNCATE ON provider_usage_events
    FOR EACH STATEMENT EXECUTE FUNCTION reject_append_only_mutation();

CREATE TRIGGER free_tier_no_truncate
    BEFORE TRUNCATE ON free_tier_verifications
    FOR EACH STATEMENT EXECUTE FUNCTION reject_append_only_mutation();

CREATE TRIGGER github_issue_intake_no_truncate
    BEFORE TRUNCATE ON github_issue_intake
    FOR EACH STATEMENT EXECUTE FUNCTION reject_append_only_mutation();

COMMIT;
