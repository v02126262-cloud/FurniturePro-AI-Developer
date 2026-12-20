-- PostgreSQL migration 0002: approvals, quotas, provider journals and evidence.
-- Depends on migration 0001 (including reject_append_only_mutation()).
BEGIN;

-- All migrations use the same transaction-scoped lock, regardless of version.
SELECT pg_advisory_xact_lock(731904221, 0);

DO $migration$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM schema_migrations
        WHERE version = 1 AND migration_name = '0001_core_persistence'
    ) THEN
        RAISE EXCEPTION 'PostgreSQL migration 0001_core_persistence must be applied first';
    END IF;
    IF EXISTS (
        SELECT 1 FROM schema_migrations
        WHERE version = 2 AND migration_name <> '0002_approval_quota_provider_ledgers'
    ) THEN
        RAISE EXCEPTION 'PostgreSQL migration 0002 identity mismatch';
    END IF;
END
$migration$;

CREATE TABLE IF NOT EXISTS approval_events (
    approval_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    task_id varchar(64) NOT NULL,
    stage text NOT NULL CHECK (stage IN (
        'intake', 'plan', 'implementation', 'final_acceptance', 'sandbox_execution'
    )),
    actor_id text NOT NULL,
    scope_digest text NOT NULL CHECK (length(scope_digest) = 64 AND scope_digest !~ '[^0-9a-f]'),
    approved boolean NOT NULL,
    decided_at timestamptz NOT NULL
);
CREATE INDEX IF NOT EXISTS approval_events_lookup_idx
    ON approval_events (task_id, stage, approval_id);
DROP TRIGGER IF EXISTS approval_events_no_update_or_delete ON approval_events;
CREATE TRIGGER approval_events_no_update_or_delete
    BEFORE UPDATE OR DELETE ON approval_events
    FOR EACH ROW EXECUTE FUNCTION reject_append_only_mutation();

CREATE TABLE IF NOT EXISTS provider_daily_usage (
    provider_id text NOT NULL,
    utc_date date NOT NULL,
    requests bigint NOT NULL CHECK (requests >= 0),
    PRIMARY KEY (provider_id, utc_date)
);

CREATE TABLE IF NOT EXISTS provider_daily_token_events (
    event_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    provider_id text NOT NULL,
    model_id text NOT NULL,
    utc_date date NOT NULL,
    input_tokens bigint,
    output_tokens bigint,
    metered boolean NOT NULL,
    recorded_at timestamptz NOT NULL,
    CHECK (
        (metered = false AND input_tokens IS NULL AND output_tokens IS NULL)
        OR (metered = true AND input_tokens >= 0 AND output_tokens >= 0)
    )
);
CREATE INDEX IF NOT EXISTS provider_daily_token_lookup_idx
    ON provider_daily_token_events (provider_id, model_id, utc_date);
DROP TRIGGER IF EXISTS provider_daily_token_no_update_or_delete ON provider_daily_token_events;
CREATE TRIGGER provider_daily_token_no_update_or_delete
    BEFORE UPDATE OR DELETE ON provider_daily_token_events
    FOR EACH ROW EXECUTE FUNCTION reject_append_only_mutation();

-- Stable per-provider/model row used to serialize token-budget reservations and
-- policy changes. Adapters insert it if absent, then SELECT it FOR UPDATE.
CREATE TABLE IF NOT EXISTS provider_token_budget_guard (
    provider_id text NOT NULL,
    model_id text NOT NULL,
    touched_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (provider_id, model_id)
);

CREATE TABLE IF NOT EXISTS provider_token_budget_limits (
    limit_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    provider_id text NOT NULL,
    model_id text NOT NULL,
    daily_limit bigint NOT NULL CHECK (daily_limit > 0),
    configured_at timestamptz NOT NULL
);
CREATE INDEX IF NOT EXISTS provider_token_budget_latest_idx
    ON provider_token_budget_limits (provider_id, model_id, configured_at DESC, limit_id DESC);
DROP TRIGGER IF EXISTS provider_token_budget_no_update_or_delete ON provider_token_budget_limits;
CREATE TRIGGER provider_token_budget_no_update_or_delete
    BEFORE UPDATE OR DELETE ON provider_token_budget_limits
    FOR EACH ROW EXECUTE FUNCTION reject_append_only_mutation();

CREATE TABLE IF NOT EXISTS provider_token_reservations (
    reservation_id varchar(64) PRIMARY KEY,
    provider_id text NOT NULL,
    model_id text NOT NULL,
    utc_date date NOT NULL,
    reserved_tokens bigint NOT NULL CHECK (reserved_tokens > 0),
    created_at timestamptz NOT NULL
);
CREATE INDEX IF NOT EXISTS provider_token_reservations_lookup_idx
    ON provider_token_reservations (provider_id, model_id, utc_date);

CREATE TABLE IF NOT EXISTS provider_token_reservation_events (
    event_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    reservation_id varchar(64) NOT NULL,
    provider_id text NOT NULL,
    model_id text NOT NULL,
    utc_date date NOT NULL,
    event_type text NOT NULL CHECK (event_type IN ('reserved', 'settled', 'unknown')),
    token_count bigint NOT NULL CHECK (token_count >= 0),
    recorded_at timestamptz NOT NULL
);
CREATE INDEX IF NOT EXISTS provider_token_reservation_events_lookup_idx
    ON provider_token_reservation_events (provider_id, model_id, utc_date, event_id);
DROP TRIGGER IF EXISTS provider_token_reservation_events_no_update_or_delete ON provider_token_reservation_events;
CREATE TRIGGER provider_token_reservation_events_no_update_or_delete
    BEFORE UPDATE OR DELETE ON provider_token_reservation_events
    FOR EACH ROW EXECUTE FUNCTION reject_append_only_mutation();

CREATE TABLE IF NOT EXISTS provider_request_events (
    event_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    attempt_id varchar(64) NOT NULL,
    occurred_at timestamptz NOT NULL,
    provider_id text NOT NULL,
    model_id text NOT NULL,
    role text NOT NULL,
    task_id varchar(64),
    phase text,
    event_type text NOT NULL CHECK (event_type IN (
        'started', 'response_received', 'transport_error_unknown', 'provider_rejected'
    ))
);
CREATE INDEX IF NOT EXISTS provider_request_attempt_idx
    ON provider_request_events (attempt_id, event_id);
CREATE INDEX IF NOT EXISTS provider_request_task_idx
    ON provider_request_events (task_id, phase, event_id);
CREATE UNIQUE INDEX IF NOT EXISTS provider_request_started_once_idx
    ON provider_request_events (attempt_id)
    WHERE event_type = 'started';
CREATE UNIQUE INDEX IF NOT EXISTS provider_request_terminal_once_idx
    ON provider_request_events (attempt_id)
    WHERE event_type <> 'started';
DROP TRIGGER IF EXISTS provider_request_no_update_or_delete ON provider_request_events;
CREATE TRIGGER provider_request_no_update_or_delete
    BEFORE UPDATE OR DELETE ON provider_request_events
    FOR EACH ROW EXECUTE FUNCTION reject_append_only_mutation();

CREATE TABLE IF NOT EXISTS provider_request_reconciliations (
    attempt_id varchar(64) PRIMARY KEY,
    reconciled_at timestamptz NOT NULL,
    actor_id text NOT NULL,
    resolution text NOT NULL CHECK (resolution IN (
        'confirmed_received', 'confirmed_not_received', 'indeterminate'
    )),
    evidence_ref text NOT NULL
);
DROP TRIGGER IF EXISTS provider_reconciliation_no_update_or_delete ON provider_request_reconciliations;
CREATE TRIGGER provider_reconciliation_no_update_or_delete
    BEFORE UPDATE OR DELETE ON provider_request_reconciliations
    FOR EACH ROW EXECUTE FUNCTION reject_append_only_mutation();

CREATE TABLE IF NOT EXISTS provider_usage_events (
    event_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    occurred_at timestamptz NOT NULL,
    provider_id text NOT NULL,
    model_id text NOT NULL,
    role text NOT NULL,
    input_chars bigint NOT NULL CHECK (input_chars >= 0),
    output_chars bigint NOT NULL CHECK (output_chars >= 0),
    outcome text NOT NULL CHECK (outcome IN ('success', 'provider_error', 'output_rejected')),
    error_type text,
    input_tokens bigint CHECK (input_tokens IS NULL OR input_tokens >= 0),
    output_tokens bigint CHECK (output_tokens IS NULL OR output_tokens >= 0)
);
CREATE INDEX IF NOT EXISTS provider_usage_events_lookup_idx
    ON provider_usage_events (provider_id, model_id, occurred_at, event_id);
DROP TRIGGER IF EXISTS provider_usage_no_update_or_delete ON provider_usage_events;
CREATE TRIGGER provider_usage_no_update_or_delete
    BEFORE UPDATE OR DELETE ON provider_usage_events
    FOR EACH ROW EXECUTE FUNCTION reject_append_only_mutation();

CREATE TABLE IF NOT EXISTS free_tier_verifications (
    verification_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    provider_id text NOT NULL,
    model_id text NOT NULL,
    status text NOT NULL CHECK (status IN ('free', 'not_free', 'unknown')),
    verified_at timestamptz NOT NULL,
    recheck_after timestamptz NOT NULL,
    source_name text NOT NULL,
    source_url text NOT NULL
);
CREATE INDEX IF NOT EXISTS free_tier_latest_idx
    ON free_tier_verifications (provider_id, model_id, verified_at DESC, verification_id DESC);
DROP TRIGGER IF EXISTS free_tier_no_update_or_delete ON free_tier_verifications;
CREATE TRIGGER free_tier_no_update_or_delete
    BEFORE UPDATE OR DELETE ON free_tier_verifications
    FOR EACH ROW EXECUTE FUNCTION reject_append_only_mutation();

INSERT INTO schema_migrations (version, migration_name)
VALUES (2, '0002_approval_quota_provider_ledgers')
ON CONFLICT (version) DO NOTHING;

COMMIT;
),
    approved boolean NOT NULL,
    decided_at timestamptz NOT NULL
);
CREATE INDEX IF NOT EXISTS approval_events_lookup_idx
    ON approval_events (task_id, stage, approval_id);
DROP TRIGGER IF EXISTS approval_events_no_update_or_delete ON approval_events;
CREATE TRIGGER approval_events_no_update_or_delete
    BEFORE UPDATE OR DELETE ON approval_events
    FOR EACH ROW EXECUTE FUNCTION reject_append_only_mutation();

CREATE TABLE IF NOT EXISTS provider_daily_usage (
    provider_id text NOT NULL,
    utc_date date NOT NULL,
    requests bigint NOT NULL CHECK (requests >= 0),
    PRIMARY KEY (provider_id, utc_date)
);

CREATE TABLE IF NOT EXISTS provider_daily_token_events (
    event_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    provider_id text NOT NULL,
    model_id text NOT NULL,
    utc_date date NOT NULL,
    input_tokens bigint,
    output_tokens bigint,
    metered boolean NOT NULL,
    recorded_at timestamptz NOT NULL,
    CHECK (
        (metered = false AND input_tokens IS NULL AND output_tokens IS NULL)
        OR (metered = true AND input_tokens >= 0 AND output_tokens >= 0)
    )
);
CREATE INDEX IF NOT EXISTS provider_daily_token_lookup_idx
    ON provider_daily_token_events (provider_id, model_id, utc_date);
DROP TRIGGER IF EXISTS provider_daily_token_no_update_or_delete ON provider_daily_token_events;
CREATE TRIGGER provider_daily_token_no_update_or_delete
    BEFORE UPDATE OR DELETE ON provider_daily_token_events
    FOR EACH ROW EXECUTE FUNCTION reject_append_only_mutation();

CREATE TABLE IF NOT EXISTS provider_token_budget_limits (
    limit_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    provider_id text NOT NULL,
    model_id text NOT NULL,
    daily_limit bigint NOT NULL CHECK (daily_limit > 0),
    configured_at timestamptz NOT NULL
);
CREATE INDEX IF NOT EXISTS provider_token_budget_latest_idx
    ON provider_token_budget_limits (provider_id, model_id, configured_at DESC, limit_id DESC);
DROP TRIGGER IF EXISTS provider_token_budget_no_update_or_delete ON provider_token_budget_limits;
CREATE TRIGGER provider_token_budget_no_update_or_delete
    BEFORE UPDATE OR DELETE ON provider_token_budget_limits
    FOR EACH ROW EXECUTE FUNCTION reject_append_only_mutation();

CREATE TABLE IF NOT EXISTS provider_token_reservations (
    reservation_id varchar(64) PRIMARY KEY,
    provider_id text NOT NULL,
    model_id text NOT NULL,
    utc_date date NOT NULL,
    reserved_tokens bigint NOT NULL CHECK (reserved_tokens > 0),
    created_at timestamptz NOT NULL
);
CREATE INDEX IF NOT EXISTS provider_token_reservations_lookup_idx
    ON provider_token_reservations (provider_id, model_id, utc_date);

CREATE TABLE IF NOT EXISTS provider_token_reservation_events (
    event_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    reservation_id varchar(64) NOT NULL,
    provider_id text NOT NULL,
    model_id text NOT NULL,
    utc_date date NOT NULL,
    event_type text NOT NULL CHECK (event_type IN ('reserved', 'settled', 'unknown')),
    token_count bigint NOT NULL CHECK (token_count >= 0),
    recorded_at timestamptz NOT NULL
);
CREATE INDEX IF NOT EXISTS provider_token_reservation_events_lookup_idx
    ON provider_token_reservation_events (provider_id, model_id, utc_date, event_id);
DROP TRIGGER IF EXISTS provider_token_reservation_events_no_update_or_delete ON provider_token_reservation_events;
CREATE TRIGGER provider_token_reservation_events_no_update_or_delete
    BEFORE UPDATE OR DELETE ON provider_token_reservation_events
    FOR EACH ROW EXECUTE FUNCTION reject_append_only_mutation();

CREATE TABLE IF NOT EXISTS provider_request_events (
    event_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    attempt_id varchar(64) NOT NULL,
    occurred_at timestamptz NOT NULL,
    provider_id text NOT NULL,
    model_id text NOT NULL,
    role text NOT NULL,
    task_id varchar(64),
    phase text,
    event_type text NOT NULL CHECK (event_type IN (
        'started', 'response_received', 'transport_error_unknown', 'provider_rejected'
    ))
);
CREATE INDEX IF NOT EXISTS provider_request_attempt_idx
    ON provider_request_events (attempt_id, event_id);
CREATE INDEX IF NOT EXISTS provider_request_task_idx
    ON provider_request_events (task_id, phase, event_id);
DROP TRIGGER IF EXISTS provider_request_no_update_or_delete ON provider_request_events;
CREATE TRIGGER provider_request_no_update_or_delete
    BEFORE UPDATE OR DELETE ON provider_request_events
    FOR EACH ROW EXECUTE FUNCTION reject_append_only_mutation();

CREATE TABLE IF NOT EXISTS provider_request_reconciliations (
    attempt_id varchar(64) PRIMARY KEY,
    reconciled_at timestamptz NOT NULL,
    actor_id text NOT NULL,
    resolution text NOT NULL CHECK (resolution IN (
        'confirmed_received', 'confirmed_not_received', 'indeterminate'
    )),
    evidence_ref text NOT NULL
);
DROP TRIGGER IF EXISTS provider_reconciliation_no_update_or_delete ON provider_request_reconciliations;
CREATE TRIGGER provider_reconciliation_no_update_or_delete
    BEFORE UPDATE OR DELETE ON provider_request_reconciliations
    FOR EACH ROW EXECUTE FUNCTION reject_append_only_mutation();

CREATE TABLE IF NOT EXISTS provider_usage_events (
    event_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    occurred_at timestamptz NOT NULL,
    provider_id text NOT NULL,
    model_id text NOT NULL,
    role text NOT NULL,
    input_chars bigint NOT NULL CHECK (input_chars >= 0),
    output_chars bigint NOT NULL CHECK (output_chars >= 0),
    outcome text NOT NULL CHECK (outcome IN ('success', 'provider_error', 'output_rejected')),
    error_type text,
    input_tokens bigint CHECK (input_tokens IS NULL OR input_tokens >= 0),
    output_tokens bigint CHECK (output_tokens IS NULL OR output_tokens >= 0)
);
CREATE INDEX IF NOT EXISTS provider_usage_events_lookup_idx
    ON provider_usage_events (provider_id, model_id, occurred_at, event_id);
DROP TRIGGER IF EXISTS provider_usage_no_update_or_delete ON provider_usage_events;
CREATE TRIGGER provider_usage_no_update_or_delete
    BEFORE UPDATE OR DELETE ON provider_usage_events
    FOR EACH ROW EXECUTE FUNCTION reject_append_only_mutation();

CREATE TABLE IF NOT EXISTS free_tier_verifications (
    verification_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    provider_id text NOT NULL,
    model_id text NOT NULL,
    status text NOT NULL CHECK (status IN ('free', 'not_free', 'unknown')),
    verified_at timestamptz NOT NULL,
    recheck_after timestamptz NOT NULL,
    source_name text NOT NULL,
    source_url text NOT NULL
);
CREATE INDEX IF NOT EXISTS free_tier_latest_idx
    ON free_tier_verifications (provider_id, model_id, verified_at DESC, verification_id DESC);
DROP TRIGGER IF EXISTS free_tier_no_update_or_delete ON free_tier_verifications;
CREATE TRIGGER free_tier_no_update_or_delete
    BEFORE UPDATE OR DELETE ON free_tier_verifications
    FOR EACH ROW EXECUTE FUNCTION reject_append_only_mutation();

INSERT INTO schema_migrations (version, migration_name)
VALUES (2, '0002_approval_quota_provider_ledgers')
ON CONFLICT (version) DO NOTHING;

COMMIT;
),
    approved boolean NOT NULL,
    decided_at timestamptz NOT NULL
);
CREATE INDEX IF NOT EXISTS approval_events_lookup_idx
    ON approval_events (task_id, stage, approval_id);
DROP TRIGGER IF EXISTS approval_events_no_update_or_delete ON approval_events;
CREATE TRIGGER approval_events_no_update_or_delete
    BEFORE UPDATE OR DELETE ON approval_events
    FOR EACH ROW EXECUTE FUNCTION reject_append_only_mutation();

CREATE TABLE IF NOT EXISTS provider_daily_usage (
    provider_id text NOT NULL,
    utc_date date NOT NULL,
    requests bigint NOT NULL CHECK (requests >= 0),
    PRIMARY KEY (provider_id, utc_date)
);

CREATE TABLE IF NOT EXISTS provider_daily_token_events (
    event_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    provider_id text NOT NULL,
    model_id text NOT NULL,
    utc_date date NOT NULL,
    input_tokens bigint,
    output_tokens bigint,
    metered boolean NOT NULL,
    recorded_at timestamptz NOT NULL,
    CHECK (
        (metered = false AND input_tokens IS NULL AND output_tokens IS NULL)
        OR (metered = true AND input_tokens >= 0 AND output_tokens >= 0)
    )
);
CREATE INDEX IF NOT EXISTS provider_daily_token_lookup_idx
    ON provider_daily_token_events (provider_id, model_id, utc_date);
DROP TRIGGER IF EXISTS provider_daily_token_no_update_or_delete ON provider_daily_token_events;
CREATE TRIGGER provider_daily_token_no_update_or_delete
    BEFORE UPDATE OR DELETE ON provider_daily_token_events
    FOR EACH ROW EXECUTE FUNCTION reject_append_only_mutation();

-- Stable per-provider/model row used to serialize token-budget reservations and
-- policy changes. Adapters insert it if absent, then SELECT it FOR UPDATE.
CREATE TABLE IF NOT EXISTS provider_token_budget_guard (
    provider_id text NOT NULL,
    model_id text NOT NULL,
    touched_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (provider_id, model_id)
);

CREATE TABLE IF NOT EXISTS provider_token_budget_limits (
    limit_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    provider_id text NOT NULL,
    model_id text NOT NULL,
    daily_limit bigint NOT NULL CHECK (daily_limit > 0),
    configured_at timestamptz NOT NULL
);
CREATE INDEX IF NOT EXISTS provider_token_budget_latest_idx
    ON provider_token_budget_limits (provider_id, model_id, configured_at DESC, limit_id DESC);
DROP TRIGGER IF EXISTS provider_token_budget_no_update_or_delete ON provider_token_budget_limits;
CREATE TRIGGER provider_token_budget_no_update_or_delete
    BEFORE UPDATE OR DELETE ON provider_token_budget_limits
    FOR EACH ROW EXECUTE FUNCTION reject_append_only_mutation();

CREATE TABLE IF NOT EXISTS provider_token_reservations (
    reservation_id varchar(64) PRIMARY KEY,
    provider_id text NOT NULL,
    model_id text NOT NULL,
    utc_date date NOT NULL,
    reserved_tokens bigint NOT NULL CHECK (reserved_tokens > 0),
    created_at timestamptz NOT NULL
);
CREATE INDEX IF NOT EXISTS provider_token_reservations_lookup_idx
    ON provider_token_reservations (provider_id, model_id, utc_date);

CREATE TABLE IF NOT EXISTS provider_token_reservation_events (
    event_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    reservation_id varchar(64) NOT NULL,
    provider_id text NOT NULL,
    model_id text NOT NULL,
    utc_date date NOT NULL,
    event_type text NOT NULL CHECK (event_type IN ('reserved', 'settled', 'unknown')),
    token_count bigint NOT NULL CHECK (token_count >= 0),
    recorded_at timestamptz NOT NULL
);
CREATE INDEX IF NOT EXISTS provider_token_reservation_events_lookup_idx
    ON provider_token_reservation_events (provider_id, model_id, utc_date, event_id);
DROP TRIGGER IF EXISTS provider_token_reservation_events_no_update_or_delete ON provider_token_reservation_events;
CREATE TRIGGER provider_token_reservation_events_no_update_or_delete
    BEFORE UPDATE OR DELETE ON provider_token_reservation_events
    FOR EACH ROW EXECUTE FUNCTION reject_append_only_mutation();

CREATE TABLE IF NOT EXISTS provider_request_events (
    event_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    attempt_id varchar(64) NOT NULL,
    occurred_at timestamptz NOT NULL,
    provider_id text NOT NULL,
    model_id text NOT NULL,
    role text NOT NULL,
    task_id varchar(64),
    phase text,
    event_type text NOT NULL CHECK (event_type IN (
        'started', 'response_received', 'transport_error_unknown', 'provider_rejected'
    ))
);
CREATE INDEX IF NOT EXISTS provider_request_attempt_idx
    ON provider_request_events (attempt_id, event_id);
CREATE INDEX IF NOT EXISTS provider_request_task_idx
    ON provider_request_events (task_id, phase, event_id);
CREATE UNIQUE INDEX IF NOT EXISTS provider_request_started_once_idx
    ON provider_request_events (attempt_id)
    WHERE event_type = 'started';
CREATE UNIQUE INDEX IF NOT EXISTS provider_request_terminal_once_idx
    ON provider_request_events (attempt_id)
    WHERE event_type <> 'started';
DROP TRIGGER IF EXISTS provider_request_no_update_or_delete ON provider_request_events;
CREATE TRIGGER provider_request_no_update_or_delete
    BEFORE UPDATE OR DELETE ON provider_request_events
    FOR EACH ROW EXECUTE FUNCTION reject_append_only_mutation();

CREATE TABLE IF NOT EXISTS provider_request_reconciliations (
    attempt_id varchar(64) PRIMARY KEY,
    reconciled_at timestamptz NOT NULL,
    actor_id text NOT NULL,
    resolution text NOT NULL CHECK (resolution IN (
        'confirmed_received', 'confirmed_not_received', 'indeterminate'
    )),
    evidence_ref text NOT NULL
);
DROP TRIGGER IF EXISTS provider_reconciliation_no_update_or_delete ON provider_request_reconciliations;
CREATE TRIGGER provider_reconciliation_no_update_or_delete
    BEFORE UPDATE OR DELETE ON provider_request_reconciliations
    FOR EACH ROW EXECUTE FUNCTION reject_append_only_mutation();

CREATE TABLE IF NOT EXISTS provider_usage_events (
    event_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    occurred_at timestamptz NOT NULL,
    provider_id text NOT NULL,
    model_id text NOT NULL,
    role text NOT NULL,
    input_chars bigint NOT NULL CHECK (input_chars >= 0),
    output_chars bigint NOT NULL CHECK (output_chars >= 0),
    outcome text NOT NULL CHECK (outcome IN ('success', 'provider_error', 'output_rejected')),
    error_type text,
    input_tokens bigint CHECK (input_tokens IS NULL OR input_tokens >= 0),
    output_tokens bigint CHECK (output_tokens IS NULL OR output_tokens >= 0)
);
CREATE INDEX IF NOT EXISTS provider_usage_events_lookup_idx
    ON provider_usage_events (provider_id, model_id, occurred_at, event_id);
DROP TRIGGER IF EXISTS provider_usage_no_update_or_delete ON provider_usage_events;
CREATE TRIGGER provider_usage_no_update_or_delete
    BEFORE UPDATE OR DELETE ON provider_usage_events
    FOR EACH ROW EXECUTE FUNCTION reject_append_only_mutation();

CREATE TABLE IF NOT EXISTS free_tier_verifications (
    verification_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    provider_id text NOT NULL,
    model_id text NOT NULL,
    status text NOT NULL CHECK (status IN ('free', 'not_free', 'unknown')),
    verified_at timestamptz NOT NULL,
    recheck_after timestamptz NOT NULL,
    source_name text NOT NULL,
    source_url text NOT NULL
);
CREATE INDEX IF NOT EXISTS free_tier_latest_idx
    ON free_tier_verifications (provider_id, model_id, verified_at DESC, verification_id DESC);
DROP TRIGGER IF EXISTS free_tier_no_update_or_delete ON free_tier_verifications;
CREATE TRIGGER free_tier_no_update_or_delete
    BEFORE UPDATE OR DELETE ON free_tier_verifications
    FOR EACH ROW EXECUTE FUNCTION reject_append_only_mutation();

INSERT INTO schema_migrations (version, migration_name)
VALUES (2, '0002_approval_quota_provider_ledgers')
ON CONFLICT (version) DO NOTHING;

COMMIT;
),
    approved boolean NOT NULL,
    decided_at timestamptz NOT NULL
);
CREATE INDEX IF NOT EXISTS approval_events_lookup_idx
    ON approval_events (task_id, stage, approval_id);
DROP TRIGGER IF EXISTS approval_events_no_update_or_delete ON approval_events;
CREATE TRIGGER approval_events_no_update_or_delete
    BEFORE UPDATE OR DELETE ON approval_events
    FOR EACH ROW EXECUTE FUNCTION reject_append_only_mutation();

CREATE TABLE IF NOT EXISTS provider_daily_usage (
    provider_id text NOT NULL,
    utc_date date NOT NULL,
    requests bigint NOT NULL CHECK (requests >= 0),
    PRIMARY KEY (provider_id, utc_date)
);

CREATE TABLE IF NOT EXISTS provider_daily_token_events (
    event_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    provider_id text NOT NULL,
    model_id text NOT NULL,
    utc_date date NOT NULL,
    input_tokens bigint,
    output_tokens bigint,
    metered boolean NOT NULL,
    recorded_at timestamptz NOT NULL,
    CHECK (
        (metered = false AND input_tokens IS NULL AND output_tokens IS NULL)
        OR (metered = true AND input_tokens >= 0 AND output_tokens >= 0)
    )
);
CREATE INDEX IF NOT EXISTS provider_daily_token_lookup_idx
    ON provider_daily_token_events (provider_id, model_id, utc_date);
DROP TRIGGER IF EXISTS provider_daily_token_no_update_or_delete ON provider_daily_token_events;
CREATE TRIGGER provider_daily_token_no_update_or_delete
    BEFORE UPDATE OR DELETE ON provider_daily_token_events
    FOR EACH ROW EXECUTE FUNCTION reject_append_only_mutation();

CREATE TABLE IF NOT EXISTS provider_token_budget_limits (
    limit_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    provider_id text NOT NULL,
    model_id text NOT NULL,
    daily_limit bigint NOT NULL CHECK (daily_limit > 0),
    configured_at timestamptz NOT NULL
);
CREATE INDEX IF NOT EXISTS provider_token_budget_latest_idx
    ON provider_token_budget_limits (provider_id, model_id, configured_at DESC, limit_id DESC);
DROP TRIGGER IF EXISTS provider_token_budget_no_update_or_delete ON provider_token_budget_limits;
CREATE TRIGGER provider_token_budget_no_update_or_delete
    BEFORE UPDATE OR DELETE ON provider_token_budget_limits
    FOR EACH ROW EXECUTE FUNCTION reject_append_only_mutation();

CREATE TABLE IF NOT EXISTS provider_token_reservations (
    reservation_id varchar(64) PRIMARY KEY,
    provider_id text NOT NULL,
    model_id text NOT NULL,
    utc_date date NOT NULL,
    reserved_tokens bigint NOT NULL CHECK (reserved_tokens > 0),
    created_at timestamptz NOT NULL
);
CREATE INDEX IF NOT EXISTS provider_token_reservations_lookup_idx
    ON provider_token_reservations (provider_id, model_id, utc_date);

CREATE TABLE IF NOT EXISTS provider_token_reservation_events (
    event_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    reservation_id varchar(64) NOT NULL,
    provider_id text NOT NULL,
    model_id text NOT NULL,
    utc_date date NOT NULL,
    event_type text NOT NULL CHECK (event_type IN ('reserved', 'settled', 'unknown')),
    token_count bigint NOT NULL CHECK (token_count >= 0),
    recorded_at timestamptz NOT NULL
);
CREATE INDEX IF NOT EXISTS provider_token_reservation_events_lookup_idx
    ON provider_token_reservation_events (provider_id, model_id, utc_date, event_id);
DROP TRIGGER IF EXISTS provider_token_reservation_events_no_update_or_delete ON provider_token_reservation_events;
CREATE TRIGGER provider_token_reservation_events_no_update_or_delete
    BEFORE UPDATE OR DELETE ON provider_token_reservation_events
    FOR EACH ROW EXECUTE FUNCTION reject_append_only_mutation();

CREATE TABLE IF NOT EXISTS provider_request_events (
    event_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    attempt_id varchar(64) NOT NULL,
    occurred_at timestamptz NOT NULL,
    provider_id text NOT NULL,
    model_id text NOT NULL,
    role text NOT NULL,
    task_id varchar(64),
    phase text,
    event_type text NOT NULL CHECK (event_type IN (
        'started', 'response_received', 'transport_error_unknown', 'provider_rejected'
    ))
);
CREATE INDEX IF NOT EXISTS provider_request_attempt_idx
    ON provider_request_events (attempt_id, event_id);
CREATE INDEX IF NOT EXISTS provider_request_task_idx
    ON provider_request_events (task_id, phase, event_id);
DROP TRIGGER IF EXISTS provider_request_no_update_or_delete ON provider_request_events;
CREATE TRIGGER provider_request_no_update_or_delete
    BEFORE UPDATE OR DELETE ON provider_request_events
    FOR EACH ROW EXECUTE FUNCTION reject_append_only_mutation();

CREATE TABLE IF NOT EXISTS provider_request_reconciliations (
    attempt_id varchar(64) PRIMARY KEY,
    reconciled_at timestamptz NOT NULL,
    actor_id text NOT NULL,
    resolution text NOT NULL CHECK (resolution IN (
        'confirmed_received', 'confirmed_not_received', 'indeterminate'
    )),
    evidence_ref text NOT NULL
);
DROP TRIGGER IF EXISTS provider_reconciliation_no_update_or_delete ON provider_request_reconciliations;
CREATE TRIGGER provider_reconciliation_no_update_or_delete
    BEFORE UPDATE OR DELETE ON provider_request_reconciliations
    FOR EACH ROW EXECUTE FUNCTION reject_append_only_mutation();

CREATE TABLE IF NOT EXISTS provider_usage_events (
    event_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    occurred_at timestamptz NOT NULL,
    provider_id text NOT NULL,
    model_id text NOT NULL,
    role text NOT NULL,
    input_chars bigint NOT NULL CHECK (input_chars >= 0),
    output_chars bigint NOT NULL CHECK (output_chars >= 0),
    outcome text NOT NULL CHECK (outcome IN ('success', 'provider_error', 'output_rejected')),
    error_type text,
    input_tokens bigint CHECK (input_tokens IS NULL OR input_tokens >= 0),
    output_tokens bigint CHECK (output_tokens IS NULL OR output_tokens >= 0)
);
CREATE INDEX IF NOT EXISTS provider_usage_events_lookup_idx
    ON provider_usage_events (provider_id, model_id, occurred_at, event_id);
DROP TRIGGER IF EXISTS provider_usage_no_update_or_delete ON provider_usage_events;
CREATE TRIGGER provider_usage_no_update_or_delete
    BEFORE UPDATE OR DELETE ON provider_usage_events
    FOR EACH ROW EXECUTE FUNCTION reject_append_only_mutation();

CREATE TABLE IF NOT EXISTS free_tier_verifications (
    verification_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    provider_id text NOT NULL,
    model_id text NOT NULL,
    status text NOT NULL CHECK (status IN ('free', 'not_free', 'unknown')),
    verified_at timestamptz NOT NULL,
    recheck_after timestamptz NOT NULL,
    source_name text NOT NULL,
    source_url text NOT NULL
);
CREATE INDEX IF NOT EXISTS free_tier_latest_idx
    ON free_tier_verifications (provider_id, model_id, verified_at DESC, verification_id DESC);
DROP TRIGGER IF EXISTS free_tier_no_update_or_delete ON free_tier_verifications;
CREATE TRIGGER free_tier_no_update_or_delete
    BEFORE UPDATE OR DELETE ON free_tier_verifications
    FOR EACH ROW EXECUTE FUNCTION reject_append_only_mutation();

INSERT INTO schema_migrations (version, migration_name)
VALUES (2, '0002_approval_quota_provider_ledgers')
ON CONFLICT (version) DO NOTHING;

COMMIT;
