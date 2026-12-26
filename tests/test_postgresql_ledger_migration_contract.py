from pathlib import Path
import unittest


MIGRATION = (
    Path(__file__).resolve().parents[1]
    / "migrations"
    / "postgresql"
    / "0002_approval_quota_provider_ledgers.sql"
)


class PostgreSQLLedgerMigrationContractTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.sql = MIGRATION.read_text(encoding="utf-8")
        cls.normalized = " ".join(cls.sql.lower().split())

    def test_migration_is_serialized_and_requires_core_schema(self):
        self.assertTrue(self.sql.lstrip().startswith("-- PostgreSQL migration"))
        self.assertIn("begin;", self.normalized)
        self.assertTrue(self.normalized.endswith("commit;"))
        self.assertIn("pg_advisory_xact_lock(731904221, 0)", self.normalized)
        self.assertIn("version = 1 and migration_name = '0001_core_persistence'", self.normalized)
        self.assertIn("version = 2 and migration_name <>", self.normalized)

    def test_approval_and_request_quota_constraints(self):
        self.assertIn("create table if not exists approval_events", self.normalized)
        self.assertIn("'sandbox_execution'", self.normalized)
        self.assertIn("scope_digest text not null check", self.normalized)
        self.assertIn("length(scope_digest) = 64", self.normalized)
        self.assertIn("scope_digest !~ '[^0-9a-f]'", self.normalized)
        self.assertIn("create table if not exists provider_daily_usage", self.normalized)
        self.assertIn("primary key (provider_id, utc_date)", self.normalized)
        self.assertIn("requests bigint not null check (requests >= 0)", self.normalized)

    def test_token_budget_preserves_unknown_usage_and_reservations(self):
        self.assertIn("create table if not exists provider_daily_token_events", self.normalized)
        self.assertIn("metered = false and input_tokens is null and output_tokens is null", self.normalized)
        self.assertIn("create table if not exists provider_token_budget_guard", self.normalized)
        self.assertIn("primary key (provider_id, model_id)", self.normalized)
        self.assertIn("create table if not exists provider_token_budget_limits", self.normalized)
        self.assertIn("create table if not exists provider_token_reservations", self.normalized)
        self.assertIn("create table if not exists provider_token_reservation_events", self.normalized)
        self.assertIn("event_type in ('reserved', 'settled', 'unknown')", self.normalized)

    def test_provider_journal_and_evidence_are_append_only(self):
        for table in (
            "provider_request_events",
            "provider_request_reconciliations",
            "provider_usage_events",
            "free_tier_verifications",
        ):
            self.assertIn(f"create table if not exists {table}", self.normalized)
        self.assertIn("'transport_error_unknown'", self.normalized)
        self.assertIn("provider_request_started_once_idx", self.normalized)
        self.assertIn("provider_request_terminal_once_idx", self.normalized)
        self.assertIn("'confirmed_not_received'", self.normalized)
        self.assertIn("'not_free'", self.normalized)
        self.assertGreaterEqual(
            self.normalized.count("before update or delete on"),
            7,
        )

    def test_migration_contains_no_secrets_or_external_dependencies(self):
        self.assertNotIn("create extension", self.normalized)
        self.assertNotIn("password", self.normalized)
        self.assertNotIn("api_key", self.normalized)
        self.assertNotIn("insert into schema_migrations", self.normalized)



TOKEN_METERING_MIGRATION = (
    Path(__file__).resolve().parents[1]
    / "migrations"
    / "postgresql"
    / "0005_require_exact_metered_token_counts.sql"
)


class PostgreSQLTokenMeteringMigrationContractTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.sql = TOKEN_METERING_MIGRATION.read_text(encoding="utf-8")
        cls.normalized = " ".join(cls.sql.lower().split())

    def test_migration_is_transactional_serialized_and_follows_ledger_protection(self):
        self.assertTrue(self.sql.lstrip().startswith("-- PostgreSQL migration"))
        self.assertIn("begin;", self.normalized)
        self.assertTrue(self.normalized.endswith("commit;"))
        self.assertIn("pg_advisory_xact_lock(731904221, 0)", self.normalized)
        self.assertIn(
            "version = 4 and migration_name = '0004_immutable_schema_migration_ledger'",
            self.normalized,
        )
        self.assertIn("version = 5 and migration_name <>", self.normalized)

    def test_metered_usage_requires_both_exact_token_counts(self):
        self.assertIn("alter table provider_daily_token_events", self.normalized)
        self.assertIn("add constraint provider_daily_token_metering_shape_chk", self.normalized)
        self.assertIn("metered = false and input_tokens is null and output_tokens is null", self.normalized)
        self.assertIn(
            "metered = true and input_tokens is not null and output_tokens is not null",
            self.normalized,
        )
        self.assertIn("input_tokens >= 0 and output_tokens >= 0", self.normalized)
        self.assertIn("do $preflight$", self.normalized)
        self.assertIn("contains legacy rows", self.normalized)
        self.assertIn("reconcile them before retrying", self.normalized)
        self.assertNotIn("update provider_daily_token_events", self.normalized)
        self.assertNotIn("delete from provider_daily_token_events", self.normalized)
        self.assertNotIn("drop table", self.normalized)
        self.assertNotIn("drop constraint", self.normalized)



TRUNCATE_PROTECTION_MIGRATION = (
    Path(__file__).resolve().parents[1]
    / "migrations"
    / "postgresql"
    / "0006_protect_append_only_ledgers_from_truncate.sql"
)


class PostgreSQLTruncateProtectionMigrationTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.sql = TRUNCATE_PROTECTION_MIGRATION.read_text(encoding="utf-8")
        cls.normalized = " ".join(cls.sql.lower().split())

    def test_migration_is_transactional_serialized_and_follows_exact_metering(self):
        self.assertTrue(self.sql.lstrip().startswith("-- PostgreSQL migration"))
        self.assertIn("begin;", self.normalized)
        self.assertTrue(self.normalized.endswith("commit;"))
        self.assertIn("pg_advisory_xact_lock(731904221, 0)", self.normalized)
        self.assertIn(
            "version = 5 and migration_name = '0005_require_exact_metered_token_counts'",
            self.normalized,
        )
        self.assertIn("version = 6 and migration_name <>", self.normalized)
        self.assertIn("to_regclass", self.normalized)

    def test_every_append_only_evidence_table_rejects_truncate(self):
        tables = (
            "queue_events", "artifacts", "approval_events",
            "provider_daily_token_events", "provider_token_budget_limits",
            "provider_token_reservation_events", "provider_request_events",
            "provider_request_reconciliations", "provider_usage_events",
            "free_tier_verifications", "github_issue_intake",
        )
        for table in tables:
            self.assertIn(f"before truncate on {table}", self.normalized)
        self.assertEqual(self.normalized.count("before truncate on"), len(tables))
        self.assertEqual(
            self.normalized.count("execute function reject_append_only_mutation()"),
            len(tables),
        )



QUOTA_STATE_MIGRATION = (
    Path(__file__).resolve().parents[1]
    / "migrations"
    / "postgresql"
    / "0007_protect_quota_state_and_reservation_lifecycle.sql"
)


class PostgreSQLQuotaStateMigrationTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.sql = QUOTA_STATE_MIGRATION.read_text(encoding="utf-8")
        cls.normalized = " ".join(cls.sql.lower().split())

    def test_migration_is_transactional_serialized_and_follows_truncate_protection(self):
        self.assertTrue(self.sql.lstrip().startswith("-- PostgreSQL migration"))
        self.assertIn("begin;", self.normalized)
        self.assertTrue(self.normalized.endswith("commit;"))
        self.assertIn("pg_advisory_xact_lock(731904221, 0)", self.normalized)
        self.assertIn(
            "version = 6 and migration_name = '0006_protect_append_only_ledgers_from_truncate'",
            self.normalized,
        )
        self.assertIn("version = 7 and migration_name <>", self.normalized)
        self.assertIn("to_regclass", self.normalized)
        self.assertIn("using errcode = 'p0001'", self.normalized)

    def test_quota_counters_and_budget_guard_rows_cannot_be_reset(self):
        self.assertIn("create trigger provider_daily_usage_no_rollback", self.normalized)
        self.assertIn("before update on provider_daily_usage", self.normalized)
        self.assertIn("new.requests < old.requests", self.normalized)
        self.assertIn("before delete on provider_daily_usage", self.normalized)
        self.assertIn("before truncate on provider_daily_usage", self.normalized)
        self.assertIn(
            "before update or delete on provider_token_budget_guard",
            self.normalized,
        )
        self.assertIn("before truncate on provider_token_budget_guard", self.normalized)

    def test_reservation_release_requires_matching_single_terminal_event(self):
        self.assertIn("provider_token_reservation_reserved_once_idx", self.normalized)
        self.assertIn("provider_token_reservation_terminal_once_idx", self.normalized)
        self.assertIn(
            "before insert on provider_token_reservation_events",
            self.normalized,
        )
        self.assertIn(
            "before update on provider_token_reservations",
            self.normalized,
        )
        self.assertIn(
            "before delete on provider_token_reservations",
            self.normalized,
        )
        self.assertIn(
            "provider_token_reservations_delete_requires_terminal_event",
            self.normalized,
        )
        self.assertIn("before truncate on provider_token_reservations", self.normalized)
        self.assertIn("event_type in ('settled', 'unknown')", self.normalized)
        self.assertIn("active reservation has inconsistent lifecycle evidence", self.normalized)
        self.assertNotIn("drop table", self.normalized)




RESERVATION_USAGE_MIGRATION = (
    Path(__file__).resolve().parents[1]
    / "migrations"
    / "postgresql"
    / "0008_link_reservation_terminals_to_usage.sql"
)


class PostgreSQLReservationUsageMigrationTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.sql = RESERVATION_USAGE_MIGRATION.read_text(encoding="utf-8")
        cls.normalized = " ".join(cls.sql.lower().split())

    def test_migration_is_ordered_transactional_and_preserves_legacy_history(self):
        self.assertTrue(self.sql.lstrip().startswith("-- PostgreSQL migration"))
        self.assertIn("begin;", self.normalized)
        self.assertTrue(self.normalized.endswith("commit;"))
        self.assertIn("pg_advisory_xact_lock(731904221, 0)", self.normalized)
        self.assertIn(
            "version = 7 and migration_name = '0007_protect_quota_state_and_reservation_lifecycle'",
            self.normalized,
        )
        self.assertIn("add column usage_event_id bigint", self.normalized)
        self.assertIn("usage_event_id bigint references provider_daily_token_events(event_id)", self.normalized)
        self.assertIn("check (usage_event_id is null or event_type in ('settled', 'unknown'))", self.normalized)
        self.assertNotIn("update provider_token_reservation_events", self.normalized)
        self.assertNotIn("delete from provider_token_reservation_events", self.normalized)

    def test_new_terminal_events_require_matching_immutable_exact_usage(self):
        self.assertIn("provider_token_reservation_usage_event_once_idx", self.normalized)
        self.assertIn("new.usage_event_id is null", self.normalized)
        self.assertIn("usage_event.provider_id is distinct from new.provider_id", self.normalized)
        self.assertIn("usage_event.model_id is distinct from new.model_id", self.normalized)
        self.assertIn("usage_event.utc_date is distinct from new.utc_date", self.normalized)
        self.assertIn("usage_event.input_tokens + usage_event.output_tokens <> new.token_count", self.normalized)
        self.assertIn("unknown reservation outcome must reference an unmetered usage event", self.normalized)

    def test_active_reservations_require_a_matching_start_event_at_commit(self):
        self.assertIn(
            "create constraint trigger provider_token_reservations_require_start_event",
            self.normalized,
        )
        self.assertIn("deferrable initially deferred", self.normalized)
        self.assertIn("after insert on provider_token_reservations", self.normalized)
        self.assertIn("cannot commit without a reserved event", self.normalized)




NOT_SENT_MIGRATION = (
    Path(__file__).resolve().parents[1]
    / "migrations"
    / "postgresql"
    / "0009_provider_request_not_sent.sql"
)


class PostgreSQLNotSentMigrationContractTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.sql = NOT_SENT_MIGRATION.read_text(encoding="utf-8")
        cls.normalized = " ".join(cls.sql.lower().split())

    def test_migration_is_ordered_transactional_and_preserves_append_only_history(self):
        self.assertTrue(self.sql.lstrip().startswith("-- PostgreSQL migration 0009"))
        self.assertIn("begin;", self.normalized)
        self.assertTrue(self.normalized.endswith("commit;"))
        self.assertIn("pg_advisory_xact_lock(731904221, 0)", self.normalized)
        self.assertIn(
            "version = 8 and migration_name = '0008_link_reservation_terminals_to_usage'",
            self.normalized,
        )
        self.assertIn("drop constraint if exists provider_request_events_event_type_check", self.normalized)
        self.assertIn("'provider_rejected', 'not_sent'", self.normalized)
        self.assertNotIn("update provider_request_events", self.normalized)
        self.assertNotIn("delete from provider_request_events", self.normalized)



TOKEN_DISPATCH_RECOVERY_MIGRATION = (
    Path(__file__).resolve().parents[1]
    / "migrations"
    / "postgresql"
    / "0010_token_reservation_dispatch_recovery.sql"
)


class PostgreSQLTokenDispatchRecoveryMigrationTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.sql = TOKEN_DISPATCH_RECOVERY_MIGRATION.read_text(encoding="utf-8")
        cls.normalized = " ".join(cls.sql.lower().split())

    def test_migration_is_ordered_transactional_and_preserves_immutable_history(self):
        self.assertTrue(self.sql.lstrip().startswith("-- PostgreSQL migration 0010"))
        self.assertIn("begin;", self.normalized)
        self.assertTrue(self.normalized.endswith("commit;"))
        self.assertIn("pg_advisory_xact_lock(731904221, 0)", self.normalized)
        self.assertIn(
            "version = 9 and migration_name = '0009_provider_request_not_sent'",
            self.normalized,
        )
        self.assertIn("add column attempt_id varchar(64)", self.normalized)
        self.assertIn("'dispatch_intent'", self.normalized)
        self.assertIn("'not_sent'", self.normalized)
        self.assertNotIn("update provider_token_reservation_events", self.normalized)
        self.assertNotIn("delete from provider_token_reservation_events", self.normalized)

    def test_release_requires_absent_dispatch_marker_and_terminal_evidence(self):
        self.assertIn("provider_token_reservation_dispatch_once_idx", self.normalized)
        self.assertIn("provider_token_reservation_terminal_once_idx", self.normalized)
        self.assertIn("new.event_type = 'dispatch_intent'", self.normalized)
        self.assertIn("new.event_type = 'not_sent'", self.normalized)
        self.assertIn("event_type = 'dispatch_intent'", self.normalized)
        self.assertIn("event_type in ('settled', 'unknown', 'not_sent')", self.normalized)
        self.assertIn("for update", self.normalized)
        self.assertIn("attempt_id is distinct from active_reservation.attempt_id", self.normalized)

if __name__ == "__main__":
    unittest.main()
