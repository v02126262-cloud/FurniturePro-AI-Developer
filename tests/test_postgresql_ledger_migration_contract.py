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


if __name__ == "__main__":
    unittest.main()
