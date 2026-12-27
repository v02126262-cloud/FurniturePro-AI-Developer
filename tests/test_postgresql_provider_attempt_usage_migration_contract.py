from pathlib import Path
import unittest


MIGRATION = (
    Path(__file__).resolve().parents[1]
    / "migrations"
    / "postgresql"
    / "0017_provider_attempt_usage_evidence.sql"
)


class PostgreSQLProviderAttemptUsageMigrationTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.sql = MIGRATION.read_text(encoding="utf-8")
        cls.normalized = " ".join(cls.sql.lower().split())

    def test_migration_is_ordered_transactional_and_serialized(self):
        self.assertTrue(self.sql.lstrip().startswith("-- PostgreSQL migration 0017"))
        self.assertIn("\nbegin;", self.sql.lower())
        self.assertTrue(self.sql.rstrip().endswith("COMMIT;"))
        self.assertIn("pg_advisory_xact_lock(731904221, 0)", self.normalized)
        self.assertIn(
            "version = 16 and migration_name = '0016_durable_provider_attempt_state'",
            self.normalized,
        )

    def test_attempt_projection_links_terminal_usage_to_immutable_event(self):
        self.assertIn("add column usage_event_id bigint", self.normalized)
        self.assertIn(
            "references provider_daily_token_events(event_id) on delete restrict",
            self.normalized,
        )
        self.assertIn("provider_attempt_usage_event_state_chk", self.normalized)
        self.assertIn(
            "(state in ('success','failure','unknown') and usage_event_id is not null)",
            self.normalized,
        )
        self.assertIn(
            "(state in ('prepared','dispatch_intent','not_sent') and usage_event_id is null)",
            self.normalized,
        )

    def test_usage_trigger_validates_exact_metered_and_unknown_evidence(self):
        self.assertIn("create function validate_provider_attempt_usage_event()", self.normalized)
        self.assertIn("usage_event.provider_id is distinct from new.provider_id", self.normalized)
        self.assertIn("usage_event.model_id is distinct from new.model_id", self.normalized)
        self.assertIn("usage_event.utc_date is distinct from new.utc_date", self.normalized)
        self.assertIn("usage_event.metered is distinct from true", self.normalized)
        self.assertIn("usage_event.metered is distinct from false", self.normalized)
        self.assertIn("new.input_tokens", self.normalized)
        self.assertIn("new.output_tokens", self.normalized)
        self.assertIn("before update of state,usage_event_id,input_tokens,output_tokens", self.normalized)

    def test_migration_fails_closed_if_unlinked_terminal_attempts_already_exist(self):
        self.assertIn(
            "terminal attempts already exist without linked usage evidence",
            self.normalized,
        )
        self.assertIn("where state in ('success','failure','unknown','not_sent')", self.normalized)


if __name__ == "__main__":
    unittest.main()
