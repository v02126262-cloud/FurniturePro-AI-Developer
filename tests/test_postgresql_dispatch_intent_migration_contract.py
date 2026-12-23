from pathlib import Path
import unittest


MIGRATION = (
    Path(__file__).resolve().parents[1]
    / "migrations"
    / "postgresql"
    / "0012_require_dispatch_intent_for_linked_settlement.sql"
)


class PostgreSQLDispatchIntentSettlementMigrationTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.sql = MIGRATION.read_text(encoding="utf-8")
        cls.normalized = " ".join(cls.sql.lower().split())

    def test_migration_is_ordered_transactional_and_preserves_history(self):
        self.assertTrue(self.sql.lstrip().startswith("-- PostgreSQL migration 0012"))
        self.assertIn("begin;", self.normalized)
        self.assertTrue(self.normalized.endswith("commit;"))
        self.assertIn("pg_advisory_xact_lock(731904221, 0)", self.normalized)
        self.assertIn(
            "version = 11 and migration_name = '0011_agent_handoff_journal'",
            self.normalized,
        )
        self.assertNotIn("update provider_token_reservation_events", self.normalized)
        self.assertNotIn("delete from provider_token_reservation_events", self.normalized)

    def test_linked_settlement_requires_matching_dispatch_intent(self):
        self.assertIn("new.event_type in ('settled', 'unknown')", self.normalized)
        self.assertIn("new.attempt_id is not null", self.normalized)
        self.assertIn("dispatched.event_type = 'dispatch_intent'", self.normalized)
        self.assertIn("dispatched.attempt_id = new.attempt_id", self.normalized)
        self.assertIn(
            "linked token reservation cannot settle before dispatch intent",
            self.normalized,
        )

    def test_legacy_unlinked_reservations_keep_compatibility(self):
        self.assertIn("null attempt_id is the explicit legacy compatibility path", self.normalized)


if __name__ == "__main__":
    unittest.main()
