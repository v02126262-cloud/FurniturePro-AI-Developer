from pathlib import Path
import unittest


MIGRATION = (
    Path(__file__).resolve().parents[1]
    / "migrations"
    / "postgresql"
    / "0018_require_verified_free_tier_for_parent_owned_attempts.sql"
)


class PostgreSQLVerifiedFreeTierMigrationTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.sql = MIGRATION.read_text(encoding="utf-8")
        cls.normalized = " ".join(cls.sql.lower().split())

    def test_migration_is_ordered_transactional_and_serialized(self):
        self.assertTrue(self.sql.lstrip().startswith("-- PostgreSQL migration 0018"))
        self.assertIn("\nbegin;", self.sql.lower())
        self.assertTrue(self.sql.rstrip().endswith("COMMIT;"))
        self.assertIn("pg_advisory_xact_lock(731904221, 0)", self.normalized)
        self.assertIn(
            "version = 17 and migration_name = '0017_provider_attempt_usage_evidence'",
            self.normalized,
        )

    def test_policy_is_persisted_for_existing_and_new_attempts(self):
        self.assertIn(
            "add column require_verified_free_tier boolean not null default false",
            self.normalized,
        )
        self.assertIn("provider_attempt_verified_free_tier_bool_chk", self.normalized)
        self.assertIn("create function protect_provider_attempt_free_tier_policy()", self.normalized)
        self.assertIn("old.require_verified_free_tier is distinct from new.require_verified_free_tier", self.normalized)
        self.assertIn("provider_attempt_free_tier_policy_immutable", self.normalized)


if __name__ == "__main__":
    unittest.main()
