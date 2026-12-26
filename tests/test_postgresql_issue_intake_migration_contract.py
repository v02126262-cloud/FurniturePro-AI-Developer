from pathlib import Path
import unittest


MIGRATION = (
    Path(__file__).resolve().parents[1]
    / "migrations"
    / "postgresql"
    / "0003_github_issue_intake.sql"
)


class PostgreSQLIssueIntakeMigrationContractTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.sql = MIGRATION.read_text(encoding="utf-8")
        cls.normalized = " ".join(cls.sql.lower().split())

    def test_migration_is_ordered_serialized_and_transactional(self):
        self.assertTrue(self.sql.lstrip().startswith("-- PostgreSQL migration"))
        self.assertIn("begin;", self.normalized)
        self.assertTrue(self.normalized.endswith("commit;"))
        self.assertIn("pg_advisory_xact_lock(731904221, 0)", self.normalized)
        self.assertIn("version = 2 and migration_name = '0002_approval_quota_provider_ledgers'", self.normalized)
        self.assertIn("version = 3 and migration_name <>", self.normalized)

    def test_source_identity_and_normalized_digest_are_unique_and_bounded(self):
        self.assertIn("create table if not exists github_issue_intake", self.normalized)
        self.assertIn("primary key (repository, issue_number)", self.normalized)
        self.assertIn("content_sha256 char(64) not null", self.normalized)
        self.assertIn("content_sha256 ~ '^[0-9a-f]{64}$'", self.normalized)
        self.assertIn("task_id varchar(64) not null unique", self.normalized)
        self.assertIn("check (issue_number > 0)", self.normalized)
        self.assertIn("check (issue_url = 'https://github.com/' || repository || '/issues/' || issue_number::text)", self.normalized)

    def test_queue_foreign_key_is_deferred_for_single_transaction_commit(self):
        self.assertIn(
            "references queued_tasks(task_id) on delete restrict deferrable initially deferred",
            self.normalized,
        )

    def test_issue_identity_ledger_is_database_append_only(self):
        self.assertIn("create trigger github_issue_intake_no_update_or_delete", self.normalized)
        self.assertIn("before update or delete on github_issue_intake", self.normalized)
        self.assertIn("execute function reject_append_only_mutation()", self.normalized)

    def test_migration_does_not_store_credentials_or_drop_existing_data(self):
        self.assertNotIn("drop table", self.normalized)
        self.assertNotIn("password", self.normalized)
        self.assertNotIn("api_key", self.normalized)


if __name__ == "__main__":
    unittest.main()
