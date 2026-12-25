from pathlib import Path
import unittest


MIGRATION = (
    Path(__file__).resolve().parents[1]
    / "migrations"
    / "postgresql"
    / "0013_docker_recovery_journal.sql"
)


class PostgreSQLDockerRecoveryMigrationTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.sql = MIGRATION.read_text(encoding="utf-8")
        cls.normalized = " ".join(cls.sql.lower().split())

    def test_recovery_migration_is_ordered_and_transactional(self):
        self.assertTrue(self.sql.lstrip().startswith("-- PostgreSQL migration"))
        self.assertIn("\nbegin;", self.sql.lower())
        self.assertTrue(self.sql.rstrip().endswith("COMMIT;"))
        self.assertIn("version = 12", self.normalized)
        self.assertIn("'0012_durable_remediation_cycles'", self.normalized)
        self.assertIn("pg_advisory_xact_lock(731904221, 0)", self.normalized)

    def test_recovery_events_are_append_only_and_generation_bound(self):
        self.assertIn("create table docker_recovery_executions", self.normalized)
        self.assertIn("create table docker_recovery_events", self.normalized)
        self.assertIn("create trigger docker_recovery_events_no_update_or_delete", self.normalized)
        self.assertIn("before update or delete on docker_recovery_events", self.normalized)
        self.assertIn("create trigger docker_recovery_events_no_truncate", self.normalized)
        self.assertIn("before truncate on docker_recovery_events", self.normalized)
        self.assertIn("new.generation <> old.generation + 1", self.normalized)
        self.assertIn("clock_timestamp()", self.normalized)
        self.assertIn("new.updated_at := database_now", self.normalized)
        self.assertIn("new.occurred_at := database_now", self.normalized)
        self.assertIn("new.lease_until < database_now + 30", self.normalized)
        self.assertIn("new.lease_until > database_now + 3600", self.normalized)
        self.assertIn("database_now < old.updated_at", self.normalized)
        self.assertNotIn("old.lease_until > new.updated_at", self.normalized)
        self.assertNotIn("current_execution.lease_until > new.occurred_at", self.normalized)
        self.assertIn("execute function guard_docker_recovery_event_claim()", self.normalized)

    def test_recovery_state_cannot_be_deleted_or_truncated(self):
        self.assertIn("create trigger docker_recovery_executions_no_delete", self.normalized)
        self.assertIn("before delete on docker_recovery_executions", self.normalized)
        self.assertIn("create trigger docker_recovery_executions_no_truncate", self.normalized)
        self.assertIn("before truncate on docker_recovery_executions", self.normalized)
        self.assertIn("new.generation <> 1", self.normalized)
