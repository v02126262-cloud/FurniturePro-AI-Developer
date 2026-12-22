from pathlib import Path
import unittest


MIGRATION = (
    Path(__file__).resolve().parents[1]
    / "migrations"
    / "postgresql"
    / "0011_durable_remediation_cycles.sql"
)


class PostgreSQLRemediationMigrationContractTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.sql = MIGRATION.read_text(encoding="utf-8")
        cls.normalized = " ".join(cls.sql.lower().split())

    def test_migration_is_ordered_and_transactional(self):
        self.assertTrue(self.sql.lstrip().startswith("-- PostgreSQL migration 0011"))
        self.assertIn("\nBEGIN;", self.sql)
        self.assertTrue(self.sql.rstrip().endswith("COMMIT;"))
        self.assertIn("pg_advisory_xact_lock(731904221, 0)", self.normalized)
        self.assertIn("version = 10", self.normalized)
        self.assertIn("0010_token_reservation_dispatch_recovery", self.normalized)
        self.assertIn("approval_events_remediation_intake_lock", self.normalized)
        self.assertIn("hashtextextended('remediation-intake:' || new.task_id, 731904221)", self.normalized)

    def test_cycle_revision_and_snapshot_events_are_database_guarded(self):
        self.assertIn("new.revision <> old.revision + 1", self.normalized)
        self.assertIn("cycle_json = new.payload_json", self.normalized)
        self.assertIn("new.payload_json", self.normalized)
        self.assertIn("unique(parent_task_id, revision)", self.normalized)
        self.assertIn("remediation_cycle_event_snapshot_guard", self.normalized)

    def test_attempts_and_dispatch_evidence_are_append_only(self):
        self.assertIn("remediation_attempt_index_no_update_or_delete", self.normalized)
        self.assertIn("remediation_dispatches_no_update_or_delete", self.normalized)
        self.assertIn("remediation_dispatch_events_no_update_or_delete", self.normalized)
        self.assertIn("guard_remediation_dispatch_event", self.normalized)
        self.assertIn("references remediation_attempt_index(remediation_id, parent_task_id, attempt)", self.normalized)
        self.assertIn("references approval_events(approval_id)", self.normalized)

    def test_migration_does_not_mutate_existing_queue_or_approval_ledgers(self):
        self.assertNotIn("drop table", self.normalized)
        self.assertNotIn("truncate", self.normalized)
        self.assertNotIn("delete from approval_events", self.normalized)
        self.assertNotIn("delete from queued_tasks", self.normalized)


if __name__ == "__main__":
    unittest.main()
