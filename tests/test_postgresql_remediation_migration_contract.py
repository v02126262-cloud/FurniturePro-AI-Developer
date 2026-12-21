from pathlib import Path
import unittest


REMEDIATION_MIGRATION = (
    Path(__file__).resolve().parents[1]
    / "migrations"
    / "postgresql"
    / "0012_durable_remediation_cycles.sql"
)


class PostgreSQLRemediationCycleMigrationTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.sql = REMEDIATION_MIGRATION.read_text(encoding="utf-8")
        cls.normalized = " ".join(cls.sql.lower().split())

    def test_remediation_migration_is_ordered_and_transactional(self):
        self.assertTrue(self.sql.lstrip().startswith("-- PostgreSQL migration"))
        self.assertIn("\nbegin;", self.sql.lower())
        self.assertTrue(self.sql.rstrip().endswith("COMMIT;"))
        self.assertIn("version = 11", self.normalized)
        self.assertIn("'0011_agent_handoff_journal'", self.normalized)
        self.assertIn("pg_advisory_xact_lock(731904221, 0)", self.normalized)

    def test_remediation_history_and_dispatch_receipts_are_immutable(self):
        for table in (
            "remediation_cycle_events",
            "remediation_attempt_index",
            "remediation_dispatches",
            "remediation_dispatch_events",
        ):
            self.assertIn(f"create table {table}", self.normalized)
            self.assertIn(f"before update or delete on {table}", self.normalized)
            self.assertIn(f"before truncate on {table}", self.normalized)
        self.assertIn("unique(parent_task_id, revision)", self.normalized)
        self.assertIn("unique(parent_task_id, attempt)", self.normalized)
        self.assertIn("references approval_events(approval_id)", self.normalized)

    def test_cycle_revisions_and_dispatch_receipts_are_bound_to_snapshots(self):
        self.assertIn("new.revision <> old.revision + 1", self.normalized)
        self.assertIn("cycle_json = new.payload_json", self.normalized)
        self.assertIn("new.task_digest", self.normalized)
        self.assertIn("new.approval_id", self.normalized)
        self.assertIn("execute function guard_remediation_dispatch_event_receipt()", self.normalized)
