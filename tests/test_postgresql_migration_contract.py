from pathlib import Path
import tempfile
import unittest

from orchestrator.postgresql_migrations import MigrationError, PostgreSQLMigrationRunner


MIGRATION = (
    Path(__file__).resolve().parents[1]
    / "migrations"
    / "postgresql"
    / "0001_core_persistence.sql"
)


class PostgreSQLMigrationRunnerConnectionTests(unittest.TestCase):
    def test_runner_rejects_autocommit_connections_before_executing_sql(self):
        class AutocommitConnection:
            autocommit = True

            def __init__(self):
                self.closed = False
                self.cursor_requested = False

            def cursor(self):
                self.cursor_requested = True
                raise AssertionError("SQL must not run on an autocommit connection.")

            def rollback(self):
                pass

            def close(self):
                self.closed = True

        connection = AutocommitConnection()
        with tempfile.TemporaryDirectory() as directory:
            Path(directory, "0001_probe.sql").write_text(
                "BEGIN;\\nSELECT 1;\\nCOMMIT;\\n", encoding="utf-8",
            )
            runner = PostgreSQLMigrationRunner(lambda: connection, directory)
            with self.assertRaisesRegex(MigrationError, "autocommit disabled"):
                runner.apply_all()

        self.assertFalse(connection.cursor_requested)
        self.assertTrue(connection.closed)


class PostgreSQLCoreMigrationContractTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.sql = MIGRATION.read_text(encoding="utf-8")
        cls.normalized = " ".join(cls.sql.lower().split())

    def test_migration_is_one_explicit_transaction(self):
        self.assertTrue(self.sql.lstrip().startswith("-- PostgreSQL migration"))
        self.assertIn("\nBEGIN;", self.sql)
        self.assertTrue(self.sql.rstrip().endswith("COMMIT;"))
        self.assertIn("pg_advisory_xact_lock(731904221, 0)", self.normalized)

    def test_migration_ledger_rejects_version_identity_conflict(self):
        self.assertIn("create table if not exists schema_migrations", self.normalized)
        self.assertIn("migration_name <> '0001_core_persistence'", self.normalized)
        self.assertIn("checksum_sha256 char(64) not null", self.normalized)
        self.assertIn("checksum_sha256 ~", self.normalized)
        self.assertNotIn("insert into schema_migrations", self.normalized)

    def test_queue_schema_has_generation_and_lease_invariants(self):
        self.assertIn("lease_generation bigint not null default 0 check (lease_generation >= 0)", self.normalized)
        self.assertIn("attempts integer not null default 0 check (attempts >= 0)", self.normalized)
        self.assertIn("status in ('pending', 'claimed', 'completed', 'blocked')", self.normalized)
        self.assertIn("status = 'claimed' and worker_id is not null and lease_until is not null", self.normalized)
        self.assertIn("where status = 'pending'", self.normalized)
        self.assertIn("where status = 'claimed'", self.normalized)

    def test_event_and_artifact_ledgers_are_database_append_only(self):
        self.assertIn("create trigger queue_events_no_update_or_delete", self.normalized)
        self.assertIn("before update or delete on queue_events", self.normalized)
        self.assertIn("create trigger artifacts_no_update_or_delete", self.normalized)
        self.assertIn("before update or delete on artifacts", self.normalized)
        self.assertIn("task_runs_identity_immutable", self.normalized)
        self.assertIn("before update of spec_json, assignments_json on task_runs", self.normalized)
        self.assertIn("new.spec_json is distinct from old.spec_json", self.normalized)
        self.assertIn("references task_runs(task_id) on delete restrict", self.normalized)
        self.assertIn("unique (task_id, role, kind)", self.normalized)

    def test_migration_does_not_destroy_existing_objects_or_claim_full_conversion(self):
        self.assertNotIn("drop table", self.normalized)
        self.assertNotIn("pending_checksum", self.normalized)
        self.assertIn("spec_json text not null", self.normalized)
        self.assertIn("workflow_json text not null", self.normalized)




LEDGER_MIGRATION = (
    Path(__file__).resolve().parents[1]
    / "migrations"
    / "postgresql"
    / "0004_immutable_schema_migration_ledger.sql"
)


class PostgreSQLMigrationLedgerProtectionTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.sql = LEDGER_MIGRATION.read_text(encoding="utf-8")
        cls.normalized = " ".join(cls.sql.lower().split())

    def test_schema_migration_ledger_rejects_update_delete_and_truncate(self):
        self.assertIn("before update or delete on schema_migrations", self.normalized)
        self.assertIn("before truncate on schema_migrations", self.normalized)
        self.assertIn("execute function reject_append_only_mutation()", self.normalized)
        self.assertIn("version = 3 and migration_name = '0003_github_issue_intake'", self.normalized)



HANDOFF_MIGRATION = (
    Path(__file__).resolve().parents[1]
    / "migrations"
    / "postgresql"
    / "0011_agent_handoff_journal.sql"
)


class PostgreSQLHandoffJournalMigrationTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.sql = HANDOFF_MIGRATION.read_text(encoding="utf-8")
        cls.normalized = " ".join(cls.sql.lower().split())

    def test_handoff_journal_migration_is_ordered_and_transactional(self):
        self.assertTrue(self.sql.lstrip().startswith("-- PostgreSQL migration"))
        self.assertIn("\nbegin;", self.sql.lower())
        self.assertTrue(self.sql.rstrip().endswith("COMMIT;"))
        self.assertIn("version = 10", self.normalized)
        self.assertIn("'0010_token_reservation_dispatch_recovery'", self.normalized)
        self.assertIn("pg_advisory_xact_lock(731904221, 0)", self.normalized)

    def test_handoff_journal_is_hash_chained_and_database_append_only(self):
        self.assertIn("create table agent_handoff_events", self.normalized)
        self.assertIn("idempotency_key varchar(128) not null unique", self.normalized)
        self.assertIn("previous_hash char(64) not null", self.normalized)
        self.assertIn("event_hash char(64) not null unique", self.normalized)
        self.assertIn("create trigger agent_handoff_events_no_update_or_delete", self.normalized)
        self.assertIn("before update or delete on agent_handoff_events", self.normalized)
        self.assertIn("create trigger agent_handoff_events_no_truncate", self.normalized)
        self.assertIn("before truncate on agent_handoff_events", self.normalized)
        self.assertIn("execute function reject_append_only_mutation()", self.normalized)



SANDBOX_REQUEST_MIGRATION = (
    Path(__file__).resolve().parents[1]
    / "migrations"
    / "postgresql"
    / "0015_durable_sandbox_execution_requests.sql"
)


class PostgreSQLSandboxExecutionRequestMigrationTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.sql = SANDBOX_REQUEST_MIGRATION.read_text(encoding="utf-8")
        cls.normalized = " ".join(cls.sql.lower().split())

    def test_migration_is_ordered_transactional_and_serialized(self):
        self.assertTrue(self.sql.lstrip().startswith("-- PostgreSQL migration 0015"))
        self.assertIn("\nbegin;", self.sql.lower())
        self.assertTrue(self.sql.rstrip().endswith("COMMIT;"))
        self.assertIn("pg_advisory_xact_lock(731904221, 0)", self.normalized)
        self.assertIn(
            "version = 14 and migration_name = '0014_global_worker_process_slot_registry'",
            self.normalized,
        )

    def test_request_revisions_and_events_are_durable_and_immutable(self):
        self.assertIn("create table sandbox_execution_requests", self.normalized)
        self.assertIn("primary key (request_id, revision)", self.normalized)
        self.assertIn("request_digest char(64)", self.normalized)
        self.assertIn("create table sandbox_execution_request_events", self.normalized)
        self.assertIn("before update or delete on sandbox_execution_request_events", self.normalized)
        self.assertIn("before truncate on sandbox_execution_request_events", self.normalized)
        self.assertIn("before delete on sandbox_execution_requests", self.normalized)
        self.assertIn("before truncate on sandbox_execution_requests", self.normalized)

    def test_execution_requires_latest_exact_human_approval(self):
        self.assertIn("protect_sandbox_request_revision", self.normalized)
        self.assertIn("a.stage = 'sandbox_execution'", self.normalized)
        self.assertIn("a.approved = true", self.normalized)
        self.assertIn("a.scope_digest = new.scope_digest::text", self.normalized)
        self.assertIn("select max(latest.approval_id)", self.normalized)
        self.assertIn("illegal sandbox request state transition", self.normalized)
        self.assertIn("pg_advisory_xact_lock(731904221, hashtext(new.task_id))", self.normalized)

    def test_migration_does_not_change_queue_or_create_docker_authority(self):
        self.assertNotIn("alter table queued_tasks", self.normalized)
        self.assertNotIn("docker.sock", self.normalized)
        self.assertNotIn("create extension", self.normalized)
        self.assertNotIn("drop table", self.normalized)


if __name__ == "__main__":
    unittest.main()


GLOBAL_PROCESS_SLOT_MIGRATION = (
    Path(__file__).resolve().parents[1]
    / "migrations"
    / "postgresql"
    / "0014_global_worker_process_slot_registry.sql"
)


class PostgreSQLGlobalProcessSlotMigrationContractTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.sql = GLOBAL_PROCESS_SLOT_MIGRATION.read_text(encoding="utf-8")
        cls.normalized = " ".join(cls.sql.lower().split())

    def test_migration_is_ordered_transactional_and_serialized(self):
        self.assertTrue(self.sql.lstrip().startswith("-- PostgreSQL migration 0014"))
        self.assertIn("\nbegin;", self.sql.lower())
        self.assertTrue(self.sql.rstrip().endswith("COMMIT;"))
        self.assertIn("pg_advisory_xact_lock(731904221, 0)", self.normalized)
        self.assertIn(
            "version = 13 and migration_name = '0013_release_dispatch_reservation_on_confirmed_not_sent'",
            self.normalized,
        )

    def test_process_slot_schema_has_scope_identity_generation_and_expiry(self):
        self.assertIn("create table worker_process_slot_reservations", self.normalized)
        self.assertIn("primary key (scope_id, worker_id)", self.normalized)
        self.assertIn("reservation_id uuid not null unique", self.normalized)
        self.assertIn("capacity integer not null check (capacity between 1 and 256)", self.normalized)
        self.assertIn("generation bigint not null check (generation > 0)", self.normalized)
        self.assertIn("status in ('active', 'released')", self.normalized)
        self.assertIn("expires_at timestamptz not null", self.normalized)
        self.assertIn("where status = 'active'", self.normalized)

    def test_migration_does_not_change_task_leases_or_store_credentials(self):
        self.assertNotIn("alter table queued_tasks", self.normalized)
        self.assertNotIn("create extension", self.normalized)
        self.assertNotIn("password", self.normalized)
        self.assertNotIn("api_key", self.normalized)
        self.assertNotIn("drop table", self.normalized)
        self.assertNotIn("insert into schema_migrations", self.normalized)
