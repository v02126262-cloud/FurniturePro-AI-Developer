from pathlib import Path
import unittest


MIGRATION = (
    Path(__file__).resolve().parents[1]
    / "migrations"
    / "postgresql"
    / "0016_durable_provider_attempt_state.sql"
)


class PostgreSQLProviderAttemptStateMigrationTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.sql = MIGRATION.read_text(encoding="utf-8")
        cls.normalized = " ".join(cls.sql.lower().split())

    def test_migration_is_ordered_transactional_and_serialized(self):
        self.assertTrue(self.sql.lstrip().startswith("-- PostgreSQL migration 0016"))
        self.assertIn("\nbegin;", self.sql.lower())
        self.assertTrue(self.sql.rstrip().endswith("COMMIT;"))
        self.assertIn("pg_advisory_xact_lock(731904221, 0)", self.normalized)
        self.assertIn(
            "version = 15 and migration_name = '0015_durable_sandbox_execution_requests'",
            self.normalized,
        )
        self.assertIn("migration 0016 identity mismatch", self.normalized)

    def test_state_projection_binds_fenced_request_and_quota_identity(self):
        self.assertIn("create table provider_attempt_states", self.normalized)
        self.assertIn("attempt_id varchar(64) primary key", self.normalized)
        self.assertIn("references queued_tasks(task_id) on delete restrict", self.normalized)
        self.assertIn("lease_generation bigint not null check (lease_generation > 0)", self.normalized)
        self.assertIn("request_digest char(64)", self.normalized)
        self.assertIn("phase text check (phase is null or length(btrim(phase)) > 0)", self.normalized)
        self.assertIn("token_reservation_id varchar(64) unique", self.normalized)
        self.assertIn("reserved_tokens bigint check (reserved_tokens is null or reserved_tokens > 0)", self.normalized)
        self.assertIn("daily_request_count bigint not null check (daily_request_count > 0)", self.normalized)
        self.assertIn("(token_reservation_id is null) = (reserved_tokens is null)", self.normalized)
        self.assertIn("where state in ('prepared','dispatch_intent')", self.normalized)
        self.assertIn("provider_token_reservation_active_attempt_once_idx", self.normalized)
        self.assertIn("provider_token_reservations.attempt_id is missing", self.normalized)
        self.assertIn("information_schema.columns", self.normalized)

    def test_terminal_state_is_immutable_and_transitions_are_fenced(self):
        self.assertIn("create function validate_provider_attempt_state_insert()", self.normalized)
        self.assertIn("new.state <> 'prepared'", self.normalized)
        self.assertIn("before insert on provider_attempt_states", self.normalized)
        self.assertIn("create function protect_provider_attempt_state()", self.normalized)
        self.assertIn("old.state = 'prepared' and new.state in ('dispatch_intent','not_sent')", self.normalized)
        self.assertIn("old.state = 'dispatch_intent' and new.state in ('success','failure','unknown')", self.normalized)
        self.assertIn("terminal provider attempt state is immutable", self.normalized)
        self.assertIn("terminal provider attempt state requires an outcome digest", self.normalized)
        self.assertIn("before update on provider_attempt_states", self.normalized)

    def test_state_events_are_append_only_and_unique_per_transition(self):
        self.assertIn("create table provider_attempt_state_events", self.normalized)
        self.assertIn("unique (attempt_id, event_type)", self.normalized)
        self.assertIn("create function validate_provider_attempt_state_event()", self.normalized)
        self.assertIn("current_attempt.state is distinct from new.event_type", self.normalized)
        self.assertIn("new.event_digest is distinct from expected_digest", self.normalized)
        self.assertIn("before insert on provider_attempt_state_events", self.normalized)
        self.assertIn("before update or delete on provider_attempt_state_events", self.normalized)
        self.assertIn("before truncate on provider_attempt_state_events", self.normalized)
        self.assertIn("before delete on provider_attempt_states", self.normalized)
        self.assertIn("before truncate on provider_attempt_states", self.normalized)

    def test_migration_preserves_existing_append_only_provider_journals(self):
        self.assertNotIn("drop table", self.normalized)
        self.assertNotIn("update provider_request_events", self.normalized)
        self.assertNotIn("delete from provider_request_events", self.normalized)
        self.assertNotIn("update provider_token_reservation_events", self.normalized)
        self.assertNotIn("delete from provider_token_reservation_events", self.normalized)


if __name__ == "__main__":
    unittest.main()
