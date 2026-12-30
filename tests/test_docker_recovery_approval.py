import tempfile
import unittest
from dataclasses import replace
from datetime import datetime, timezone
from pathlib import Path

from orchestrator.docker_execution_reconciliation import (
    RunningContainerAssessment, RunningContainerRecoveryPlan,
)
from orchestrator.docker_recovery_approval import (
    DockerRecoveryApprovalError,
    SQLiteDockerRecoveryApprovalLedger,
    build_docker_recovery_approval_scope,
)


class DockerRecoveryApprovalLedgerTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.path = Path(self.temp.name) / "approval.sqlite"
        self.now = datetime(2026, 12, 29, 20, 0, tzinfo=timezone.utc)
        self.assessment = RunningContainerAssessment(
            container_id="e" * 64,
            created_at=int(self.now.timestamp()) - 600,
            age_seconds=600,
            state="running",
            task_id="task-approval",
            worker_id="worker-approval",
            lease_generation=2,
            worker_registration_generation=3,
            current_task_generation=3,
            current_worker_generation=4,
            current_worker_state="stale",
            worker_heartbeat_fresh=False,
            reason="task_or_worker_fence_is_expired_or_superseded",
        )
        self.plan = RunningContainerRecoveryPlan(
            daemon_id="daemon-approval", dry_run=True,
            active=(), approval_required=(self.assessment,), rejected=(),
            plan_fingerprint="a" * 64,
            requires_explicit_approval=True, actions=(),
        )
        self.scope = build_docker_recovery_approval_scope(self.plan, self.assessment)

    def tearDown(self):
        self.temp.cleanup()

    def test_exact_target_approval_is_persisted_and_required(self):
        with SQLiteDockerRecoveryApprovalLedger(self.path) as ledger:
            record = ledger.record_decision(
                self.scope, "human-reviewer", True, now=self.now, validity_seconds=300,
            )
            self.assertTrue(record.approved)
            self.assertEqual(record.scope_digest, self.scope.scope_digest)
            current = ledger.require_approved(self.scope, now=self.now)
            self.assertEqual(current.approval_id, record.approval_id)
            self.assertEqual(current.actor_id, "human-reviewer")
            self.assertEqual(current.expires_at, int(self.now.timestamp()) + 300)

    def test_approval_expires_and_cannot_be_reused(self):
        with SQLiteDockerRecoveryApprovalLedger(self.path) as ledger:
            ledger.record_decision(
                self.scope, "human-reviewer", True, now=self.now, validity_seconds=30,
            )
            later = datetime.fromtimestamp(int(self.now.timestamp()) + 30, timezone.utc)
            with self.assertRaises(DockerRecoveryApprovalError):
                ledger.require_approved(self.scope, now=later)

    def test_later_rejection_supersedes_an_earlier_approval(self):
        with SQLiteDockerRecoveryApprovalLedger(self.path) as ledger:
            ledger.record_decision(self.scope, "human-reviewer", True, now=self.now)
            later = datetime.fromtimestamp(int(self.now.timestamp()) + 1, timezone.utc)
            ledger.record_decision(self.scope, "human-reviewer", False, now=later)
            with self.assertRaises(DockerRecoveryApprovalError):
                ledger.require_approved(self.scope, now=later)

    def test_scope_is_bound_to_plan_fingerprint_container_and_generations(self):
        changed_plan = replace(self.plan, plan_fingerprint="b" * 64)
        changed_scope = build_docker_recovery_approval_scope(changed_plan, self.assessment)
        self.assertNotEqual(self.scope.scope_digest, changed_scope.scope_digest)
        forged = replace(self.scope, container_id="f" * 64)
        with SQLiteDockerRecoveryApprovalLedger(self.path) as ledger:
            ledger.record_decision(self.scope, "human-reviewer", True, now=self.now)
            with self.assertRaises(DockerRecoveryApprovalError):
                ledger.require_approved(forged, now=self.now)

    def test_active_or_unlisted_assessment_cannot_be_approved(self):
        active_plan = replace(self.plan, active=(self.assessment,), approval_required=())
        with self.assertRaises(DockerRecoveryApprovalError):
            build_docker_recovery_approval_scope(active_plan, self.assessment)

    def test_approval_events_are_append_only(self):
        with SQLiteDockerRecoveryApprovalLedger(self.path) as ledger:
            ledger.record_decision(self.scope, "human-reviewer", True, now=self.now)
            with self.assertRaises(Exception):
                ledger._db.execute(
                    "UPDATE docker_recovery_approval_events SET approved=0 WHERE approval_id=1"
                )
            ledger._db.rollback()
            with self.assertRaises(Exception):
                ledger._db.execute(
                    "DELETE FROM docker_recovery_approval_events WHERE approval_id=1"
                )
            ledger._db.rollback()



    def test_approval_can_be_consumed_once_and_replay_is_rejected(self):
        with SQLiteDockerRecoveryApprovalLedger(self.path) as ledger:
            approval = ledger.record_decision(
                self.scope, "human-reviewer", True, now=self.now, validity_seconds=300,
            )
            consumed = ledger.consume_approval(
                self.scope, "recovery-worker", now=self.now,
            )
            self.assertEqual(consumed.approval_id, approval.approval_id)
            self.assertEqual(consumed.scope_digest, self.scope.scope_digest)
            self.assertEqual(consumed.actor_id, "recovery-worker")
            with self.assertRaises(DockerRecoveryApprovalError):
                ledger.require_approved(self.scope, now=self.now)
            with self.assertRaises(DockerRecoveryApprovalError):
                ledger.consume_approval(
                    self.scope, "recovery-worker", now=self.now,
                )

    def test_consumption_requires_latest_unexpired_approval(self):
        with SQLiteDockerRecoveryApprovalLedger(self.path) as ledger:
            ledger.record_decision(
                self.scope, "human-reviewer", True, now=self.now, validity_seconds=30,
            )
            expired = datetime.fromtimestamp(int(self.now.timestamp()) + 30, timezone.utc)
            with self.assertRaises(DockerRecoveryApprovalError):
                ledger.consume_approval(self.scope, "recovery-worker", now=expired)

            later = datetime.fromtimestamp(int(self.now.timestamp()) + 1, timezone.utc)
            ledger.record_decision(self.scope, "human-reviewer", False, now=later)
            with self.assertRaises(DockerRecoveryApprovalError):
                ledger.consume_approval(self.scope, "recovery-worker", now=later)

    def test_new_approval_can_be_consumed_after_prior_approval_was_consumed(self):
        with SQLiteDockerRecoveryApprovalLedger(self.path) as ledger:
            first = ledger.record_decision(self.scope, "human-reviewer", True, now=self.now)
            ledger.consume_approval(self.scope, "recovery-worker", now=self.now)
            later = datetime.fromtimestamp(int(self.now.timestamp()) + 1, timezone.utc)
            second = ledger.record_decision(self.scope, "human-reviewer", True, now=later)
            consumed = ledger.consume_approval(self.scope, "recovery-worker", now=later)
            self.assertGreater(second.approval_id, first.approval_id)
            self.assertEqual(consumed.approval_id, second.approval_id)

    def test_consumption_events_are_append_only(self):
        with SQLiteDockerRecoveryApprovalLedger(self.path) as ledger:
            ledger.record_decision(self.scope, "human-reviewer", True, now=self.now)
            ledger.consume_approval(self.scope, "recovery-worker", now=self.now)
            with self.assertRaises(Exception):
                ledger._db.execute(
                    "UPDATE docker_recovery_approval_consumptions SET actor_id='other' WHERE approval_id=1"
                )
            ledger._db.rollback()
            with self.assertRaises(Exception):
                ledger._db.execute(
                    "DELETE FROM docker_recovery_approval_consumptions WHERE approval_id=1"
                )
            ledger._db.rollback()


    def test_two_connections_cannot_consume_the_same_approval_concurrently(self):
        import threading
        from concurrent.futures import ThreadPoolExecutor

        with SQLiteDockerRecoveryApprovalLedger(self.path) as setup_ledger:
            approval = setup_ledger.record_decision(
                self.scope, "human-reviewer", True, now=self.now, validity_seconds=300,
            )
        barrier = threading.Barrier(2)

        def consume(actor):
            with SQLiteDockerRecoveryApprovalLedger(self.path) as ledger:
                barrier.wait(timeout=5)
                try:
                    result = ledger.consume_approval(
                        self.scope, actor, now=self.now,
                    )
                    return ("success", result.approval_id)
                except DockerRecoveryApprovalError:
                    return ("rejected", None)

        with ThreadPoolExecutor(max_workers=2) as pool:
            outcomes = list(pool.map(consume, ("recovery-a", "recovery-b")))

        self.assertEqual(sum(outcome[0] == "success" for outcome in outcomes), 1)
        self.assertEqual(sum(outcome[0] == "rejected" for outcome in outcomes), 1)
        self.assertEqual(
            [value for kind, value in outcomes if kind == "success"],
            [approval.approval_id],
        )
        with SQLiteDockerRecoveryApprovalLedger(self.path) as verify:
            with self.assertRaises(DockerRecoveryApprovalError):
                verify.require_approved(self.scope, now=self.now)

    def test_concurrent_first_open_initializes_schema_once(self):
        import threading
        from concurrent.futures import ThreadPoolExecutor

        barrier = threading.Barrier(2)

        def open_ledger(_):
            barrier.wait(timeout=5)
            with SQLiteDockerRecoveryApprovalLedger(self.path) as ledger:
                return {
                    row["name"] for row in ledger._db.execute(
                        "SELECT name FROM sqlite_master WHERE name NOT LIKE 'sqlite_%'"
                    )
                }

        with ThreadPoolExecutor(max_workers=2) as pool:
            schemas = list(pool.map(open_ledger, (1, 2)))

        required = {
            "docker_recovery_approval_events",
            "docker_recovery_approval_consumptions",
            "docker_recovery_approval_lookup_idx",
            "docker_recovery_approval_no_update",
            "docker_recovery_approval_no_delete",
            "docker_recovery_consumptions_no_update",
            "docker_recovery_consumptions_no_delete",
        }
        self.assertEqual(schemas[0], required)
        self.assertEqual(schemas[1], required)


    def test_startup_rejects_missing_append_only_guard_in_existing_ledger(self):
        with SQLiteDockerRecoveryApprovalLedger(self.path) as ledger:
            ledger.record_decision(self.scope, "human-reviewer", True, now=self.now)
            ledger._db.execute("DROP TRIGGER docker_recovery_approval_no_delete")
            ledger._db.commit()

        with self.assertRaisesRegex(DockerRecoveryApprovalError, "missing schema objects"):
            SQLiteDockerRecoveryApprovalLedger(self.path)

    def test_startup_rejects_existing_ledger_with_all_tables_removed(self):
        with SQLiteDockerRecoveryApprovalLedger(self.path):
            pass
        import sqlite3
        connection = sqlite3.connect(self.path)
        connection.execute("DROP TABLE docker_recovery_approval_consumptions")
        connection.execute("DROP TABLE docker_recovery_approval_events")
        connection.commit()
        connection.close()

        with self.assertRaisesRegex(DockerRecoveryApprovalError, "missing schema objects|no schema"):
            SQLiteDockerRecoveryApprovalLedger(self.path)


    def test_startup_closes_connection_when_existing_schema_is_damaged(self):
        import sqlite3
        from unittest.mock import patch
        connections = []
        real_connect = sqlite3.connect

        def tracked_connect(*args, **kwargs):
            connection = real_connect(*args, **kwargs)
            connections.append(connection)
            return connection

        with SQLiteDockerRecoveryApprovalLedger(self.path) as ledger:
            ledger._db.execute("DROP TRIGGER docker_recovery_approval_no_delete")
            ledger._db.commit()

        with patch("orchestrator.docker_recovery_approval.sqlite3.connect", side_effect=tracked_connect):
            with self.assertRaises(DockerRecoveryApprovalError):
                SQLiteDockerRecoveryApprovalLedger(self.path)

        self.assertEqual(len(connections), 1)
        with self.assertRaises(sqlite3.ProgrammingError):
            connections[0].execute("SELECT 1")


    def test_startup_rejects_same_named_but_weakened_append_only_trigger(self):
        import sqlite3

        with SQLiteDockerRecoveryApprovalLedger(self.path):
            pass
        with sqlite3.connect(self.path) as connection:
            connection.execute("DROP TRIGGER docker_recovery_approval_no_update")
            connection.execute("""
                CREATE TRIGGER docker_recovery_approval_no_update
                BEFORE UPDATE ON docker_recovery_approval_events
                WHEN NEW.approved = OLD.approved
                BEGIN SELECT RAISE(ABORT, 'Docker recovery approval ledger is append-only'); END
            """)

        with self.assertRaisesRegex(DockerRecoveryApprovalError, "incompatible definition"):
            SQLiteDockerRecoveryApprovalLedger(self.path)

    def test_startup_rejects_same_named_but_weakened_table_constraint(self):
        import sqlite3

        with SQLiteDockerRecoveryApprovalLedger(self.path):
            pass
        with sqlite3.connect(self.path) as connection:
            connection.execute("DROP TABLE docker_recovery_approval_events")
            connection.execute("""
                CREATE TABLE docker_recovery_approval_events (
                    approval_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    scope_digest TEXT NOT NULL,
                    daemon_id TEXT NOT NULL,
                    container_id TEXT NOT NULL,
                    task_id TEXT NOT NULL,
                    worker_id TEXT NOT NULL,
                    lease_generation INTEGER NOT NULL,
                    worker_registration_generation INTEGER NOT NULL,
                    plan_fingerprint TEXT NOT NULL,
                    container_state TEXT NOT NULL,
                    action TEXT NOT NULL,
                    actor_id TEXT NOT NULL,
                    approved INTEGER NOT NULL,
                    decided_at INTEGER NOT NULL,
                    expires_at INTEGER NOT NULL
                )
            """)
            connection.execute("""
                CREATE INDEX docker_recovery_approval_lookup_idx
                ON docker_recovery_approval_events(scope_digest,approval_id)
            """)
            connection.execute("""
                CREATE TRIGGER docker_recovery_approval_no_update
                BEFORE UPDATE ON docker_recovery_approval_events
                BEGIN SELECT RAISE(ABORT, 'Docker recovery approval ledger is append-only'); END
            """)
            connection.execute("""
                CREATE TRIGGER docker_recovery_approval_no_delete
                BEFORE DELETE ON docker_recovery_approval_events
                BEGIN SELECT RAISE(ABORT, 'Docker recovery approval ledger is append-only'); END
            """)

        with self.assertRaisesRegex(DockerRecoveryApprovalError, "incompatible definition"):
            SQLiteDockerRecoveryApprovalLedger(self.path)


if __name__ == "__main__":
    unittest.main()
