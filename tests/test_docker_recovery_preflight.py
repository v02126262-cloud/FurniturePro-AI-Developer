import tempfile
import unittest
from dataclasses import replace
from unittest.mock import patch
from datetime import datetime, timedelta, timezone
from pathlib import Path

from orchestrator.docker_execution_reconciliation import (
    RunningContainerAssessment,
    RunningContainerRecoveryPlan,
)
from orchestrator.docker_recovery_approval import (
    DockerRecoveryApprovalError,
    SQLiteDockerRecoveryApprovalLedger,
    build_docker_recovery_approval_scope,
)
from orchestrator.docker_recovery_preflight import (
    DockerRecoveryPreflightError,
    consume_docker_recovery_preflight,
)
from orchestrator.docker_recovery_preflight_audit import (
    DockerRecoveryPreflightAuditError,
    SQLiteDockerRecoveryPreflightAuditJournal,
    run_audited_docker_recovery_preflight,
)
from orchestrator.task_queue import SQLiteTaskQueue
from orchestrator.worker_fleet import SQLiteWorkerFleet


TASK = {
    "task": "Review a bounded Docker recovery candidate",
    "project": "AI Developer",
    "allowed_paths": ["orchestrator/recovery.py"],
}


class FakeReadOnlyDockerProbe:
    def __init__(self, daemon_id, inspection):
        self.daemon_id = daemon_id
        self.inspection = inspection
        self.calls = []

    def daemon_info(self):
        self.calls.append(("daemon_info",))
        return {"ID": self.daemon_id}

    def inspect_container(self, container_id):
        self.calls.append(("inspect_container", container_id))
        return dict(self.inspection)


class DockerRecoveryFinalPreflightTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.path = Path(self.temp.name) / "shared.sqlite"
        self.queue = SQLiteTaskQueue(self.path)
        self.fleet = SQLiteWorkerFleet(self.path, stale_after_seconds=90)
        self.ledger = SQLiteDockerRecoveryApprovalLedger(
            Path(self.temp.name) / "approvals.sqlite"
        )
        self.now = datetime.now(timezone.utc)
        self.worker_id = "worker-preflight"
        self.registration = self.fleet.register(self.worker_id, now=self.now)
        self.task_id = "task-preflight"
        self.queue.enqueue(self.task_id, TASK, now=self.now)
        first = self.queue.claim_next_fenced(
            self.worker_id, now=self.now, worker_registration=self.registration,
            worker_stale_after_seconds=90,
        )
        self.queue.block_claim(
            first, now=self.now, worker_registration=self.registration,
            worker_stale_after_seconds=90,
        )
        self.queue.requeue(self.task_id, "operator", now=self.now)
        self.current_claim = self.queue.claim_next_fenced(
            self.worker_id, now=self.now, worker_registration=self.registration,
            worker_stale_after_seconds=90,
        )
        self.old_lease_generation = first.lease_generation
        self.container_id = "f" * 64
        self.created_at = int(self.now.timestamp()) - 600
        self.assessment = RunningContainerAssessment(
            container_id=self.container_id,
            created_at=self.created_at,
            age_seconds=600,
            state="running",
            task_id=self.task_id,
            worker_id=self.worker_id,
            lease_generation=self.old_lease_generation,
            worker_registration_generation=self.registration.generation,
            current_task_generation=self.current_claim.lease_generation,
            current_worker_generation=self.registration.generation,
            current_worker_state="active",
            worker_heartbeat_fresh=True,
            reason="container_generation_is_no_longer_the_current_task_claim",
        )
        self.plan = RunningContainerRecoveryPlan(
            daemon_id="daemon-preflight", dry_run=True,
            active=(), approval_required=(self.assessment,), rejected=(),
            plan_fingerprint="b" * 64,
            requires_explicit_approval=True, actions=(),
        )
        self.scope = build_docker_recovery_approval_scope(self.plan, self.assessment)
        self.ledger.record_decision(
            self.scope, "human-reviewer", True, now=self.now, validity_seconds=300,
        )
        self.probe = FakeReadOnlyDockerProbe("daemon-preflight", self.inspection())

    def tearDown(self):
        self.ledger.close()
        self.queue.close()
        self.fleet.close()
        self.temp.cleanup()

    def labels(self):
        return {
            "com.furniturepro.ai-developer.managed": "true",
            "com.furniturepro.ai-developer.namespace": "worker-sandbox-v1",
            "com.furniturepro.ai-developer.execution-id": self.task_id,
            "com.furniturepro.ai-developer.task-id": self.task_id,
            "com.furniturepro.ai-developer.worker-id": self.worker_id,
            "com.furniturepro.ai-developer.lease-generation": str(self.old_lease_generation),
            "com.furniturepro.ai-developer.worker-registration-generation": str(self.registration.generation),
        }

    def inspection(self):
        return {
            "Id": self.container_id,
            "Created": datetime.fromtimestamp(self.created_at, timezone.utc).isoformat(),
            "State": {"Status": "running"},
            "Config": {"Labels": self.labels()},
        }

    def preflight(self, *, probe=None, now=None, plan=None, assessment=None):
        return consume_docker_recovery_preflight(
            plan or self.plan, assessment or self.assessment, self.queue, probe or self.probe, self.ledger,
            actor_id="recovery-operator", now=now or self.now,
            worker_stale_after_seconds=90,
        )

    def assert_approval_unconsumed(self):
        self.ledger.require_approved(self.scope, now=self.now)

    def test_exact_live_evidence_consumes_one_approval_without_docker_mutation(self):
        result = self.preflight()
        self.assertEqual(result.container_id, self.container_id)
        self.assertEqual(result.task_id, self.task_id)
        self.assertEqual(result.lease_generation, self.old_lease_generation)
        self.assertEqual(result.current_task_generation, self.current_claim.lease_generation)
        self.assertTrue(result.read_only)
        self.assertEqual(result.docker_actions, ())
        self.assertEqual([call[0] for call in self.probe.calls], ["daemon_info", "inspect_container"])
        with self.assertRaises(DockerRecoveryApprovalError):
            self.ledger.require_approved(self.scope, now=self.now)

    def test_daemon_substitution_fails_before_approval_consumption(self):
        probe = FakeReadOnlyDockerProbe("different-daemon", self.inspection())
        with self.assertRaises(DockerRecoveryPreflightError):
            self.preflight(probe=probe)
        self.assert_approval_unconsumed()

    def test_malformed_unhashable_container_state_fails_closed_before_approval_consumption(self):
        changed = self.inspection()
        changed["State"] = {"Status": ["running"]}
        probe = FakeReadOnlyDockerProbe("daemon-preflight", changed)
        with self.assertRaisesRegex(DockerRecoveryPreflightError, "approved live state"):
            self.preflight(probe=probe)
        self.assert_approval_unconsumed()

    def test_container_state_or_creation_drift_fails_closed(self):
        changed = self.inspection()
        changed["State"] = {"Status": "paused"}
        with self.assertRaises(DockerRecoveryPreflightError):
            self.preflight(probe=FakeReadOnlyDockerProbe("daemon-preflight", changed))
        self.assert_approval_unconsumed()

        changed = self.inspection()
        changed["Created"] = datetime.fromtimestamp(self.created_at - 10, timezone.utc).isoformat()
        with self.assertRaises(DockerRecoveryPreflightError):
            self.preflight(probe=FakeReadOnlyDockerProbe("daemon-preflight", changed))
        self.assert_approval_unconsumed()

    def test_label_or_full_container_id_drift_fails_closed(self):
        changed = self.inspection()
        changed["Config"]["Labels"]["com.furniturepro.ai-developer.lease-generation"] = "999"
        with self.assertRaises(DockerRecoveryPreflightError):
            self.preflight(probe=FakeReadOnlyDockerProbe("daemon-preflight", changed))
        self.assert_approval_unconsumed()

        changed = self.inspection()
        changed["Id"] = "a" * 64
        with self.assertRaises(DockerRecoveryPreflightError):
            self.preflight(probe=FakeReadOnlyDockerProbe("daemon-preflight", changed))
        self.assert_approval_unconsumed()

    def test_task_generation_drift_after_plan_fails_closed(self):
        self.queue.block_claim(
            self.current_claim, now=self.now, worker_registration=self.registration,
            worker_stale_after_seconds=90,
        )
        self.queue.requeue(self.task_id, "operator", now=self.now)
        self.queue.claim_next_fenced(
            self.worker_id, now=self.now, worker_registration=self.registration,
            worker_stale_after_seconds=90,
        )
        with self.assertRaises(DockerRecoveryPreflightError):
            self.preflight()
        self.assert_approval_unconsumed()

    def test_live_lease_renewal_invalidates_old_recovery_approval(self):
        expired = (self.now - timedelta(seconds=1)).isoformat()
        self.queue._connection.execute(
            "UPDATE queued_tasks SET lease_until=? WHERE task_id=?",
            (expired, self.task_id),
        )
        self.queue._connection.commit()
        same_generation_assessment = RunningContainerAssessment(
            container_id=self.container_id,
            created_at=self.created_at,
            age_seconds=600,
            state="running",
            task_id=self.task_id,
            worker_id=self.worker_id,
            lease_generation=self.current_claim.lease_generation,
            worker_registration_generation=self.registration.generation,
            current_task_generation=self.current_claim.lease_generation,
            current_worker_generation=self.registration.generation,
            current_worker_state="active",
            worker_heartbeat_fresh=True,
            reason="task_or_worker_fence_is_expired_or_superseded",
        )
        same_generation_plan = RunningContainerRecoveryPlan(
            daemon_id="daemon-preflight", dry_run=True,
            active=(), approval_required=(same_generation_assessment,), rejected=(),
            plan_fingerprint="c" * 64,
            requires_explicit_approval=True, actions=(),
        )
        scope = build_docker_recovery_approval_scope(same_generation_plan, same_generation_assessment)
        self.ledger.record_decision(
            scope, "human-reviewer", True, now=self.now, validity_seconds=300,
        )
        future = (self.now + timedelta(minutes=5)).isoformat()
        self.queue._connection.execute(
            "UPDATE queued_tasks SET lease_until=? WHERE task_id=?",
            (future, self.task_id),
        )
        self.queue._connection.commit()
        exact_generation_inspection = self.inspection()
        exact_generation_inspection["Config"]["Labels"]["com.furniturepro.ai-developer.lease-generation"] = str(
            self.current_claim.lease_generation
        )
        with self.assertRaises(DockerRecoveryPreflightError):
            self.preflight(
                plan=same_generation_plan, assessment=same_generation_assessment,
                probe=FakeReadOnlyDockerProbe("daemon-preflight", exact_generation_inspection),
            )
        self.ledger.require_approved(scope, now=self.now)

    def test_missing_approval_does_not_create_preflight_result(self):
        self.ledger.record_decision(
            self.scope, "human-reviewer", False, now=self.now,
        )
        with self.assertRaises(DockerRecoveryPreflightError):
            self.preflight()
        self.assertEqual(self.probe.calls, [("daemon_info",), ("inspect_container", self.container_id)])



    def test_audited_preflight_persists_success_and_is_idempotent(self):
        attempt_id = "1" * 32
        with SQLiteDockerRecoveryPreflightAuditJournal(
            Path(self.temp.name) / "preflight-audit.sqlite"
        ) as journal:
            result, event = run_audited_docker_recovery_preflight(
                self.plan, self.assessment, self.queue, self.probe, self.ledger,
                journal, actor_id="recovery-operator", attempt_id=attempt_id,
                now=self.now, worker_stale_after_seconds=90,
            )
            self.assertEqual(event.outcome, "success")
            self.assertIsNone(event.reason)
            self.assertEqual(event.scope_digest, self.scope.scope_digest)
            self.assertEqual(journal.get(attempt_id), event)
            replay = journal.record(
                attempt_id=attempt_id, plan=self.plan, assessment=self.assessment,
                outcome="success", now=self.now, result=result,
            )
            self.assertEqual(replay.event_id, event.event_id)
            with self.assertRaises(DockerRecoveryPreflightAuditError):
                journal.record(
                    attempt_id=attempt_id, plan=self.plan, assessment=self.assessment,
                    outcome="rejected", now=self.now, reason="different outcome",
                )

    def test_successful_preflight_audit_failure_requires_fresh_approval(self):
        import sqlite3

        db_path = Path(self.temp.name) / "preflight-audit-failed-write.sqlite"
        attempt_id = "d" * 32
        with SQLiteDockerRecoveryPreflightAuditJournal(db_path) as journal:
            journal._db.execute("""
                CREATE TRIGGER reject_success_audit_insert
                BEFORE INSERT ON docker_recovery_preflight_events
                BEGIN SELECT RAISE(ABORT, 'injected success audit failure'); END;
            """)
            journal._db.commit()

            with self.assertRaises(DockerRecoveryPreflightAuditError):
                run_audited_docker_recovery_preflight(
                    self.plan, self.assessment, self.queue, self.probe, self.ledger,
                    journal, actor_id="recovery-operator", attempt_id=attempt_id,
                    now=self.now, worker_stale_after_seconds=90,
                )

            self.assertTrue(self.probe.calls)
            with self.assertRaises(DockerRecoveryApprovalError):
                self.ledger.require_approved(self.scope, now=self.now)
            self.assertIsNone(journal.get(attempt_id))
            reservation = journal._db.execute(
                "SELECT state,completed_event_id FROM docker_recovery_preflight_attempts WHERE attempt_id=?",
                (attempt_id,),
            ).fetchone()
            self.assertEqual(reservation["state"], "in_progress")
            self.assertIsNone(reservation["completed_event_id"])

    def test_audited_preflight_persists_rejection_without_consuming_approval(self):
        attempt_id = "2" * 32
        changed_probe = FakeReadOnlyDockerProbe("substituted-daemon", self.inspection())
        with SQLiteDockerRecoveryPreflightAuditJournal(
            Path(self.temp.name) / "preflight-audit.sqlite"
        ) as journal:
            with self.assertRaises(DockerRecoveryPreflightError):
                run_audited_docker_recovery_preflight(
                    self.plan, self.assessment, self.queue, changed_probe, self.ledger,
                    journal, actor_id="recovery-operator", attempt_id=attempt_id,
                    now=self.now, worker_stale_after_seconds=90,
                )
            event = journal.get(attempt_id)
            self.assertEqual(event.outcome, "rejected")
            self.assertIn("daemon identity changed", event.reason)
            self.assertEqual(event.scope_digest, self.scope.scope_digest)
            self.assert_approval_unconsumed()

    def test_rejected_preflight_audit_failure_does_not_consume_approval(self):
        db_path = Path(self.temp.name) / "preflight-audit-rejected-write.sqlite"
        attempt_id = "e" * 32
        changed_probe = FakeReadOnlyDockerProbe("substituted-daemon", self.inspection())
        with SQLiteDockerRecoveryPreflightAuditJournal(db_path) as journal:
            journal._db.execute("""
                CREATE TRIGGER reject_rejection_audit_insert
                BEFORE INSERT ON docker_recovery_preflight_events
                BEGIN SELECT RAISE(ABORT, 'injected rejection audit failure'); END;
            """)
            journal._db.commit()

            with self.assertRaises(DockerRecoveryPreflightAuditError):
                run_audited_docker_recovery_preflight(
                    self.plan, self.assessment, self.queue, changed_probe, self.ledger,
                    journal, actor_id="recovery-operator", attempt_id=attempt_id,
                    now=self.now, worker_stale_after_seconds=90,
                )

            self.assertTrue(changed_probe.calls)
            self.assert_approval_unconsumed()
            self.assertIsNone(journal.get(attempt_id))
            reservation = journal._db.execute(
                "SELECT state,completed_event_id FROM docker_recovery_preflight_attempts WHERE attempt_id=?",
                (attempt_id,),
            ).fetchone()
            self.assertEqual(reservation["state"], "in_progress")
            self.assertIsNone(reservation["completed_event_id"])

    def test_preflight_audit_events_are_append_only(self):
        attempt_id = "3" * 32
        with SQLiteDockerRecoveryPreflightAuditJournal(
            Path(self.temp.name) / "preflight-audit.sqlite"
        ) as journal:
            _, event = run_audited_docker_recovery_preflight(
                self.plan, self.assessment, self.queue, self.probe, self.ledger,
                journal, actor_id="recovery-operator", attempt_id=attempt_id,
                now=self.now, worker_stale_after_seconds=90,
            )
            with self.assertRaises(Exception):
                journal._db.execute(
                    "UPDATE docker_recovery_preflight_events SET outcome='rejected' WHERE event_id=?",
                    (event.event_id,),
                )
            journal._db.rollback()
            with self.assertRaises(Exception):
                journal._db.execute(
                    "DELETE FROM docker_recovery_preflight_events WHERE event_id=?",
                    (event.event_id,),
                )
            journal._db.rollback()

    def test_audited_preflight_rejects_reused_attempt_before_probe_or_approval(self):
        attempt_id = "4" * 32
        with SQLiteDockerRecoveryPreflightAuditJournal(
            Path(self.temp.name) / "preflight-audit.sqlite"
        ) as journal:
            journal.record(
                attempt_id=attempt_id, plan=self.plan, assessment=self.assessment,
                outcome="rejected", now=self.now, reason="previous attempt rejected",
            )
            with self.assertRaises(DockerRecoveryPreflightAuditError):
                run_audited_docker_recovery_preflight(
                    self.plan, self.assessment, self.queue, self.probe, self.ledger,
                    journal, actor_id="recovery-operator", attempt_id=attempt_id,
                    now=self.now, worker_stale_after_seconds=90,
                )
            self.assertEqual(self.probe.calls, [])
            self.assert_approval_unconsumed()
            self.assertEqual(journal.get(attempt_id).reason, "previous attempt rejected")

    def test_journal_read_fails_closed_on_corrupt_payload_digest_or_columns(self):
        import sqlite3

        cases = (
            ("event_json", "{not-json"),
            ("evidence_digest", "0" * 64),
            ("outcome", "success"),
            ("recorded_at", int(self.now.timestamp()) + 1),
        )
        for offset, (column, replacement) in enumerate(cases, start=5):
            with self.subTest(column=column):
                db_path = Path(self.temp.name) / f"preflight-audit-tamper-{column}.sqlite"
                attempt_id = str(offset) * 32
                with SQLiteDockerRecoveryPreflightAuditJournal(db_path) as journal:
                    journal.record(
                        attempt_id=attempt_id, plan=self.plan, assessment=self.assessment,
                        outcome="rejected", now=self.now, reason="test rejection",
                    )
                connection = sqlite3.connect(db_path)
                connection.executescript("""
                    DROP TRIGGER docker_recovery_preflight_no_update;
                    DROP TRIGGER docker_recovery_preflight_no_delete;
                """)
                connection.execute(
                    f"UPDATE docker_recovery_preflight_events SET {column}=? WHERE attempt_id=?",
                    (replacement, attempt_id),
                )
                connection.commit()
                connection.close()
                with self.assertRaises(DockerRecoveryPreflightAuditError):
                    SQLiteDockerRecoveryPreflightAuditJournal(db_path)

    def test_journal_rejects_malformed_typed_payload_even_with_matching_digest(self):
        import hashlib
        import json
        import sqlite3

        db_path = Path(self.temp.name) / "preflight-audit-malformed-types.sqlite"
        attempt_id = "f" * 32
        with SQLiteDockerRecoveryPreflightAuditJournal(db_path) as journal:
            journal.record(
                attempt_id=attempt_id, plan=self.plan, assessment=self.assessment,
                outcome="rejected", now=self.now, reason="typed payload test",
            )

        connection = sqlite3.connect(db_path)
        connection.execute("DROP TRIGGER docker_recovery_preflight_no_update")
        connection.execute("DROP TRIGGER docker_recovery_preflight_no_delete")
        row = connection.execute(
            "SELECT event_json FROM docker_recovery_preflight_events WHERE attempt_id=?",
            (attempt_id,),
        ).fetchone()
        payload = json.loads(row[0])
        payload["lease_generation"] = True
        encoded = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
        digest = hashlib.sha256(encoded.encode("utf-8")).hexdigest()
        connection.execute(
            "UPDATE docker_recovery_preflight_events SET event_json=?, evidence_digest=? "
            "WHERE attempt_id=?",
            (encoded, digest, attempt_id),
        )
        connection.commit()
        connection.close()

        with self.assertRaises(DockerRecoveryPreflightAuditError):
            SQLiteDockerRecoveryPreflightAuditJournal(db_path)

    def test_journal_insert_failure_rolls_back_and_reopen_preserves_committed_event(self):
        import sqlite3

        db_path = Path(self.temp.name) / "preflight-audit-atomic.sqlite"
        rejected_attempt = "6" * 32
        committed_attempt = "7" * 32
        with SQLiteDockerRecoveryPreflightAuditJournal(db_path) as journal:
            journal._db.execute("""
                CREATE TRIGGER reject_test_audit_insert
                BEFORE INSERT ON docker_recovery_preflight_events
                BEGIN SELECT RAISE(ABORT, 'injected audit write failure'); END;
            """)
            journal._db.commit()
            with self.assertRaises(DockerRecoveryPreflightAuditError):
                journal.record(
                    attempt_id=rejected_attempt, plan=self.plan, assessment=self.assessment,
                    outcome="rejected", now=self.now, reason="must roll back",
                )
            self.assertIsNone(journal.get(rejected_attempt))
            count = journal._db.execute(
                "SELECT COUNT(*) FROM docker_recovery_preflight_events"
            ).fetchone()[0]
            self.assertEqual(count, 0)
            journal._db.execute("DROP TRIGGER reject_test_audit_insert")
            journal._db.commit()
            committed = journal.record(
                attempt_id=committed_attempt, plan=self.plan, assessment=self.assessment,
                outcome="rejected", now=self.now, reason="durably committed",
            )
            self.assertEqual(committed.reason, "durably committed")

        with SQLiteDockerRecoveryPreflightAuditJournal(db_path) as reopened:
            recovered = reopened.get(committed_attempt)
            self.assertIsNotNone(recovered)
            self.assertEqual(recovered.attempt_id, committed_attempt)
            self.assertEqual(recovered.evidence_digest, committed.evidence_digest)
            self.assertIsNone(reopened.get(rejected_attempt))

    def test_wal_checkpoint_preserves_audit_events_after_reopen(self):
        db_path = Path(self.temp.name) / "preflight-audit-checkpoint.sqlite"
        attempt_ids = ("d" * 32, "e" * 32, "f" * 32)
        digests = {}
        with SQLiteDockerRecoveryPreflightAuditJournal(db_path) as journal:
            for index, attempt_id in enumerate(attempt_ids):
                event = journal.record(
                    attempt_id=attempt_id,
                    plan=self.plan,
                    assessment=self.assessment,
                    outcome="rejected",
                    now=self.now,
                    reason=f"checkpoint durability {index}",
                )
                digests[attempt_id] = event.evidence_digest

            busy, _log_frames, _checkpointed_frames = journal._db.execute(
                "PRAGMA wal_checkpoint(TRUNCATE)"
            ).fetchone()
            self.assertEqual(busy, 0)

        with SQLiteDockerRecoveryPreflightAuditJournal(db_path) as reopened:
            for index, attempt_id in enumerate(attempt_ids):
                event = reopened.get(attempt_id)
                self.assertIsNotNone(event)
                self.assertEqual(event.evidence_digest, digests[attempt_id])
                self.assertEqual(event.reason, f"checkpoint durability {index}")

    def test_wal_checkpoint_waits_for_reader_snapshot_before_truncating(self):
        db_path = Path(self.temp.name) / "preflight-audit-checkpoint-reader.sqlite"
        first_attempt = "a" * 32
        second_attempt = "b" * 32

        with SQLiteDockerRecoveryPreflightAuditJournal(db_path) as setup:
            first = setup.record(
                attempt_id=first_attempt,
                plan=self.plan,
                assessment=self.assessment,
                outcome="rejected",
                now=self.now,
                reason="before reader snapshot",
            )

        reader = SQLiteDockerRecoveryPreflightAuditJournal(db_path)
        try:
            reader._db.execute("BEGIN")
            snapshot_count = reader._db.execute(
                "SELECT COUNT(*) FROM docker_recovery_preflight_events"
            ).fetchone()[0]
            self.assertEqual(snapshot_count, 1)

            with SQLiteDockerRecoveryPreflightAuditJournal(db_path) as writer:
                second = writer.record(
                    attempt_id=second_attempt,
                    plan=self.plan,
                    assessment=self.assessment,
                    outcome="rejected",
                    now=self.now,
                    reason="committed after reader snapshot",
                )

            # Checkpoint from an independent connection. SQLite does not
            # permit a connection to checkpoint while its own read transaction
            # is active; a separate connection reports the reader-induced busy
            # state that this test is intended to exercise.
            with SQLiteDockerRecoveryPreflightAuditJournal(db_path) as checkpoint:
                busy, _log_frames, _checkpointed_frames = checkpoint._db.execute(
                    "PRAGMA wal_checkpoint(TRUNCATE)"
                ).fetchone()
                self.assertEqual(busy, 1)

                # Once the old snapshot is released, the independent
                # checkpoint connection can truncate the WAL.
                reader._db.commit()
                busy, _log_frames, _checkpointed_frames = checkpoint._db.execute(
                    "PRAGMA wal_checkpoint(TRUNCATE)"
                ).fetchone()
                self.assertEqual(busy, 0)
        finally:
            if reader._db.in_transaction:
                reader._db.rollback()
            reader.close()

        with SQLiteDockerRecoveryPreflightAuditJournal(db_path) as reopened:
            self.assertEqual(reopened.get(first_attempt).evidence_digest, first.evidence_digest)
            self.assertEqual(reopened.get(second_attempt).evidence_digest, second.evidence_digest)

    def test_journal_recovers_committed_wal_data_after_process_crash(self):
        import subprocess
        import sys

        db_path = Path(self.temp.name) / "preflight-audit-crash.sqlite"
        committed_attempt = "b" * 32
        uncommitted_attempt = "c" * 32
        with SQLiteDockerRecoveryPreflightAuditJournal(db_path) as journal:
            committed = journal.record(
                attempt_id=committed_attempt, plan=self.plan, assessment=self.assessment,
                outcome="rejected", now=self.now, reason="committed before crash",
            )

        crash_script = """
import os
import sqlite3
import sys
connection = sqlite3.connect(sys.argv[1], timeout=10)
connection.execute("PRAGMA journal_mode=WAL")
connection.execute("BEGIN IMMEDIATE")
connection.execute(
    "INSERT INTO docker_recovery_preflight_events "
    "(attempt_id,outcome,scope_digest,evidence_digest,event_json,reason,recorded_at) "
    "VALUES(?,?,?,?,?,?,?)",
    ("cccccccccccccccccccccccccccccccc", "rejected", "a" * 64, "d" * 64,
     "{}", "uncommitted crash write", 1),
)
os._exit(23)
"""
        crashed = subprocess.run(
            [sys.executable, "-c", crash_script, str(db_path)],
            capture_output=True,
            check=False,
            timeout=10,
        )
        self.assertEqual(crashed.returncode, 23)

        with SQLiteDockerRecoveryPreflightAuditJournal(db_path) as recovered:
            event = recovered.get(committed_attempt)
            self.assertIsNotNone(event)
            self.assertEqual(event.evidence_digest, committed.evidence_digest)
            self.assertIsNone(recovered.get(uncommitted_attempt))

    def test_concurrent_process_first_open_initializes_shared_wal_database(self):
        import subprocess
        import sys

        db_path = Path(self.temp.name) / "preflight-audit-process-first-open.sqlite"
        marker_dir = Path(self.temp.name) / "process-first-open-barrier"
        marker_dir.mkdir()
        script = """
from pathlib import Path
import sys
import time
from orchestrator.docker_recovery_preflight_audit import SQLiteDockerRecoveryPreflightAuditJournal

database, barrier_dir, worker = sys.argv[1:]
Path(barrier_dir, worker).write_text("ready", encoding="utf-8")
deadline = time.monotonic() + 10
while len(list(Path(barrier_dir).glob("ready-*"))) != 2:
    if time.monotonic() >= deadline:
        raise TimeoutError("peer process did not reach the first-open barrier")
    time.sleep(0.01)

with SQLiteDockerRecoveryPreflightAuditJournal(database):
    pass
"""
        processes = [
            subprocess.Popen(
                [sys.executable, "-c", script, str(db_path), str(marker_dir), f"ready-{index}"],
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
            )
            for index in range(2)
        ]
        results = [process.communicate(timeout=15) + (process.returncode,) for process in processes]
        self.assertEqual(
            [result[2] for result in results],
            [0, 0],
            msg="; ".join(result[1] for result in results if result[2] != 0),
        )

        with SQLiteDockerRecoveryPreflightAuditJournal(db_path) as journal:
            self.assertEqual(
                journal._db.execute(
                    "SELECT COUNT(*) FROM sqlite_master "
                    "WHERE type='table' AND name='docker_recovery_preflight_events'"
                ).fetchone()[0],
                1,
            )

    def test_concurrent_first_open_initializes_shared_wal_database(self):
        from concurrent.futures import ThreadPoolExecutor
        from threading import Barrier

        db_path = Path(self.temp.name) / "preflight-audit-first-open-race.sqlite"
        start = Barrier(2)

        def initialize_and_append(index):
            start.wait(timeout=5)
            with SQLiteDockerRecoveryPreflightAuditJournal(db_path) as journal:
                return journal.record(
                    attempt_id=str(index + 1) * 32,
                    plan=self.plan,
                    assessment=self.assessment,
                    outcome="rejected",
                    now=self.now,
                    reason=f"first-open writer {index}",
                )

        with ThreadPoolExecutor(max_workers=2) as pool:
            events = list(pool.map(initialize_and_append, range(2)))

        self.assertEqual(len({event.event_id for event in events}), 2)
        with SQLiteDockerRecoveryPreflightAuditJournal(db_path) as journal:
            self.assertEqual(journal.get("1" * 32).reason, "first-open writer 0")
            self.assertEqual(journal.get("2" * 32).reason, "first-open writer 1")
            self.assertEqual(
                journal._db.execute(
                    "SELECT COUNT(*) FROM docker_recovery_preflight_events"
                ).fetchone()[0],
                2,
            )

    def test_concurrent_journal_writers_never_create_duplicate_attempts(self):
        from concurrent.futures import ThreadPoolExecutor
        from threading import Barrier

        db_path = Path(self.temp.name) / "preflight-audit-concurrent.sqlite"
        # Bootstrap WAL and schema before racing append operations. This test
        # targets concurrent writers, not concurrent first-time initialization.
        with SQLiteDockerRecoveryPreflightAuditJournal(db_path):
            pass
        attempt_id = "8" * 32
        barrier = Barrier(2)

        def append():
            # SQLite connections are thread-affine by default: create, use,
            # and close each independent journal inside its own worker thread.
            with SQLiteDockerRecoveryPreflightAuditJournal(db_path) as journal:
                barrier.wait(timeout=5)
                try:
                    return journal.record(
                        attempt_id=attempt_id, plan=self.plan, assessment=self.assessment,
                        outcome="rejected", now=self.now, reason="concurrent rejection",
                    )
                except DockerRecoveryPreflightAuditError as exc:
                    return exc

        with ThreadPoolExecutor(max_workers=2) as pool:
            results = list(pool.map(lambda _: append(), range(2)))

        successes = [item for item in results if not isinstance(item, Exception)]
        failures = [item for item in results if isinstance(item, Exception)]
        self.assertGreaterEqual(len(successes), 1)
        self.assertLessEqual(len(successes), 2)
        self.assertTrue(all(isinstance(item, DockerRecoveryPreflightAuditError) for item in failures))

        with SQLiteDockerRecoveryPreflightAuditJournal(db_path) as journal:
            event = journal.get(attempt_id)
            self.assertIsNotNone(event)
            self.assertEqual(event.outcome, "rejected")
            self.assertEqual(event.reason, "concurrent rejection")
            for item in successes:
                self.assertEqual(item.event_id, event.event_id)
            count = journal._db.execute(
                "SELECT COUNT(*) FROM docker_recovery_preflight_events WHERE attempt_id=?",
                (attempt_id,),
            ).fetchone()[0]
            self.assertEqual(count, 1)

    def test_concurrent_distinct_audit_attempts_are_all_durable(self):
        from concurrent.futures import ThreadPoolExecutor
        from threading import Barrier

        db_path = Path(self.temp.name) / "preflight-audit-distinct-concurrent.sqlite"
        # Create and close the schema before racing independent writer connections.
        with SQLiteDockerRecoveryPreflightAuditJournal(db_path):
            pass

        attempt_ids = [format(value, "032x") for value in range(101, 105)]
        barrier = Barrier(len(attempt_ids))

        def append(attempt_id):
            with SQLiteDockerRecoveryPreflightAuditJournal(db_path) as journal:
                barrier.wait(timeout=10)
                return journal.record(
                    attempt_id=attempt_id, plan=self.plan, assessment=self.assessment,
                    outcome="rejected", now=self.now,
                    reason=f"independent concurrent rejection {attempt_id[-2:]}",
                )

        with ThreadPoolExecutor(max_workers=len(attempt_ids)) as pool:
            events = list(pool.map(append, attempt_ids))

        self.assertEqual(len({event.event_id for event in events}), len(attempt_ids))
        with SQLiteDockerRecoveryPreflightAuditJournal(db_path) as journal:
            persisted = [journal.get(attempt_id) for attempt_id in attempt_ids]
            self.assertTrue(all(event is not None for event in persisted))
            self.assertEqual(len({event.evidence_digest for event in persisted}), len(attempt_ids))
            count = journal._db.execute(
                "SELECT COUNT(*) FROM docker_recovery_preflight_events"
            ).fetchone()[0]
            self.assertEqual(count, len(attempt_ids))

    def test_journal_rejects_pre_epoch_timestamp_without_writing(self):
        db_path = Path(self.temp.name) / "preflight-audit-pre-epoch.sqlite"
        with SQLiteDockerRecoveryPreflightAuditJournal(db_path) as journal:
            with self.assertRaisesRegex(DockerRecoveryPreflightAuditError, "Unix epoch"):
                journal.record(
                    attempt_id="7" * 32, plan=self.plan, assessment=self.assessment,
                    outcome="rejected", now=datetime(1960, 1, 1, tzinfo=timezone.utc),
                    reason="timestamp must be nonnegative",
                )
            count = journal._db.execute(
                "SELECT COUNT(*) FROM docker_recovery_preflight_events"
            ).fetchone()[0]
            self.assertEqual(count, 0)

    def test_journal_rejects_in_memory_database_as_non_durable(self):
        with self.assertRaisesRegex(DockerRecoveryPreflightAuditError, "file-backed"):
            SQLiteDockerRecoveryPreflightAuditJournal(":memory:")

    def test_journal_enforces_wal_and_full_synchronous_durability(self):
        db_path = Path(self.temp.name) / "preflight-audit-durability.sqlite"
        with SQLiteDockerRecoveryPreflightAuditJournal(db_path) as journal:
            self.assertEqual(
                journal._db.execute("PRAGMA journal_mode").fetchone()[0].lower(),
                "wal",
            )
            self.assertEqual(
                journal._db.execute("PRAGMA synchronous").fetchone()[0],
                2,
            )

    def test_journal_startup_fails_closed_on_non_sqlite_file_without_overwriting_it(self):
        db_path = Path(self.temp.name) / "preflight-audit-corrupt.sqlite"
        damaged = b"not-a-valid-sqlite-database\\x00\\xff"
        db_path.write_bytes(damaged)

        with self.assertRaises(DockerRecoveryPreflightAuditError):
            SQLiteDockerRecoveryPreflightAuditJournal(db_path)

        self.assertEqual(db_path.read_bytes(), damaged)

    def test_journal_startup_fails_closed_on_corrupt_sqlite_btree_page(self):
        import sqlite3

        db_path = Path(self.temp.name) / "preflight-audit-corrupt-btree.sqlite"
        with SQLiteDockerRecoveryPreflightAuditJournal(db_path):
            pass

        # Page one begins with the 100-byte database header. Its B-tree page
        # header must identify a table leaf (0x0d) or interior page (0x05).
        # Replacing that marker simulates physical page damage without changing
        # the file length or relying on filesystem-level truncation.
        damaged = bytearray(db_path.read_bytes())
        self.assertGreater(len(damaged), 100)
        self.assertIn(damaged[100], (0x05, 0x0D))
        damaged[100] = 0x00
        db_path.write_bytes(damaged)
        persisted_bytes = db_path.read_bytes()

        with self.assertRaises(DockerRecoveryPreflightAuditError):
            SQLiteDockerRecoveryPreflightAuditJournal(db_path)

        self.assertEqual(db_path.read_bytes(), persisted_bytes)

    def test_journal_operations_fail_closed_after_close_and_close_is_idempotent(self):
        db_path = Path(self.temp.name) / "preflight-audit-closed.sqlite"
        journal = SQLiteDockerRecoveryPreflightAuditJournal(db_path)
        journal.close()
        journal.close()

        with self.assertRaisesRegex(DockerRecoveryPreflightAuditError, "journal is closed"):
            journal.get("9" * 32)
        with self.assertRaisesRegex(DockerRecoveryPreflightAuditError, "journal is closed"):
            journal.record(
                attempt_id="a" * 32, plan=self.plan, assessment=self.assessment,
                outcome="rejected", now=self.now, reason="must not write after close",
            )

    def test_journal_rejects_preexisting_incompatible_table_schema(self):
        db_path = Path(self.temp.name) / "preflight-audit-incompatible.sqlite"
        import sqlite3
        connection = sqlite3.connect(db_path)
        connection.execute(
            "CREATE TABLE docker_recovery_preflight_events "
            "(event_id INTEGER PRIMARY KEY, attempt_id TEXT, outcome TEXT)"
        )
        connection.commit()
        connection.close()
        with self.assertRaises(DockerRecoveryPreflightAuditError):
            SQLiteDockerRecoveryPreflightAuditJournal(db_path)

    def test_journal_rejects_nullable_required_columns_in_preexisting_schema(self):
        import sqlite3

        db_path = Path(self.temp.name) / "preflight-audit-nullable.sqlite"
        connection = sqlite3.connect(db_path)
        connection.executescript("""
            CREATE TABLE docker_recovery_preflight_events (
                event_id INTEGER PRIMARY KEY AUTOINCREMENT,
                attempt_id TEXT UNIQUE CHECK(length(attempt_id)=32),
                outcome TEXT NOT NULL CHECK(outcome IN ('success','rejected')),
                scope_digest TEXT NOT NULL CHECK(length(scope_digest)=64),
                evidence_digest TEXT NOT NULL CHECK(length(evidence_digest)=64),
                event_json TEXT NOT NULL,
                reason TEXT,
                recorded_at INTEGER NOT NULL
            );
        """)
        connection.commit()
        connection.close()

        with self.assertRaises(DockerRecoveryPreflightAuditError):
            SQLiteDockerRecoveryPreflightAuditJournal(db_path)

    def test_journal_rejects_preexisting_incompatible_append_only_trigger(self):
        db_path = Path(self.temp.name) / "preflight-audit-trigger.sqlite"
        import sqlite3
        connection = sqlite3.connect(db_path)
        connection.executescript("""
            CREATE TABLE docker_recovery_preflight_events (
                event_id INTEGER PRIMARY KEY AUTOINCREMENT,
                attempt_id TEXT NOT NULL UNIQUE CHECK(length(attempt_id)=32),
                outcome TEXT NOT NULL CHECK(outcome IN ('success','rejected')),
                scope_digest TEXT NOT NULL CHECK(length(scope_digest)=64),
                evidence_digest TEXT NOT NULL CHECK(length(evidence_digest)=64),
                event_json TEXT NOT NULL,
                reason TEXT,
                recorded_at INTEGER NOT NULL
            );
            CREATE TRIGGER docker_recovery_preflight_no_update
            BEFORE UPDATE ON docker_recovery_preflight_events
            BEGIN SELECT 1; END;
        """)
        connection.commit()
        connection.close()
        with self.assertRaises(DockerRecoveryPreflightAuditError):
            SQLiteDockerRecoveryPreflightAuditJournal(db_path)


    def test_concurrent_wal_readers_observe_only_complete_durable_events(self):
        from concurrent.futures import ThreadPoolExecutor
        from threading import Barrier, Event

        db_path = Path(self.temp.name) / "preflight-audit-reader-writer.sqlite"
        # Establish the schema before opening independent thread-local connections.
        with SQLiteDockerRecoveryPreflightAuditJournal(db_path):
            pass

        attempt_ids = [format(value, "032x") for value in range(201, 221)]
        start = Barrier(4)
        writer_done = Event()
        observations = []

        def read_events(reader_number):
            local_observations = []
            with SQLiteDockerRecoveryPreflightAuditJournal(db_path) as journal:
                start.wait(timeout=10)
                for _ in range(40):
                    for attempt_id in attempt_ids:
                        event = journal.get(attempt_id)
                        if event is not None:
                            self.assertEqual(event.attempt_id, attempt_id)
                            self.assertEqual(event.outcome, "rejected")
                            self.assertTrue(event.evidence_digest)
                            local_observations.append(event.event_id)
                # A final pass after the writer commits must see the complete set.
                while not writer_done.is_set():
                    writer_done.wait(timeout=0.01)
                final_events = [journal.get(attempt_id) for attempt_id in attempt_ids]
                self.assertTrue(all(event is not None for event in final_events))
                self.assertEqual(len({event.event_id for event in final_events}), len(attempt_ids))
            return reader_number, local_observations, [event.event_id for event in final_events]

        def write_events():
            with SQLiteDockerRecoveryPreflightAuditJournal(db_path) as journal:
                start.wait(timeout=10)
                try:
                    written = [
                        journal.record(
                            attempt_id=attempt_id, plan=self.plan, assessment=self.assessment,
                            outcome="rejected", now=self.now,
                            reason=f"concurrent WAL writer {attempt_id[-2:]}",
                        )
                        for attempt_id in attempt_ids
                    ]
                    return [event.event_id for event in written]
                finally:
                    writer_done.set()

        with ThreadPoolExecutor(max_workers=4) as pool:
            reader_futures = [pool.submit(read_events, number) for number in range(3)]
            writer_future = pool.submit(write_events)
            written_ids = writer_future.result(timeout=30)
            reader_results = [future.result(timeout=30) for future in reader_futures]

        self.assertEqual(len(written_ids), len(attempt_ids))
        self.assertEqual(len(set(written_ids)), len(attempt_ids))
        for _, observed_ids, final_ids in reader_results:
            self.assertTrue(set(observed_ids).issubset(set(written_ids)))
            self.assertEqual(set(final_ids), set(written_ids))

        with SQLiteDockerRecoveryPreflightAuditJournal(db_path) as journal:
            count = journal._db.execute(
                "SELECT COUNT(*) FROM docker_recovery_preflight_events"
            ).fetchone()[0]
            self.assertEqual(count, len(attempt_ids))


    def test_wal_writer_commits_while_reader_holds_snapshot(self):
        from concurrent.futures import ThreadPoolExecutor
        from threading import Event

        db_path = Path(self.temp.name) / "preflight-audit-wal-snapshot.sqlite"
        first_attempt = "c" * 32
        second_attempt = "d" * 32
        with SQLiteDockerRecoveryPreflightAuditJournal(db_path) as setup:
            setup.record(
                attempt_id=first_attempt, plan=self.plan, assessment=self.assessment,
                outcome="rejected", now=self.now, reason="initial snapshot event",
            )

        reader = SQLiteDockerRecoveryPreflightAuditJournal(db_path)
        writer_finished = Event()
        try:
            reader._db.execute("BEGIN")
            initial_count = reader._db.execute(
                "SELECT COUNT(*) FROM docker_recovery_preflight_events"
            ).fetchone()[0]
            self.assertEqual(initial_count, 1)

            def append_during_reader_snapshot():
                try:
                    with SQLiteDockerRecoveryPreflightAuditJournal(db_path) as writer:
                        event = writer.record(
                            attempt_id=second_attempt, plan=self.plan,
                            assessment=self.assessment, outcome="rejected",
                            now=self.now, reason="writer commits during reader snapshot",
                        )
                        return event.event_id
                finally:
                    writer_finished.set()

            with ThreadPoolExecutor(max_workers=1) as pool:
                future = pool.submit(append_during_reader_snapshot)
                writer_event_id = future.result(timeout=10)
            self.assertTrue(writer_finished.is_set())

            # The active read transaction retains its original WAL snapshot.
            snapshot_count = reader._db.execute(
                "SELECT COUNT(*) FROM docker_recovery_preflight_events"
            ).fetchone()[0]
            self.assertEqual(snapshot_count, 1)

            reader._db.commit()
            refreshed_count = reader._db.execute(
                "SELECT COUNT(*) FROM docker_recovery_preflight_events"
            ).fetchone()[0]
            self.assertEqual(refreshed_count, 2)
            self.assertIsNotNone(reader.get(second_attempt))
            self.assertEqual(reader.get(second_attempt).event_id, writer_event_id)
        finally:
            if reader._db.in_transaction:
                reader._db.rollback()
            reader.close()

    def test_concurrent_audited_preflight_rejects_duplicate_before_second_probe(self):
        from concurrent.futures import ThreadPoolExecutor
        from threading import Event
        from unittest.mock import patch

        db_path = Path(self.temp.name) / "preflight-wrapper-reservation-race.sqlite"
        with SQLiteDockerRecoveryPreflightAuditJournal(db_path):
            pass
        attempt_id = "d" * 32
        entered = Event()
        release = Event()

        def blocked_preflight(*args, **kwargs):
            entered.set()
            if not release.wait(timeout=10):
                raise TimeoutError("test preflight release was not signalled")
            raise DockerRecoveryPreflightError("injected first-attempt rejection")

        def first_attempt():
            with SQLiteDockerRecoveryPreflightAuditJournal(db_path) as journal:
                try:
                    run_audited_docker_recovery_preflight(
                        self.plan, self.assessment, self.queue, self.probe, self.ledger,
                        journal, actor_id="recovery-operator", attempt_id=attempt_id,
                        now=self.now, worker_stale_after_seconds=90,
                    )
                except DockerRecoveryPreflightError:
                    return "rejected"

        def duplicate_attempt():
            with SQLiteDockerRecoveryPreflightAuditJournal(db_path) as journal:
                try:
                    run_audited_docker_recovery_preflight(
                        self.plan, self.assessment, self.queue, self.probe, self.ledger,
                        journal, actor_id="recovery-operator", attempt_id=attempt_id,
                        now=self.now, worker_stale_after_seconds=90,
                    )
                except DockerRecoveryPreflightAuditError:
                    return "blocked"

        with patch(
            "orchestrator.docker_recovery_preflight_audit.consume_docker_recovery_preflight",
            side_effect=blocked_preflight,
        ) as consume:
            with ThreadPoolExecutor(max_workers=2) as pool:
                first = pool.submit(first_attempt)
                self.assertTrue(entered.wait(timeout=10))
                duplicate = pool.submit(duplicate_attempt)
                self.assertEqual(duplicate.result(timeout=10), "blocked")
                release.set()
                self.assertEqual(first.result(timeout=10), "rejected")
            self.assertEqual(consume.call_count, 1)

        with SQLiteDockerRecoveryPreflightAuditJournal(db_path) as journal:
            event = journal.get(attempt_id)
            self.assertIsNotNone(event)
            self.assertEqual(event.outcome, "rejected")
            reservation = journal._db.execute(
                "SELECT state,completed_event_id FROM docker_recovery_preflight_attempts "
                "WHERE attempt_id=?",
                (attempt_id,),
            ).fetchone()
            self.assertEqual(reservation["state"], "completed")
            self.assertEqual(reservation["completed_event_id"], event.event_id)

    def test_event_and_reservation_completion_roll_back_together(self):
        db_path = Path(self.temp.name) / "preflight-event-reservation-atomicity.sqlite"
        attempt_id = "f" * 32
        with SQLiteDockerRecoveryPreflightAuditJournal(db_path) as journal:
            journal.reserve_attempt(attempt_id, self.scope.scope_digest, int(self.now.timestamp()))
            journal._db.execute(
                "CREATE TRIGGER reject_reservation_completion "
                "BEFORE UPDATE ON docker_recovery_preflight_attempts "
                "BEGIN SELECT RAISE(ABORT, 'injected completion failure'); END"
            )
            with self.assertRaises(DockerRecoveryPreflightAuditError):
                journal.record(
                    attempt_id=attempt_id, plan=self.plan, assessment=self.assessment,
                    outcome="rejected", now=self.now, reason="injected test rejection",
                )
            self.assertIsNone(journal.get(attempt_id))
            reservation = journal._db.execute(
                "SELECT state,completed_event_id FROM docker_recovery_preflight_attempts "
                "WHERE attempt_id=?",
                (attempt_id,),
            ).fetchone()
            self.assertEqual(reservation["state"], "in_progress")
            self.assertIsNone(reservation["completed_event_id"])

    def test_startup_does_not_recreate_missing_attempt_reservation_transition_guard(self):
        import sqlite3

        db_path = Path(self.temp.name) / "preflight-missing-attempt-transition.sqlite"
        with SQLiteDockerRecoveryPreflightAuditJournal(db_path):
            pass
        connection = sqlite3.connect(db_path)
        try:
            connection.execute("DROP TRIGGER docker_recovery_preflight_attempts_transition")
            connection.commit()
        finally:
            connection.close()

        with self.assertRaisesRegex(
            DockerRecoveryPreflightAuditError,
            "unexpected or missing triggers",
        ):
            SQLiteDockerRecoveryPreflightAuditJournal(db_path)

    def test_startup_rejects_existing_database_with_all_journal_tables_removed(self):
        import sqlite3

        db_path = Path(self.temp.name) / "preflight-all-journal-tables-removed.sqlite"
        with SQLiteDockerRecoveryPreflightAuditJournal(db_path):
            pass

        connection = sqlite3.connect(db_path)
        try:
            connection.execute("DROP TABLE docker_recovery_preflight_attempts")
            connection.execute("DROP TABLE docker_recovery_preflight_events")
            connection.commit()
        finally:
            connection.close()

        with self.assertRaisesRegex(
            DockerRecoveryPreflightAuditError,
            "no journal schema",
        ):
            SQLiteDockerRecoveryPreflightAuditJournal(db_path)

    def test_startup_rejects_missing_attempt_reservation_transition_guard(self):
        import sqlite3

        db_path = Path(self.temp.name) / "preflight-attempt-reservation-schema-guard.sqlite"
        with SQLiteDockerRecoveryPreflightAuditJournal(db_path) as journal:
            pass
        connection = sqlite3.connect(db_path)
        try:
            connection.execute("DROP TRIGGER docker_recovery_preflight_attempts_transition")
            connection.execute(
                "CREATE TRIGGER docker_recovery_preflight_attempts_transition "
                "BEFORE UPDATE ON docker_recovery_preflight_attempts "
                "BEGIN SELECT 1; END"
            )
            connection.commit()
        finally:
            connection.close()
        with self.assertRaises(DockerRecoveryPreflightAuditError):
            SQLiteDockerRecoveryPreflightAuditJournal(db_path)

    def test_startup_rejects_weakened_reservation_transition_guard(self):
        import sqlite3

        db_path = Path(self.temp.name) / "preflight-weakened-attempt-transition.sqlite"
        with SQLiteDockerRecoveryPreflightAuditJournal(db_path):
            pass
        connection = sqlite3.connect(db_path)
        try:
            connection.execute("DROP TRIGGER docker_recovery_preflight_attempts_transition")
            connection.execute("""
                CREATE TRIGGER docker_recovery_preflight_attempts_transition
                BEFORE UPDATE ON docker_recovery_preflight_attempts
                WHEN (
                    OLD.attempt_id != NEW.attempt_id
                    OR OLD.scope_digest != NEW.scope_digest
                    OR OLD.reserved_at != NEW.reserved_at
                    OR OLD.state != 'in_progress'
                    OR NEW.state != 'completed'
                    OR OLD.completed_event_id IS NOT NULL
                    OR NEW.completed_event_id IS NULL
                    OR NOT EXISTS (
                        SELECT 1 FROM docker_recovery_preflight_events
                        WHERE event_id=NEW.completed_event_id
                          AND attempt_id=OLD.attempt_id
                          AND scope_digest=OLD.scope_digest
                    )
                ) AND 0=1
                BEGIN SELECT RAISE(ABORT, 'Invalid Docker recovery preflight attempt transition'); END
            """)
            connection.commit()
        finally:
            connection.close()

        with self.assertRaises(DockerRecoveryPreflightAuditError):
            SQLiteDockerRecoveryPreflightAuditJournal(db_path)

    def test_startup_rejects_weakened_reservation_table_check(self):
        import sqlite3

        db_path = Path(self.temp.name) / "preflight-weakened-reservation-table.sqlite"
        with SQLiteDockerRecoveryPreflightAuditJournal(db_path):
            pass
        connection = sqlite3.connect(db_path)
        try:
            connection.execute("DROP TABLE docker_recovery_preflight_attempts")
            connection.execute("""
                CREATE TABLE docker_recovery_preflight_attempts (
                    attempt_id TEXT PRIMARY KEY CHECK(length(attempt_id)=32 OR 1=1),
                    scope_digest TEXT NOT NULL CHECK(length(scope_digest)=64),
                    state TEXT NOT NULL CHECK(state IN ('in_progress','completed')),
                    reserved_at INTEGER NOT NULL,
                    completed_event_id INTEGER,
                    CHECK(
                        (state='in_progress' AND completed_event_id IS NULL)
                        OR (state='completed' AND completed_event_id IS NOT NULL)
                    )
                )
            """)
            connection.commit()
        finally:
            connection.close()

        with self.assertRaises(DockerRecoveryPreflightAuditError):
            SQLiteDockerRecoveryPreflightAuditJournal(db_path)

    def test_startup_rejects_unexpected_event_table_trigger(self):
        import sqlite3

        db_path = Path(self.temp.name) / "preflight-unexpected-event-trigger.sqlite"
        with SQLiteDockerRecoveryPreflightAuditJournal(db_path):
            pass
        connection = sqlite3.connect(db_path)
        try:
            connection.execute(
                "CREATE TRIGGER unexpected_event_trigger AFTER INSERT "
                "ON docker_recovery_preflight_events BEGIN SELECT 1; END"
            )
            connection.commit()
        finally:
            connection.close()
        with self.assertRaises(DockerRecoveryPreflightAuditError):
            SQLiteDockerRecoveryPreflightAuditJournal(db_path)

    def test_startup_rejects_unexpected_reservation_table_trigger(self):
        import sqlite3

        db_path = Path(self.temp.name) / "preflight-unexpected-reservation-trigger.sqlite"
        with SQLiteDockerRecoveryPreflightAuditJournal(db_path):
            pass
        connection = sqlite3.connect(db_path)
        try:
            connection.execute(
                "CREATE TRIGGER unexpected_reservation_trigger AFTER INSERT "
                "ON docker_recovery_preflight_attempts BEGIN SELECT 1; END"
            )
            connection.commit()
        finally:
            connection.close()
        with self.assertRaises(DockerRecoveryPreflightAuditError):
            SQLiteDockerRecoveryPreflightAuditJournal(db_path)

    def test_startup_rejects_unexpected_event_table_index(self):
        import sqlite3

        db_path = Path(self.temp.name) / "preflight-unexpected-event-index.sqlite"
        with SQLiteDockerRecoveryPreflightAuditJournal(db_path):
            pass
        connection = sqlite3.connect(db_path)
        try:
            connection.execute(
                "CREATE INDEX unexpected_event_index "
                "ON docker_recovery_preflight_events(recorded_at)"
            )
            connection.commit()
        finally:
            connection.close()
        with self.assertRaises(DockerRecoveryPreflightAuditError):
            SQLiteDockerRecoveryPreflightAuditJournal(db_path)

    def test_startup_rejects_unexpected_reservation_table_index(self):
        import sqlite3

        db_path = Path(self.temp.name) / "preflight-unexpected-reservation-index.sqlite"
        with SQLiteDockerRecoveryPreflightAuditJournal(db_path):
            pass
        connection = sqlite3.connect(db_path)
        try:
            connection.execute(
                "CREATE INDEX unexpected_reservation_index "
                "ON docker_recovery_preflight_attempts(reserved_at)"
            )
            connection.commit()
        finally:
            connection.close()
        with self.assertRaises(DockerRecoveryPreflightAuditError):
            SQLiteDockerRecoveryPreflightAuditJournal(db_path)

    def test_startup_rejects_weakened_event_table_check(self):
        import sqlite3

        db_path = Path(self.temp.name) / "preflight-weakened-event-table.sqlite"
        with SQLiteDockerRecoveryPreflightAuditJournal(db_path):
            pass
        connection = sqlite3.connect(db_path)
        try:
            connection.execute("DROP TABLE docker_recovery_preflight_events")
            connection.execute("""
                CREATE TABLE docker_recovery_preflight_events (
                    event_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    attempt_id TEXT NOT NULL UNIQUE CHECK(length(attempt_id)=32 OR 1=1),
                    outcome TEXT NOT NULL CHECK(outcome IN ('success','rejected')),
                    scope_digest TEXT NOT NULL CHECK(length(scope_digest)=64),
                    evidence_digest TEXT NOT NULL CHECK(length(evidence_digest)=64),
                    event_json TEXT NOT NULL,
                    reason TEXT,
                    recorded_at INTEGER NOT NULL
                )
            """)
            connection.commit()
        finally:
            connection.close()

        with self.assertRaises(DockerRecoveryPreflightAuditError):
            SQLiteDockerRecoveryPreflightAuditJournal(db_path)

    def test_process_crash_during_completion_rolls_back_event_and_reservation(self):
        import sqlite3
        import subprocess
        import sys

        db_path = Path(self.temp.name) / "preflight-process-crash-atomicity.sqlite"
        attempt_id = "e" * 32
        with SQLiteDockerRecoveryPreflightAuditJournal(db_path) as journal:
            journal.reserve_attempt(attempt_id, self.scope.scope_digest, int(self.now.timestamp()))
            journal._db.execute(
                "CREATE TRIGGER crash_during_reservation_completion "
                "BEFORE UPDATE ON docker_recovery_preflight_attempts "
                "BEGIN SELECT crash_process(); END"
            )
        child = """
import os
import sqlite3
import sys
connection = sqlite3.connect(sys.argv[1], timeout=10)
connection.create_function("crash_process", 0, lambda: os._exit(73))
connection.execute("BEGIN IMMEDIATE")
cursor = connection.execute(
    "INSERT INTO docker_recovery_preflight_events "
    "(attempt_id,outcome,scope_digest,evidence_digest,event_json,reason,recorded_at) "
    "VALUES(?, 'rejected', ?, ?, '{}', 'crash injection', 1)",
    (sys.argv[2], sys.argv[3], '0' * 64),
)
connection.execute(
    "UPDATE docker_recovery_preflight_attempts "
    "SET state='completed', completed_event_id=? WHERE attempt_id=?",
    (cursor.lastrowid, sys.argv[2]),
)
connection.commit()
"""
        completed = subprocess.run(
            [sys.executable, "-c", child, str(db_path), attempt_id, self.scope.scope_digest],
            capture_output=True, text=True, timeout=15,
        )
        self.assertEqual(completed.returncode, 73, completed.stderr)
        cleanup = sqlite3.connect(db_path)
        try:
            cleanup.execute("DROP TRIGGER crash_during_reservation_completion")
            cleanup.commit()
        finally:
            cleanup.close()
        with SQLiteDockerRecoveryPreflightAuditJournal(db_path) as journal:
            self.assertIsNone(journal.get(attempt_id))
            reservation = journal._db.execute(
                "SELECT state,completed_event_id FROM docker_recovery_preflight_attempts "
                "WHERE attempt_id=?",
                (attempt_id,),
            ).fetchone()
            self.assertEqual(reservation["state"], "in_progress")
            self.assertIsNone(reservation["completed_event_id"])
            self.assertEqual(
                journal._db.execute("PRAGMA integrity_check").fetchone()[0],
                "ok",
            )

    def test_process_crash_immediately_after_commit_recovers_completed_audit(self):
        import subprocess
        import sys

        db_path = Path(self.temp.name) / "preflight-post-commit-crash.sqlite"
        attempt_id = "f" * 32
        with SQLiteDockerRecoveryPreflightAuditJournal(db_path) as journal:
            journal.reserve_attempt(attempt_id, self.scope.scope_digest, int(self.now.timestamp()))

        child = """
import hashlib
import json
import os
import sqlite3
import sys
connection = sqlite3.connect(sys.argv[1], timeout=10)
connection.execute("PRAGMA synchronous=FULL")
connection.execute("BEGIN IMMEDIATE")
payload = {
    "attempt_id": sys.argv[2],
    "outcome": "rejected",
    "daemon_id": "daemon-preflight",
    "container_id": "ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff",
    "task_id": "task-preflight",
    "worker_id": "worker-preflight",
    "lease_generation": 1,
    "worker_registration_generation": 1,
    "plan_fingerprint": "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
    "scope_digest": sys.argv[3],
    "approval_id": None,
    "result": None,
    "reason": "committed before crash",
    "recorded_at": 2,
}
encoded = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
digest = hashlib.sha256(encoded.encode("utf-8")).hexdigest()
cursor = connection.execute(
    "INSERT INTO docker_recovery_preflight_events "
    "(attempt_id,outcome,scope_digest,evidence_digest,event_json,reason,recorded_at) "
    "VALUES(?, 'rejected', ?, ?, ?, 'committed before crash', 2)",
    (sys.argv[2], sys.argv[3], digest, encoded),
)
connection.execute(
    "UPDATE docker_recovery_preflight_attempts "
    "SET state='completed', completed_event_id=? WHERE attempt_id=?",
    (cursor.lastrowid, sys.argv[2]),
)
connection.commit()
os._exit(74)
"""
        completed = subprocess.run(
            [sys.executable, "-c", child, str(db_path), attempt_id, self.scope.scope_digest],
            capture_output=True, text=True, timeout=15,
        )
        self.assertEqual(completed.returncode, 74, completed.stderr)

        with SQLiteDockerRecoveryPreflightAuditJournal(db_path) as journal:
            event = journal._db.execute(
                "SELECT event_id,attempt_id,scope_digest FROM docker_recovery_preflight_events "
                "WHERE attempt_id=?",
                (attempt_id,),
            ).fetchone()
            reservation = journal._db.execute(
                "SELECT state,completed_event_id FROM docker_recovery_preflight_attempts "
                "WHERE attempt_id=?",
                (attempt_id,),
            ).fetchone()
            self.assertIsNotNone(event)
            self.assertEqual(event["scope_digest"], self.scope.scope_digest)
            self.assertEqual(reservation["state"], "completed")
            self.assertEqual(reservation["completed_event_id"], event["event_id"])
            self.assertEqual(
                journal._db.execute("PRAGMA integrity_check").fetchone()[0],
                "ok",
            )

    def test_attempt_reservations_cannot_be_deleted_or_forged_completed(self):
        import sqlite3

        db_path = Path(self.temp.name) / "preflight-attempt-reservation-guards.sqlite"
        attempt_id = "e" * 32
        with SQLiteDockerRecoveryPreflightAuditJournal(db_path) as journal:
            journal.reserve_attempt(attempt_id, self.scope.scope_digest, int(self.now.timestamp()))
            with self.assertRaises(sqlite3.IntegrityError):
                journal._db.execute(
                    "DELETE FROM docker_recovery_preflight_attempts WHERE attempt_id=?",
                    (attempt_id,),
                )
            journal._db.rollback()
            with self.assertRaises(sqlite3.IntegrityError):
                journal._db.execute(
                    "UPDATE docker_recovery_preflight_attempts "
                    "SET state='completed', completed_event_id=999 WHERE attempt_id=?",
                    (attempt_id,),
                )
            journal._db.rollback()
            row = journal._db.execute(
                "SELECT state,completed_event_id FROM docker_recovery_preflight_attempts WHERE attempt_id=?",
                (attempt_id,),
            ).fetchone()
            self.assertEqual(row["state"], "in_progress")
            self.assertIsNone(row["completed_event_id"])

    def test_attempt_reservation_is_atomic_across_independent_journal_connections(self):
        from concurrent.futures import ThreadPoolExecutor
        from threading import Barrier

        db_path = Path(self.temp.name) / "preflight-attempt-reservation-race.sqlite"
        with SQLiteDockerRecoveryPreflightAuditJournal(db_path):
            pass
        attempt_id = "a" * 32
        barrier = Barrier(2)

        def reserve():
            with SQLiteDockerRecoveryPreflightAuditJournal(db_path) as journal:
                barrier.wait(timeout=10)
                try:
                    journal.reserve_attempt(attempt_id, self.scope.scope_digest, int(self.now.timestamp()))
                    return "reserved"
                except DockerRecoveryPreflightAuditError:
                    return "rejected"

        with ThreadPoolExecutor(max_workers=2) as pool:
            outcomes = [pool.submit(reserve) for _ in range(2)]
            self.assertCountEqual([future.result(timeout=15) for future in outcomes],
                                  ["reserved", "rejected"])

        with SQLiteDockerRecoveryPreflightAuditJournal(db_path) as journal:
            row = journal._db.execute(
                "SELECT state,scope_digest FROM docker_recovery_preflight_attempts WHERE attempt_id=?",
                (attempt_id,),
            ).fetchone()
            self.assertEqual(row["state"], "in_progress")
            self.assertEqual(row["scope_digest"], self.scope.scope_digest)
            self.assertIsNone(journal.get(attempt_id))

    def test_interrupted_attempt_reservation_survives_reopen_and_blocks_replay(self):
        db_path = Path(self.temp.name) / "preflight-attempt-crash-recovery.sqlite"
        attempt_id = "b" * 32
        with SQLiteDockerRecoveryPreflightAuditJournal(db_path) as journal:
            journal.reserve_attempt(attempt_id, self.scope.scope_digest, int(self.now.timestamp()))

        with SQLiteDockerRecoveryPreflightAuditJournal(db_path) as reopened:
            with self.assertRaises(DockerRecoveryPreflightAuditError):
                run_audited_docker_recovery_preflight(
                    self.plan, self.assessment, self.queue, self.probe, self.ledger,
                    reopened, actor_id="recovery-operator", attempt_id=attempt_id,
                    now=self.now, worker_stale_after_seconds=90,
                )
            self.assertEqual(self.probe.calls, [])
            self.assert_approval_unconsumed()
            row = reopened._db.execute(
                "SELECT state FROM docker_recovery_preflight_attempts WHERE attempt_id=?",
                (attempt_id,),
            ).fetchone()
            self.assertEqual(row["state"], "in_progress")
            self.assertIsNone(reopened.get(attempt_id))

    def test_startup_rejects_event_without_completed_attempt_reservation(self):
        import sqlite3

        db_path = Path(self.temp.name) / "preflight-event-with-incomplete-reservation.sqlite"
        attempt_id = "9" * 32
        with SQLiteDockerRecoveryPreflightAuditJournal(db_path) as journal:
            journal.reserve_attempt(
                attempt_id, self.scope.scope_digest, int(self.now.timestamp())
            )
            journal._db.execute(
                "INSERT INTO docker_recovery_preflight_events "
                "(attempt_id,outcome,scope_digest,evidence_digest,event_json,reason,recorded_at) "
                "VALUES(?, 'rejected', ?, ?, '{}', 'injected inconsistency', 1)",
                (attempt_id, self.scope.scope_digest, "a" * 64),
            )
            journal._db.commit()

        with self.assertRaisesRegex(
            DockerRecoveryPreflightAuditError,
            "reservation state is inconsistent",
        ):
            SQLiteDockerRecoveryPreflightAuditJournal(db_path)

    def test_startup_rejects_malformed_attempt_reservation_rows(self):
        import sqlite3

        invalid_rows = (
            ("unknown-state", "x" * 32, self.scope.scope_digest, "unknown", 1),
            ("negative-timestamp", "y" * 32, self.scope.scope_digest, "in_progress", -1),
            ("malformed-scope", "z" * 32, "not-a-digest", "in_progress", 1),
        )
        for name, attempt_id, scope_digest, state, reserved_at in invalid_rows:
            with self.subTest(name=name):
                db_path = Path(self.temp.name) / f"malformed-reservation-{name}.sqlite"
                with SQLiteDockerRecoveryPreflightAuditJournal(db_path) as journal:
                    journal._db.execute("PRAGMA ignore_check_constraints=ON")
                    journal._db.execute(
                        "INSERT INTO docker_recovery_preflight_attempts "
                        "(attempt_id,scope_digest,state,reserved_at,completed_event_id) "
                        "VALUES(?,?,?,?,NULL)",
                        (attempt_id, scope_digest, state, reserved_at),
                    )
                    journal._db.commit()

                with self.assertRaisesRegex(
                    DockerRecoveryPreflightAuditError,
                    "reservation state is inconsistent",
                ):
                    SQLiteDockerRecoveryPreflightAuditJournal(db_path)

    def test_successful_audited_preflight_completes_its_reservation(self):
        db_path = Path(self.temp.name) / "preflight-attempt-completed.sqlite"
        attempt_id = "c" * 32
        with SQLiteDockerRecoveryPreflightAuditJournal(db_path) as journal:
            _, event = run_audited_docker_recovery_preflight(
                self.plan, self.assessment, self.queue, self.probe, self.ledger,
                journal, actor_id="recovery-operator", attempt_id=attempt_id,
                now=self.now, worker_stale_after_seconds=90,
            )
            row = journal._db.execute(
                "SELECT state,completed_event_id FROM docker_recovery_preflight_attempts WHERE attempt_id=?",
                (attempt_id,),
            ).fetchone()
            self.assertEqual(row["state"], "completed")
            self.assertEqual(row["completed_event_id"], event.event_id)



    def test_startup_rejects_completed_reservation_with_missing_event(self):
        import sqlite3

        db_path = Path(self.temp.name) / "preflight-completed-reservation-missing-event.sqlite"
        attempt_id = "d" * 32
        with SQLiteDockerRecoveryPreflightAuditJournal(db_path) as journal:
            run_audited_docker_recovery_preflight(
                self.plan, self.assessment, self.queue, self.probe, self.ledger,
                journal, actor_id="recovery-operator", attempt_id=attempt_id,
                now=self.now, worker_stale_after_seconds=90,
            )

        connection = sqlite3.connect(db_path)
        try:
            connection.execute("DROP TRIGGER docker_recovery_preflight_attempts_transition")
            connection.execute(
                "UPDATE docker_recovery_preflight_attempts "
                "SET completed_event_id=999999 WHERE attempt_id=?",
                (attempt_id,),
            )
            connection.execute("""
                CREATE TRIGGER docker_recovery_preflight_attempts_transition
                BEFORE UPDATE ON docker_recovery_preflight_attempts
                WHEN OLD.attempt_id != NEW.attempt_id
                  OR OLD.scope_digest != NEW.scope_digest
                  OR OLD.reserved_at != NEW.reserved_at
                  OR OLD.state != 'in_progress'
                  OR NEW.state != 'completed'
                  OR OLD.completed_event_id IS NOT NULL
                  OR NEW.completed_event_id IS NULL
                  OR NOT EXISTS (
                      SELECT 1 FROM docker_recovery_preflight_events
                      WHERE event_id=NEW.completed_event_id
                        AND attempt_id=OLD.attempt_id
                        AND scope_digest=OLD.scope_digest
                  )
                BEGIN SELECT RAISE(ABORT, 'Invalid Docker recovery preflight attempt transition'); END
            """)
            connection.commit()
        finally:
            connection.close()

        with self.assertRaisesRegex(
            DockerRecoveryPreflightAuditError,
            "reservation state is inconsistent",
        ):
            SQLiteDockerRecoveryPreflightAuditJournal(db_path)


    def test_startup_rejects_completed_reservation_referencing_another_attempt_event(self):
        import sqlite3

        db_path = Path(self.temp.name) / "preflight-completed-reservation-foreign-event.sqlite"
        attempt_id = "e" * 32
        foreign_attempt_id = "f" * 32
        with SQLiteDockerRecoveryPreflightAuditJournal(db_path) as journal:
            run_audited_docker_recovery_preflight(
                self.plan, self.assessment, self.queue, self.probe, self.ledger,
                journal, actor_id="recovery-operator", attempt_id=foreign_attempt_id,
                now=self.now, worker_stale_after_seconds=90,
            )
            foreign_event = journal.get(foreign_attempt_id)
            journal.reserve_attempt(
                attempt_id, self.scope.scope_digest, int(self.now.timestamp())
            )

        connection = sqlite3.connect(db_path)
        try:
            connection.execute("DROP TRIGGER docker_recovery_preflight_attempts_transition")
            connection.execute(
                "UPDATE docker_recovery_preflight_attempts "
                "SET state='completed', completed_event_id=? WHERE attempt_id=?",
                (foreign_event.event_id, attempt_id),
            )
            connection.execute("""
                CREATE TRIGGER docker_recovery_preflight_attempts_transition
                BEFORE UPDATE ON docker_recovery_preflight_attempts
                WHEN OLD.attempt_id != NEW.attempt_id
                  OR OLD.scope_digest != NEW.scope_digest
                  OR OLD.reserved_at != NEW.reserved_at
                  OR OLD.state != 'in_progress'
                  OR NEW.state != 'completed'
                  OR OLD.completed_event_id IS NOT NULL
                  OR NEW.completed_event_id IS NULL
                  OR NOT EXISTS (
                      SELECT 1 FROM docker_recovery_preflight_events
                      WHERE event_id=NEW.completed_event_id
                        AND attempt_id=OLD.attempt_id
                        AND scope_digest=OLD.scope_digest
                  )
                BEGIN SELECT RAISE(ABORT, 'Invalid Docker recovery preflight attempt transition'); END
            """)
            connection.commit()
        finally:
            connection.close()

        with self.assertRaisesRegex(
            DockerRecoveryPreflightAuditError,
            "reservation state is inconsistent",
        ):
            SQLiteDockerRecoveryPreflightAuditJournal(db_path)



    def test_preflight_audit_startup_rejects_unexpected_schema_object(self):
        import sqlite3

        db_path = Path(self.temp.name) / "preflight-audit-unexpected-object.sqlite"
        with SQLiteDockerRecoveryPreflightAuditJournal(db_path):
            pass
        with sqlite3.connect(db_path) as connection:
            connection.execute(
                "CREATE VIEW unexpected_preflight_audit_view AS "
                "SELECT attempt_id FROM docker_recovery_preflight_attempts"
            )

        with self.assertRaisesRegex(
            DockerRecoveryPreflightAuditError,
            "unexpected or missing schema objects",
        ):
            SQLiteDockerRecoveryPreflightAuditJournal(db_path)


    def test_malformed_authoritative_worker_or_task_state_does_not_consume_approval(self):
        snapshot = self.queue.inspect_execution_ownership(self.task_id, self.worker_id)
        malformed_values = (
            replace(snapshot, worker_state=[]),
            replace(snapshot, task_status=[]),
        )
        for malformed in malformed_values:
            with self.subTest(snapshot=malformed):
                with patch.object(self.queue, "inspect_execution_ownership", return_value=malformed):
                    with self.assertRaises(DockerRecoveryPreflightError):
                        self.preflight()
                self.assert_approval_unconsumed()

if __name__ == "__main__":
    unittest.main()

