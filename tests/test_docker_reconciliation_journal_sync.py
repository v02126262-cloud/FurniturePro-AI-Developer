import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier, Lock
from pathlib import Path

from orchestrator.docker_execution_reconciliation import (
    DockerLeaseCandidate, DockerLeaseReconciliationPlan, DockerLeaseRejection,
)
from orchestrator.execution_recovery_journal import SQLiteDockerRecoveryJournal
from orchestrator.reconciliation_journal_sync import journal_docker_lease_reconciliation_plan


class DockerReconciliationJournalSyncTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.path = Path(self.temp.name) / "recovery.sqlite"
        self.now_epoch = 1_798_500_000
        self.container_id = "a" * 64
        self.rejected_id = "b" * 64
        self.candidate = DockerLeaseCandidate(
            container_id=self.container_id,
            created_at=self.now_epoch - 7200,
            age_seconds=7200,
            task_id="task-audit-sync",
            worker_id="worker-old",
            lease_generation=3,
            worker_registration_generation=2,
            current_task_generation=4,
            current_worker_generation=3,
            current_worker_state="stopped",
            worker_heartbeat_fresh=False,
            reason="stopped_container_no_longer_matches_current_task_lease",
        )
        self.plan = DockerLeaseReconciliationPlan(
            daemon_id="daemon-A", dry_run=True,
            candidates=(self.candidate,),
            rejected=(DockerLeaseRejection(self.rejected_id, "active_lease"),),
            plan_fingerprint="c" * 64, actions=(),
        )

    def tearDown(self):
        self.temp.cleanup()

    def test_persists_candidate_and_rejection_with_generation_bound_execution_key(self):
        with SQLiteDockerRecoveryJournal(self.path) as journal:
            result = journal_docker_lease_reconciliation_plan(
                journal, self.plan, worker_id="journal-worker", now_epoch=self.now_epoch,
            )
            self.assertEqual(result.recorded_candidates, (self.candidate.task_id,))
            self.assertEqual(result.recorded_rejections, (self.rejected_id,))
            self.assertEqual(result.skipped, ())
            self.assertEqual(result.blocked, ())
            self.assertEqual(result.plan_fingerprint, self.plan.plan_fingerprint)

            import hashlib
            raw = (
                f"{self.candidate.task_id}\0{self.candidate.worker_id}\0"
                f"{self.candidate.lease_generation}\0{self.candidate.worker_registration_generation}"
            )
            execution_key = "docker-" + hashlib.sha256(raw.encode("utf-8")).hexdigest()
            events = journal.events(execution_key)
            self.assertEqual(
                [event.event_type for event in events],
                ["reserved", "candidate_recorded", "completed"],
            )
            payload = events[1].payload
            self.assertEqual(payload["container_lease_generation"], 3)
            self.assertEqual(payload["container_worker_registration_generation"], 2)
            self.assertEqual(payload["current_task_generation"], 4)
            self.assertEqual(payload["current_worker_generation"], 3)

    def test_replay_is_idempotently_skipped_after_terminal_audit(self):
        with SQLiteDockerRecoveryJournal(self.path) as journal:
            first = journal_docker_lease_reconciliation_plan(
                journal, self.plan, worker_id="journal-worker", now_epoch=self.now_epoch,
            )
            second = journal_docker_lease_reconciliation_plan(
                journal, self.plan, worker_id="journal-worker", now_epoch=self.now_epoch + 1,
            )
            self.assertEqual(len(first.recorded_candidates), 1)
            self.assertEqual(len(first.recorded_rejections), 1)
            self.assertEqual(len(second.skipped), 2)
            self.assertEqual(second.recorded_candidates, ())
            self.assertEqual(second.recorded_rejections, ())

    def test_two_connections_racing_same_plan_persist_one_copy_of_each_record(self):
        barrier = Barrier(2)
        open_lock = Lock()

        def synchronize(_):
            with open_lock:
                journal = SQLiteDockerRecoveryJournal(self.path)
            with journal:
                barrier.wait(timeout=10)
                return journal_docker_lease_reconciliation_plan(
                    journal, self.plan, worker_id="journal-worker",
                    now_epoch=self.now_epoch,
                )

        with ThreadPoolExecutor(max_workers=2) as pool:
            results = list(pool.map(synchronize, (1, 2)))

        self.assertEqual(sum(len(result.recorded_candidates) for result in results), 1)
        self.assertEqual(sum(len(result.recorded_rejections) for result in results), 1)
        self.assertEqual(sum(len(result.skipped) for result in results), 2)
        self.assertEqual(sum(len(result.blocked) for result in results), 0)

        identity = (
            f"{self.candidate.task_id}\0{self.candidate.worker_id}\0"
            f"{self.candidate.lease_generation}\0"
            f"{self.candidate.worker_registration_generation}"
        )
        execution_key = "docker-" + __import__("hashlib").sha256(
            identity.encode("utf-8")
        ).hexdigest()
        with SQLiteDockerRecoveryJournal(self.path) as journal:
            self.assertEqual(
                [event.event_type for event in journal.events(execution_key)],
                ["reserved", "candidate_recorded", "completed"],
            )

    def test_old_generation_evidence_cannot_authorize_new_generation_completion(self):
        import hashlib

        identity = (
            f"{self.candidate.task_id}\0{self.candidate.worker_id}\0"
            f"{self.candidate.lease_generation}\0{self.candidate.worker_registration_generation}"
        )
        execution_key = "docker-" + hashlib.sha256(identity.encode("utf-8")).hexdigest()
        payload = {
            "daemon_id": self.plan.daemon_id,
            "plan_fingerprint": self.plan.plan_fingerprint,
            "container_id": self.candidate.container_id,
            "container_created_at": self.candidate.created_at,
            "container_age_seconds": self.candidate.age_seconds,
            "task_id": self.candidate.task_id,
            "worker_id": self.candidate.worker_id,
            "container_lease_generation": self.candidate.lease_generation,
            "container_worker_registration_generation": self.candidate.worker_registration_generation,
            "current_task_generation": self.candidate.current_task_generation,
            "current_worker_generation": self.candidate.current_worker_generation,
            "current_worker_state": self.candidate.current_worker_state,
            "worker_heartbeat_fresh": self.candidate.worker_heartbeat_fresh,
            "reason": self.candidate.reason,
        }
        with SQLiteDockerRecoveryJournal(self.path) as journal:
            first = journal.claim(
                execution_key, self.container_id, "journal-worker",
                now_epoch=self.now_epoch, lease_seconds=30,
            )
            self.assertIsNotNone(first)
            journal.record(
                first, "candidate_recorded", payload=payload,
                now_epoch=self.now_epoch + 1,
            )

            # The first owner expires. A later owner completes the execution
            # without recording evidence for its own generation.
            second = journal.claim(
                execution_key, self.container_id, "replacement-worker",
                now_epoch=self.now_epoch + 31, lease_seconds=30,
            )
            self.assertIsNotNone(second)
            self.assertEqual(second.generation, first.generation + 1)
            journal.finish(
                second, outcome="completed", now_epoch=self.now_epoch + 32,
                reason="completion without generation-local evidence",
            )

            replay = journal_docker_lease_reconciliation_plan(
                journal, self.plan, worker_id="journal-worker",
                now_epoch=self.now_epoch + 33,
            )

            self.assertEqual(replay.skipped, ())
            self.assertEqual(replay.blocked, (execution_key,))
            self.assertEqual(replay.recorded_candidates, ())
            self.assertEqual(replay.recorded_rejections, (self.rejected_id,))
            history = journal.events(execution_key)
            self.assertEqual(
                [event.event_type for event in history],
                ["reserved", "candidate_recorded", "lease_expired", "reserved", "completed"],
            )

    def test_changed_evidence_for_same_generation_is_reported_as_conflict(self):
        with SQLiteDockerRecoveryJournal(self.path) as journal:
            first = journal_docker_lease_reconciliation_plan(
                journal, self.plan, worker_id="journal-worker", now_epoch=self.now_epoch,
            )
            self.assertEqual(len(first.recorded_candidates), 1)

            changed_candidate = DockerLeaseCandidate(
                **{**self.candidate.__dict__, "reason": "changed assessment"}
            )
            changed_plan = DockerLeaseReconciliationPlan(
                daemon_id=self.plan.daemon_id, dry_run=True,
                candidates=(changed_candidate,), rejected=(),
                plan_fingerprint="d" * 64, actions=(),
            )
            replay = journal_docker_lease_reconciliation_plan(
                journal, changed_plan, worker_id="journal-worker",
                now_epoch=self.now_epoch + 1,
            )

            self.assertEqual(replay.skipped, ())
            self.assertEqual(replay.blocked, (
                "docker-" + __import__("hashlib").sha256(
                    (
                        f"{self.candidate.task_id}\0{self.candidate.worker_id}\0"
                        f"{self.candidate.lease_generation}\0"
                        f"{self.candidate.worker_registration_generation}"
                    ).encode("utf-8")
                ).hexdigest(),
            ))
            events = journal.events(replay.blocked[0])
            self.assertEqual(
                [event.event_type for event in events],
                ["reserved", "candidate_recorded", "completed"],
            )
            self.assertEqual(events[1].payload["reason"], self.candidate.reason)

    def test_replay_with_extra_conflicting_evidence_is_blocked(self):
        import hashlib

        identity = (
            f"{self.candidate.task_id}\\0{self.candidate.worker_id}\\0"
            f"{self.candidate.lease_generation}\\0{self.candidate.worker_registration_generation}"
        )
        execution_key = "docker-" + hashlib.sha256(identity.encode("utf-8")).hexdigest()
        payload = {
            "daemon_id": self.plan.daemon_id,
            "plan_fingerprint": self.plan.plan_fingerprint,
            "container_id": self.candidate.container_id,
            "container_created_at": self.candidate.created_at,
            "container_age_seconds": self.candidate.age_seconds,
            "task_id": self.candidate.task_id,
            "worker_id": self.candidate.worker_id,
            "container_lease_generation": self.candidate.lease_generation,
            "container_worker_registration_generation": self.candidate.worker_registration_generation,
            "current_task_generation": self.candidate.current_task_generation,
            "current_worker_generation": self.candidate.current_worker_generation,
            "current_worker_state": self.candidate.current_worker_state,
            "worker_heartbeat_fresh": self.candidate.worker_heartbeat_fresh,
            "reason": self.candidate.reason,
        }
        with SQLiteDockerRecoveryJournal(self.path) as journal:
            claim = journal.claim(
                execution_key, self.container_id, "journal-worker",
                now_epoch=self.now_epoch,
            )
            journal.record(
                claim, "candidate_recorded", payload=payload,
                now_epoch=self.now_epoch + 1,
            )
            journal.record(
                claim, "rejected_recorded",
                payload={"reason": "contradictory evidence"},
                now_epoch=self.now_epoch + 1,
            )
            journal.finish(
                claim, outcome="completed", now_epoch=self.now_epoch + 1,
                reason="conflicting evidence fixture",
            )

            replay = journal_docker_lease_reconciliation_plan(
                journal, self.plan, worker_id="journal-worker",
                now_epoch=self.now_epoch + 2,
            )
            self.assertIn(execution_key, replay.blocked)
            self.assertNotIn(execution_key, replay.skipped)

    def test_completed_row_without_terminal_event_is_reported_as_conflict(self):
        with SQLiteDockerRecoveryJournal(self.path) as journal:
            identity = (
                f"{self.candidate.task_id}\0{self.candidate.worker_id}\0"
                f"{self.candidate.lease_generation}\0"
                f"{self.candidate.worker_registration_generation}"
            )
            execution_key = "docker-" + __import__("hashlib").sha256(
                identity.encode("utf-8")
            ).hexdigest()
            claim = journal.claim(
                execution_key, self.container_id, "journal-worker",
                now_epoch=self.now_epoch,
            )
            payload = {
                "daemon_id": self.plan.daemon_id,
                "plan_fingerprint": self.plan.plan_fingerprint,
                "container_id": self.candidate.container_id,
                "container_created_at": self.candidate.created_at,
                "container_age_seconds": self.candidate.age_seconds,
                "task_id": self.candidate.task_id,
                "worker_id": self.candidate.worker_id,
                "container_lease_generation": self.candidate.lease_generation,
                "container_worker_registration_generation": self.candidate.worker_registration_generation,
                "current_task_generation": self.candidate.current_task_generation,
                "current_worker_generation": self.candidate.current_worker_generation,
                "current_worker_state": self.candidate.current_worker_state,
                "worker_heartbeat_fresh": self.candidate.worker_heartbeat_fresh,
                "reason": self.candidate.reason,
            }
            journal.record(
                claim, "candidate_recorded", payload=payload,
                now_epoch=self.now_epoch + 1,
            )
            journal._db.execute(
                "UPDATE docker_recovery_executions SET status='completed',"
                "worker_id=NULL,lease_until=NULL WHERE execution_id=?",
                (execution_key,),
            )

            result = journal_docker_lease_reconciliation_plan(
                journal, self.plan, worker_id="journal-worker",
                now_epoch=self.now_epoch + 2,
            )
            self.assertIn(execution_key, result.blocked)
            self.assertNotIn(execution_key, result.skipped)

    def test_previously_blocked_execution_is_not_reported_as_successful_skip(self):
        with SQLiteDockerRecoveryJournal(self.path) as journal:
            identity = (
                f"{self.candidate.task_id}\0{self.candidate.worker_id}\0"
                f"{self.candidate.lease_generation}\0"
                f"{self.candidate.worker_registration_generation}"
            )
            execution_key = "docker-" + __import__("hashlib").sha256(
                identity.encode("utf-8")
            ).hexdigest()
            claim = journal.claim(
                execution_key, self.container_id, "journal-worker",
                now_epoch=self.now_epoch,
            )
            journal.finish(
                claim, outcome="blocked", now_epoch=self.now_epoch + 1,
                reason="previous sync failure",
            )
            result = journal_docker_lease_reconciliation_plan(
                journal, self.plan, worker_id="journal-worker",
                now_epoch=self.now_epoch + 2,
            )
            self.assertEqual(result.skipped, ())
            self.assertEqual(result.blocked, (execution_key,))

    def test_new_execution_generation_uses_a_distinct_journal_identity(self):
        with SQLiteDockerRecoveryJournal(self.path) as journal:
            journal_docker_lease_reconciliation_plan(
                journal, self.plan, worker_id="journal-worker", now_epoch=self.now_epoch,
            )
            newer = DockerLeaseCandidate(
                **{**self.candidate.__dict__, "lease_generation": 4}
            )
            changed = DockerLeaseReconciliationPlan(
                daemon_id=self.plan.daemon_id, dry_run=True,
                candidates=(newer,), rejected=(), plan_fingerprint="d" * 64, actions=(),
            )
            result = journal_docker_lease_reconciliation_plan(
                journal, changed, worker_id="journal-worker", now_epoch=self.now_epoch + 2,
            )
            self.assertEqual(result.recorded_candidates, (self.candidate.task_id,))
            self.assertEqual(result.skipped, ())

    def test_rejects_noncanonical_plan_before_writing(self):
        invalid = DockerLeaseReconciliationPlan(
            daemon_id="daemon-A", dry_run=True, candidates=(), rejected=(),
            plan_fingerprint="not-a-digest", actions=(),
        )
        with SQLiteDockerRecoveryJournal(self.path) as journal:
            with self.assertRaises(Exception):
                journal_docker_lease_reconciliation_plan(
                    journal, invalid, worker_id="journal-worker", now_epoch=self.now_epoch,
                )


if __name__ == "__main__":
    unittest.main()
