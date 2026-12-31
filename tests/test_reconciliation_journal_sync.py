import tempfile
import unittest
from pathlib import Path

from orchestrator.docker_orphan_reconciliation import (
    APP_LABEL, APP_NAMESPACE, EXECUTION_LABEL, NAMESPACE_LABEL,
    ContainerInventoryItem, plan_orphan_reconciliation,
)
from orchestrator.execution_recovery_journal import SQLiteDockerRecoveryJournal
from orchestrator.reconciliation_journal_sync import journal_reconciliation_plan


class ReconciliationJournalSyncTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.journal = SQLiteDockerRecoveryJournal(Path(self.temp.name) / "journal.sqlite")
        self.now = 2_000_000

    def tearDown(self):
        self.journal.close()
        self.temp.cleanup()

    def make_plan(self):
        candidate = ContainerInventoryItem(
            "a" * 64,
            {APP_LABEL: "true", NAMESPACE_LABEL: APP_NAMESPACE, EXECUTION_LABEL: "exec-candidate"},
            "exited", self.now - 7200, "daemon-test",
        )
        rejected = ContainerInventoryItem(
            "b" * 64, {}, "exited", self.now - 7200, "daemon-test",
        )
        return plan_orphan_reconciliation(
            [candidate, rejected], expected_daemon_id="daemon-test",
            now_epoch=self.now,
        )

    def test_candidate_and_rejection_are_recorded_in_one_audit_pass(self):
        result = journal_reconciliation_plan(
            self.journal, self.make_plan(), worker_id="planner-1", now_epoch=self.now,
        )
        self.assertEqual(result.recorded_candidates, ("exec-candidate",))
        self.assertEqual(result.recorded_rejections, ("b" * 64,))
        self.assertEqual(result.skipped, ())
        self.assertEqual(result.blocked, ())
        self.assertEqual(
            [event.event_type for event in self.journal.events("exec-candidate")],
            ["reserved", "candidate_recorded", "completed"],
        )

    def test_replaying_same_plan_is_idempotently_skipped(self):
        plan = self.make_plan()
        first = journal_reconciliation_plan(
            self.journal, plan, worker_id="planner-1", now_epoch=self.now,
        )
        second = journal_reconciliation_plan(
            self.journal, plan, worker_id="planner-2", now_epoch=self.now + 1,
        )
        self.assertEqual(len(first.recorded_candidates), 1)
        self.assertEqual(len(second.skipped), 2)
        self.assertEqual(second.recorded_candidates, ())
        self.assertEqual(len(self.journal.events("exec-candidate")), 3)


    def test_replay_with_same_execution_and_container_but_changed_evidence_is_blocked(self):
        plan = self.make_plan()
        first = journal_reconciliation_plan(
            self.journal, plan, worker_id="planner-1", now_epoch=self.now,
        )
        self.assertEqual(first.recorded_candidates, ("exec-candidate",))
        candidate = plan.candidates[0]
        changed_candidate = type(candidate)(
            candidate.container_id, candidate.execution_id,
            candidate.age_seconds + 1, "changed-reason",
        )
        conflicting = type(plan)(
            plan.daemon_id, True, (changed_candidate,), plan.rejected, (),
        )
        replay = journal_reconciliation_plan(
            self.journal, conflicting, worker_id="planner-2", now_epoch=self.now + 1,
        )
        self.assertIn("exec-candidate", replay.blocked)
        self.assertNotIn("exec-candidate", replay.skipped)

    def test_replay_with_extra_conflicting_evidence_is_blocked(self):
        import hashlib
        import json

        plan = self.make_plan()
        candidate = plan.candidates[0]
        canonical = {
            "daemon_id": plan.daemon_id,
            "candidates": [{
                "container_id": candidate.container_id,
                "execution_id": candidate.execution_id,
                "age_seconds": candidate.age_seconds,
                "reason": candidate.reason,
            }],
            "rejected": [{
                "container_id": item.container_id,
                "reason": item.reason,
            } for item in plan.rejected],
        }
        fingerprint = hashlib.sha256(json.dumps(
            canonical, sort_keys=True, separators=(",", ":"), ensure_ascii=True,
        ).encode("utf-8")).hexdigest()
        claim = self.journal.claim(
            candidate.execution_id, candidate.container_id, "planner-1",
            now_epoch=self.now,
        )
        expected_payload = {
            "daemon_id": plan.daemon_id,
            "plan_fingerprint": fingerprint,
            "age_seconds": candidate.age_seconds,
            "reason": candidate.reason,
        }
        self.journal.record(
            claim, "candidate_recorded", payload=expected_payload,
            now_epoch=self.now,
        )
        self.journal.record(
            claim, "rejected_recorded",
            payload={"reason": "contradictory evidence"},
            now_epoch=self.now,
        )
        self.journal.finish(
            claim, outcome="completed", now_epoch=self.now,
            reason="conflicting evidence fixture",
        )

        replay = journal_reconciliation_plan(
            self.journal, plan, worker_id="planner-2", now_epoch=self.now + 1,
        )
        self.assertIn(candidate.execution_id, replay.blocked)
        self.assertNotIn(candidate.execution_id, replay.skipped)

    def test_mutating_or_non_dry_run_plan_is_rejected(self):
        plan = self.make_plan()
        invalid = type(plan)(plan.daemon_id, False, plan.candidates, plan.rejected, ())
        with self.assertRaises(Exception):
            journal_reconciliation_plan(
                self.journal, invalid, worker_id="planner-1", now_epoch=self.now,
            )
        invalid_actions = type(plan)(plan.daemon_id, True, plan.candidates, plan.rejected, ("remove",))
        with self.assertRaises(Exception):
            journal_reconciliation_plan(
                self.journal, invalid_actions, worker_id="planner-1", now_epoch=self.now,
            )

    def test_malformed_container_id_rejection_is_still_audited_safely(self):
        malformed = ContainerInventoryItem(
            "<not-a-docker-id>", {}, "exited", self.now - 7200, "daemon-test",
        )
        plan = plan_orphan_reconciliation(
            [malformed], expected_daemon_id="daemon-test", now_epoch=self.now,
        )
        result = journal_reconciliation_plan(
            self.journal, plan, worker_id="planner-1", now_epoch=self.now,
        )
        self.assertEqual(result.recorded_rejections, ("<not-a-docker-id>",))
        self.assertEqual(result.blocked, ())

    def test_same_execution_cannot_be_rebound_during_plan_sync(self):
        plan = self.make_plan()
        journal_reconciliation_plan(self.journal, plan, worker_id="planner-1", now_epoch=self.now)
        conflicting = type(plan)(
            plan.daemon_id, True,
            (type(plan.candidates[0])("c" * 64, "exec-candidate", 8000, "changed"),),
            (), (),
        )
        replay = journal_reconciliation_plan(
            self.journal, conflicting, worker_id="planner-2", now_epoch=self.now + 1,
        )
        self.assertEqual(replay.blocked, ("exec-candidate",))


if __name__ == "__main__":
    unittest.main()
