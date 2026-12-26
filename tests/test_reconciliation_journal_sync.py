import tempfile
import unittest
from pathlib import Path

from orchestrator.docker_orphan_reconciliation import (
    APP_LABEL, APP_NAMESPACE, EXECUTION_LABEL, NAMESPACE_LABEL,
    ContainerInventoryItem, plan_orphan_reconciliation,
)
from orchestrator.execution_recovery_journal import RecoveryJournalError, SQLiteDockerRecoveryJournal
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
            "exited", self.now - 7200, "daemon-test", self.now - 7200,
        )
        rejected = ContainerInventoryItem(
            "b" * 64, {}, "exited", self.now - 7200, "daemon-test",
        )
        return plan_orphan_reconciliation(
            [candidate, rejected], expected_daemon_id="daemon-test",
            now_epoch=self.now,
        )

    def test_empty_plan_still_validates_worker_time_and_lease_metadata(self):
        empty = plan_orphan_reconciliation(
            [], expected_daemon_id="daemon-test", now_epoch=self.now,
        )
        invalid_calls = (
            {"worker_id": "bad worker", "now_epoch": self.now, "lease_seconds": 300},
            {"worker_id": "planner-1", "now_epoch": -1, "lease_seconds": 300},
            {"worker_id": "planner-1", "now_epoch": self.now, "lease_seconds": 5},
            {"worker_id": "planner-1", "now_epoch": True, "lease_seconds": 300},
            {"worker_id": "planner-1", "now_epoch": 2**63, "lease_seconds": 300},
        )
        for kwargs in invalid_calls:
            with self.subTest(kwargs=kwargs):
                with self.assertRaises(RecoveryJournalError):
                    journal_reconciliation_plan(
                        self.journal, empty, **kwargs,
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
