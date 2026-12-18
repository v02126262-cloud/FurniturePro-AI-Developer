import sqlite3
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path

from orchestrator.approvals import (
    ApprovalError, ApprovalStage, SQLiteApprovalLedger, scope_fingerprint,
)
from orchestrator.task_contract import TaskSpec


class SQLiteApprovalLedgerTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.path = Path(self.temp.name) / "approvals.sqlite"
        self.spec = TaskSpec("Implement a bounded feature", "AI Developer", ("src/feature.py",))
        self.digest = scope_fingerprint(self.spec)
        self.now = datetime(2026, 12, 18, 12, 0, tzinfo=timezone.utc)

    def tearDown(self):
        self.temp.cleanup()

    def test_records_and_persists_approval_for_exact_scope(self):
        with SQLiteApprovalLedger(self.path) as ledger:
            record = ledger.record_decision(
                "task-1", ApprovalStage.PLAN, "human-reviewer",
                self.digest, True, now=self.now,
            )
            self.assertTrue(record.approved)
            ledger.require_approved("task-1", ApprovalStage.PLAN, self.digest)
        with SQLiteApprovalLedger(self.path) as reopened:
            self.assertTrue(reopened.is_approved("task-1", ApprovalStage.PLAN, self.digest))

    def test_rejection_supersedes_earlier_approval(self):
        with SQLiteApprovalLedger(self.path) as ledger:
            ledger.record_decision("task-2", ApprovalStage.IMPLEMENTATION, "reviewer", self.digest, True, now=self.now)
            ledger.record_decision("task-2", ApprovalStage.IMPLEMENTATION, "reviewer", self.digest, False, now=self.now)
            self.assertFalse(ledger.is_approved("task-2", ApprovalStage.IMPLEMENTATION, self.digest))
            with self.assertRaises(ApprovalError):
                ledger.require_approved("task-2", ApprovalStage.IMPLEMENTATION, self.digest)

    def test_changed_scope_invalidates_approval(self):
        changed = scope_fingerprint(TaskSpec("Different task", "AI Developer", ("src/feature.py",)))
        with SQLiteApprovalLedger(self.path) as ledger:
            ledger.record_decision("task-3", ApprovalStage.PLAN, "reviewer", self.digest, True, now=self.now)
            self.assertFalse(ledger.is_approved("task-3", ApprovalStage.PLAN, changed))

    def test_latest_decision_is_stage_specific(self):
        with SQLiteApprovalLedger(self.path) as ledger:
            ledger.record_decision("task-4", ApprovalStage.PLAN, "reviewer", self.digest, True, now=self.now)
            self.assertFalse(ledger.is_approved("task-4", ApprovalStage.FINAL_ACCEPTANCE, self.digest))

    def test_approval_events_cannot_be_updated_or_deleted(self):
        with SQLiteApprovalLedger(self.path) as ledger:
            ledger.record_decision("task-5", ApprovalStage.PLAN, "reviewer", self.digest, True, now=self.now)
        with sqlite3.connect(self.path) as connection:
            with self.assertRaises(sqlite3.IntegrityError):
                connection.execute("UPDATE approval_events SET actor_id='tampered'")
            with self.assertRaises(sqlite3.IntegrityError):
                connection.execute("DELETE FROM approval_events")

    def test_invalid_inputs_and_naive_time_are_rejected(self):
        with SQLiteApprovalLedger(self.path) as ledger:
            with self.assertRaises(ApprovalError):
                ledger.record_decision("../task", ApprovalStage.PLAN, "reviewer", self.digest, True)
            with self.assertRaises(ApprovalError):
                ledger.record_decision("task-6", ApprovalStage.PLAN, "reviewer", "bad-digest", True)
            with self.assertRaises(ApprovalError):
                ledger.record_decision("task-6", ApprovalStage.PLAN, "reviewer", self.digest, 1)
            with self.assertRaises(ApprovalError):
                ledger.record_decision(
                    "task-6", ApprovalStage.PLAN, "reviewer", self.digest, True,
                    now=datetime(2026, 12, 18),
                )


if __name__ == "__main__":
    unittest.main()
