from datetime import datetime, timezone
from pathlib import Path
import tempfile
import unittest

from orchestrator.agents import Phase, WorkflowState
from orchestrator.approvals import ApprovalStage, SQLiteApprovalLedger, scope_fingerprint
from orchestrator.queue_acceptance import AcceptanceError, complete_accepted_task
from orchestrator.task_queue import QueueError, QueueStatus, SQLiteTaskQueue


VALID_HISTORY = ("intake", "planning", "specialist_work", "qa", "independent_review", "human_acceptance", "complete")


class QueueAcceptanceTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.queue = SQLiteTaskQueue(Path(self.temp.name) / "queue.sqlite")
        self.ledger = SQLiteApprovalLedger(Path(self.temp.name) / "approvals.sqlite")
        self.now = datetime.now(timezone.utc)
        self.queue.enqueue("task-1", {
            "project": "demo", "task": "Build a bounded feature",
            "allowed_paths": ["src/feature.py"],
        }, now=self.now)
        self.queue.claim_next("worker-1", lease_seconds=86_400, now=self.now)

    def tearDown(self):
        self.ledger.close()
        self.queue.close()
        self.temp.cleanup()

    def completed_workflow(self):
        return WorkflowState(
            phase=Phase.COMPLETE,
            history=VALID_HISTORY,
            human_plan_approved=True,
            human_implementation_approved=True,
            qa_passed=True,
            independent_review_passed=True,
            human_final_accepted=True,
        )

    def approve_final_acceptance(self):
        spec = self.queue.get("task-1").spec
        self.ledger.record_decision(
            "task-1", ApprovalStage.FINAL_ACCEPTANCE, "human-reviewer",
            scope_fingerprint(spec), True, now=self.now,
        )

    def test_incomplete_workflow_cannot_complete_queue_item(self):
        with self.assertRaises(AcceptanceError):
            complete_accepted_task(self.queue, "task-1", "worker-1", WorkflowState(), self.ledger)
        self.assertEqual(self.queue.get("task-1").status, QueueStatus.CLAIMED)

    def test_blocked_workflow_cannot_complete_queue_item(self):
        state = WorkflowState(phase=Phase.BLOCKED)
        with self.assertRaises(AcceptanceError):
            complete_accepted_task(self.queue, "task-1", "worker-1", state, self.ledger)
        self.assertEqual(self.queue.get("task-1").status, QueueStatus.CLAIMED)

    def test_final_acceptance_ledger_is_mandatory(self):
        with self.assertRaises(TypeError):
            complete_accepted_task(self.queue, "task-1", "worker-1", self.completed_workflow())

    def test_all_workflow_flags_without_durable_approval_cannot_complete(self):
        with self.assertRaises(AcceptanceError):
            complete_accepted_task(
                self.queue, "task-1", "worker-1", self.completed_workflow(), self.ledger
            )
        self.assertEqual(self.queue.get("task-1").status, QueueStatus.CLAIMED)

    def test_all_gates_and_exact_durable_final_approval_allow_completion(self):
        self.approve_final_acceptance()
        result = complete_accepted_task(
            self.queue, "task-1", "worker-1", self.completed_workflow(), self.ledger
        )
        self.assertEqual(result.status, QueueStatus.COMPLETED)
        self.assertIsNone(result.worker_id)

    def test_complete_phase_with_forged_or_incomplete_history_is_rejected(self):
        state = WorkflowState(
            phase=Phase.COMPLETE,
            human_plan_approved=True,
            human_implementation_approved=True,
            qa_passed=True,
            independent_review_passed=True,
            human_final_accepted=True,
        )
        self.approve_final_acceptance()
        with self.assertRaises(AcceptanceError):
            complete_accepted_task(self.queue, "task-1", "worker-1", state, self.ledger)
        self.assertEqual(self.queue.get("task-1").status, QueueStatus.CLAIMED)

    def test_claim_owner_is_still_required_after_durable_approval(self):
        self.approve_final_acceptance()
        with self.assertRaises(QueueError):
            complete_accepted_task(
                self.queue, "task-1", "another-worker", self.completed_workflow(), self.ledger
            )
        self.assertEqual(self.queue.get("task-1").status, QueueStatus.CLAIMED)

    def test_scope_change_invalidates_final_approval(self):
        self.approve_final_acceptance()
        self.queue.enqueue("task-2", {
            "project": "demo", "task": "Different task scope",
            "allowed_paths": ["src/feature.py"],
        }, now=self.now)
        with self.assertRaises(AcceptanceError):
            complete_accepted_task(self.queue, "task-2", "worker-1", self.completed_workflow(), self.ledger)


if __name__ == "__main__":
    unittest.main()
