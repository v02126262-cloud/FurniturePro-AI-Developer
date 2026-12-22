import tempfile
import unittest
from dataclasses import replace
from pathlib import Path

from orchestrator.approvals import ApprovalError, ApprovalStage, SQLiteApprovalLedger, scope_fingerprint
from orchestrator.audit_handoff import coordinate_independent_audit
from orchestrator.dispatcher import Artifact, TaskRun, create_run
from orchestrator.agents import Phase, Role, WorkflowState
from orchestrator.remediation_cycle import CycleStatus, create_remediation_cycle
from orchestrator.remediation_store import RemediationStoreError, SQLiteRemediationStore
from orchestrator.task_contract import TaskSpec
from orchestrator.task_queue import SQLiteTaskQueue


class DurableRemediationStoreTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.db = Path(self.temp.name) / "shared.sqlite"
        self.spec = TaskSpec("Implement strict parser", "test", ("src/parser.py", "tests/test_parser.py"))
        base = create_run(self.spec, "parent-001")
        artifacts = (
            Artifact("1", "parent-001", Role.TECHNICAL_LEAD, "acceptance_criteria",
                     "Reject malformed input.", Phase.PLANNING),
            Artifact("2", "parent-001", Role.SPECIALIST_ENGINEER, "implementation_proposal",
                     "Implement strict parser.", Phase.SPECIALIST_WORK),
            Artifact("3", "parent-001", Role.SPECIALIST_ENGINEER, "changed_file_list",
                     "- src/parser.py", Phase.SPECIALIST_WORK),
            Artifact("4", "parent-001", Role.QA_ENGINEER, "test_evidence",
                     "Initial tests executed.", Phase.QA),
        )
        run = TaskRun(base.task_id, base.spec,
                      WorkflowState(phase=Phase.INDEPENDENT_REVIEW),
                      base.assignments, artifacts)
        handoff = coordinate_independent_audit(
            run, observed_changed_paths=("src/parser.py",),
            qa_passed=False, workspace_audit_passed=True,
        )
        self.cycle = create_remediation_cycle(spec=self.spec, handoff=handoff)
        self.store = SQLiteRemediationStore(self.db)
        self.queue = SQLiteTaskQueue(self.db)
        self.approvals = SQLiteApprovalLedger(self.db)

    def tearDown(self):
        self.approvals.close()
        self.queue.close()
        self.store.close()
        self.temp.cleanup()

    def approve_pending(self):
        request = self.cycle.attempts[-1]
        child_spec = TaskSpec(request.prompt, request.project, request.allowed_paths)
        self.approvals.record_decision(
            request.remediation_id, ApprovalStage.IMPLEMENTATION,
            "human-reviewer", scope_fingerprint(child_spec), True,
        )
        return request

    def test_cycle_survives_reopen_with_digest_verified_snapshot(self):
        revision = self.store.save_cycle(self.cycle)
        self.assertEqual(1, revision)
        self.store.close()
        self.store = SQLiteRemediationStore(self.db)
        loaded, loaded_revision = self.store.load_cycle(self.cycle.parent_task_id)
        self.assertEqual(self.cycle, loaded)
        self.assertEqual(1, loaded_revision)
        self.assertLessEqual(len(self.cycle.attempts[-1].prompt), 4_000)

    def test_exact_snapshot_retry_is_idempotent_after_lost_response(self):
        self.assertEqual(1, self.store.save_cycle(self.cycle, expected_revision=0))
        self.assertEqual(1, self.store.save_cycle(self.cycle, expected_revision=0))

    def test_revision_compare_and_swap_rejects_stale_changed_snapshot(self):
        self.store.save_cycle(self.cycle)
        request = replace(self.cycle.attempts[-1], prompt="changed approved task")
        changed = replace(self.cycle, attempts=(request,))
        with self.assertRaises(RemediationStoreError):
            self.store.save_cycle(changed, expected_revision=0)

    def test_saved_attempt_payload_cannot_be_rewritten_at_current_revision(self):
        self.store.save_cycle(self.cycle)
        request = replace(self.cycle.attempts[-1], prompt="rewritten approved task")
        changed = replace(self.cycle, attempts=(request,))
        with self.assertRaises(RemediationStoreError):
            self.store.save_cycle(changed, expected_revision=1)

    def test_terminal_cycle_cannot_be_reopened(self):
        self.store.save_cycle(self.cycle)
        terminal = replace(
            self.cycle, status=CycleStatus.PASSED, latest_audit_passed=True,
        )
        self.assertEqual(2, self.store.save_cycle(terminal, expected_revision=1))
        with self.assertRaises(RemediationStoreError):
            self.store.save_cycle(self.cycle, expected_revision=2)

    def test_dispatch_requires_exact_human_approval(self):
        request = self.cycle.attempts[-1]
        self.store.save_cycle(self.cycle)
        with self.assertRaises(RemediationStoreError):
            self.store.dispatch_approved_request(
                self.cycle.parent_task_id, request.remediation_id,
                self.approvals, self.queue,
            )
        self.assertIsNone(self.queue.get(request.remediation_id))

    def test_dispatch_creates_only_pending_scoped_queue_task(self):
        request = self.approve_pending()
        self.store.save_cycle(self.cycle)
        queued = self.store.dispatch_approved_request(
            self.cycle.parent_task_id, request.remediation_id,
            self.approvals, self.queue,
        )
        self.assertEqual(request.remediation_id, queued.task_id)
        self.assertEqual(request.prompt, queued.spec.task)
        self.assertEqual(request.allowed_paths, queued.spec.allowed_paths)
        self.assertEqual("pending", queued.status.value)
        self.assertIsNotNone(self.store.dispatch_receipt(request.remediation_id))

    def test_retry_after_success_is_idempotent(self):
        request = self.approve_pending()
        self.store.save_cycle(self.cycle)
        first = self.store.dispatch_approved_request(
            self.cycle.parent_task_id, request.remediation_id,
            self.approvals, self.queue,
        )
        second = self.store.dispatch_approved_request(
            self.cycle.parent_task_id, request.remediation_id,
            self.approvals, self.queue,
        )
        self.assertEqual(first, second)
        self.assertEqual(1, len(self.queue.events_for(request.remediation_id)))

    def test_reconciles_enqueue_committed_before_receipt(self):
        request = self.approve_pending()
        self.store.save_cycle(self.cycle)
        self.queue.enqueue(request.remediation_id, {
            "task": request.prompt,
            "project": request.project,
            "allowed_paths": list(request.allowed_paths),
        })
        queued = self.store.dispatch_approved_request(
            self.cycle.parent_task_id, request.remediation_id,
            self.approvals, self.queue,
        )
        self.assertEqual(request.remediation_id, queued.task_id)
        self.assertIsNotNone(self.store.dispatch_receipt(request.remediation_id))

    def test_rejects_approval_for_different_scope(self):
        request = self.cycle.attempts[-1]
        wrong = TaskSpec("different remediation", request.project, request.allowed_paths)
        self.approvals.record_decision(
            request.remediation_id, ApprovalStage.IMPLEMENTATION,
            "human-reviewer", scope_fingerprint(wrong), True,
        )
        self.store.save_cycle(self.cycle)
        with self.assertRaises(RemediationStoreError):
            self.store.dispatch_approved_request(
                self.cycle.parent_task_id, request.remediation_id,
                self.approvals, self.queue,
            )
        self.assertIsNone(self.queue.get(request.remediation_id))


if __name__ == "__main__":
    unittest.main()
