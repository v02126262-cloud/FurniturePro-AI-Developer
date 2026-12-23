import tempfile
import threading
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

    def test_latest_deny_supersedes_prior_approval_for_dispatch(self):
        request = self.approve_pending()
        self.approvals.record_decision(
            request.remediation_id, ApprovalStage.IMPLEMENTATION,
            "human-reviewer", scope_fingerprint(TaskSpec(
                request.prompt, request.project, request.allowed_paths,
            )), False,
        )
        self.store.save_cycle(self.cycle)
        with self.assertRaises(RemediationStoreError):
            self.store.dispatch_approved_request(
                self.cycle.parent_task_id, request.remediation_id,
                self.approvals, self.queue,
            )
        self.assertIsNone(self.queue.get(request.remediation_id))
        self.assertIsNone(self.store.dispatch_receipt(request.remediation_id))

    def test_dispatch_requires_all_adapters_to_share_one_database(self):
        request = self.approve_pending()
        self.store.save_cycle(self.cycle)
        other_queue = SQLiteTaskQueue(Path(self.temp.name) / "other.sqlite")
        try:
            with self.assertRaises(RemediationStoreError):
                self.store.dispatch_approved_request(
                    self.cycle.parent_task_id, request.remediation_id,
                    self.approvals, other_queue,
                )
            self.assertIsNone(other_queue.get(request.remediation_id))
            self.assertIsNone(self.store.dispatch_receipt(request.remediation_id))
        finally:
            other_queue.close()

    def test_concurrent_deny_waits_until_atomic_dispatch_commits(self):
        request = self.approve_pending()
        self.store.save_cycle(self.cycle)
        entered_insert = threading.Event()
        release_insert = threading.Event()
        deny_started = threading.Event()
        deny_finished = threading.Event()
        deny_was_blocked = []
        errors = []

        def pause_dispatch():
            entered_insert.set()
            if not release_insert.wait(timeout=5):
                raise RuntimeError("test dispatch gate timed out")

        self.store._connection.create_function("pause_dispatch", 0, pause_dispatch)
        self.store._connection.execute(
            """CREATE TRIGGER pause_remediation_dispatch
               BEFORE INSERT ON queued_tasks
               BEGIN SELECT pause_dispatch(); END"""
        )

        def deny():
            ledger = SQLiteApprovalLedger(self.db)
            deny_started.set()
            try:
                ledger.record_decision(
                    request.remediation_id, ApprovalStage.IMPLEMENTATION,
                    "human-reviewer",
                    scope_fingerprint(TaskSpec(
                        request.prompt, request.project, request.allowed_paths,
                    )),
                    False,
                )
            except Exception as exc:
                errors.append(exc)
            finally:
                ledger.close()
                deny_finished.set()

        def race_controller():
            if not entered_insert.wait(timeout=3):
                errors.append(AssertionError("dispatch did not reach the protected insert"))
                release_insert.set()
                return
            deny_thread = threading.Thread(target=deny)
            deny_thread.start()
            if not deny_started.wait(timeout=3):
                errors.append(AssertionError("concurrent DENY writer did not start"))
            deny_was_blocked.append(not deny_finished.wait(timeout=0.1))
            release_insert.set()
            deny_thread.join(timeout=5)
            if deny_thread.is_alive():
                errors.append(AssertionError("concurrent DENY writer did not finish"))

        controller = threading.Thread(target=race_controller)
        controller.start()
        queued = self.store.dispatch_approved_request(
            self.cycle.parent_task_id, request.remediation_id,
            self.approvals, self.queue,
        )
        controller.join(timeout=6)
        self.assertFalse(controller.is_alive())
        self.assertEqual([], errors)
        self.assertEqual([True], deny_was_blocked)
        self.assertEqual(request.remediation_id, queued.task_id)
        self.assertIsNotNone(self.store.dispatch_receipt(request.remediation_id))
        self.assertFalse(self.approvals.latest(
            request.remediation_id, ApprovalStage.IMPLEMENTATION,
        ).approved)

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


    def test_concurrent_cycle_update_waits_until_atomic_dispatch_commits(self):
        request = self.approve_pending()
        self.store.save_cycle(self.cycle)
        entered_insert = threading.Event()
        release_insert = threading.Event()
        writer_ready = threading.Event()
        start_update = threading.Event()
        update_finished = threading.Event()
        update_was_blocked = []
        errors = []

        def pause_dispatch():
            entered_insert.set()
            if not release_insert.wait(timeout=5):
                raise RuntimeError("test dispatch gate timed out")

        self.store._connection.create_function("pause_dispatch", 0, pause_dispatch)
        self.store._connection.execute(
            """CREATE TRIGGER pause_cycle_dispatch
               BEFORE INSERT ON queued_tasks
               BEGIN SELECT pause_dispatch(); END"""
        )

        terminal = replace(
            self.cycle, status=CycleStatus.PASSED, latest_audit_passed=True,
        )

        def update_cycle():
            cycle_store = SQLiteRemediationStore(self.db)
            writer_ready.set()
            try:
                if not start_update.wait(timeout=5):
                    raise AssertionError("cycle update was never released by controller")
                cycle_store.save_cycle(terminal, expected_revision=1)
            except Exception as exc:
                errors.append(exc)
            finally:
                cycle_store.close()
                update_finished.set()

        writer = threading.Thread(target=update_cycle)
        writer.start()
        self.assertTrue(writer_ready.wait(timeout=3))

        def race_controller():
            if not entered_insert.wait(timeout=3):
                errors.append(AssertionError("dispatch did not reach the protected insert"))
                release_insert.set()
                return
            start_update.set()
            update_was_blocked.append(not update_finished.wait(timeout=0.1))
            release_insert.set()
            writer.join(timeout=5)
            if writer.is_alive():
                errors.append(AssertionError("concurrent cycle writer did not finish"))

        controller = threading.Thread(target=race_controller)
        controller.start()
        queued = self.store.dispatch_approved_request(
            self.cycle.parent_task_id, request.remediation_id,
            self.approvals, self.queue,
        )
        controller.join(timeout=6)
        self.assertFalse(controller.is_alive())
        self.assertFalse(writer.is_alive())
        self.assertEqual([], errors)
        self.assertEqual([True], update_was_blocked)
        self.assertEqual(request.remediation_id, queued.task_id)
        self.assertIsNotNone(self.store.dispatch_receipt(request.remediation_id))
        persisted, revision = self.store.load_cycle(self.cycle.parent_task_id)
        self.assertEqual(2, revision)
        self.assertEqual(CycleStatus.PASSED, persisted.status)


if __name__ == "__main__":
    unittest.main()
