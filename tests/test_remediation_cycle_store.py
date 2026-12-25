from dataclasses import replace
from datetime import datetime, timezone
import sqlite3
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from orchestrator.approvals import ApprovalStage, SQLiteApprovalLedger, scope_fingerprint
from orchestrator.agents import Phase, Role, WorkflowState
from orchestrator.audit_handoff import coordinate_independent_audit
from orchestrator.dispatcher import Artifact, TaskRun, create_run
from orchestrator.independent_auditor import SecurityFinding, Severity
from orchestrator.remediation_cycle import (
    CycleStatus, RemediationError, create_remediation_cycle,
    record_remediation_result,
)
from orchestrator.remediation_cycle_store import (
    RemediationStoreError, SQLiteRemediationCycleStore, remediation_task_spec,
)
from orchestrator.task_contract import MAX_TASK_CHARS, parse_task
from orchestrator.task_queue import QueueStatus, SQLiteTaskQueue


class SQLiteRemediationCycleStoreTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.db_path = str(Path(self.temp.name) / "remediation.sqlite")
        self.now = datetime(2026, 12, 21, 12, 0, tzinfo=timezone.utc)
        self.spec = parse_task({
            "task": "Implement strict parser",
            "project": "test",
            "allowed_paths": ["src", "tests"],
        })
        base = create_run(self.spec, "remediate-store-001")
        artifacts = (
            Artifact("1", base.task_id, Role.TECHNICAL_LEAD, "acceptance_criteria",
                     "Reject malformed input.", Phase.PLANNING),
            Artifact("2", base.task_id, Role.SPECIALIST_ENGINEER, "implementation_proposal",
                     "Implement strict parser.", Phase.SPECIALIST_WORK),
            Artifact("3", base.task_id, Role.SPECIALIST_ENGINEER, "changed_file_list",
                     "- src/parser.py\n- tests/test_parser.py", Phase.SPECIALIST_WORK),
            Artifact("4", base.task_id, Role.QA_ENGINEER, "test_evidence",
                     "Initial tests executed.", Phase.QA),
        )
        self.run = TaskRun(
            base.task_id, base.spec, WorkflowState(phase=Phase.INDEPENDENT_REVIEW),
            base.assignments, artifacts,
        )
        self.store = SQLiteRemediationCycleStore(self.db_path)
        self.queue = SQLiteTaskQueue(self.db_path)
        self.approvals = SQLiteApprovalLedger(self.db_path)

    def tearDown(self):
        self.approvals.close()
        self.queue.close()
        self.store.close()
        self.temp.cleanup()

    def failed_handoff(self, *, security=False):
        findings = ()
        if security:
            findings = (SecurityFinding(
                Severity.HIGH, "Input validation gap",
                "Untrusted input is not checked.",
            ),)
        return coordinate_independent_audit(
            self.run,
            observed_changed_paths=("src/parser.py", "tests/test_parser.py"),
            qa_passed=False,
            workspace_audit_passed=True,
            security_findings=findings,
        )

    def passed_handoff(self):
        return coordinate_independent_audit(
            self.run,
            observed_changed_paths=("src/parser.py", "tests/test_parser.py"),
            qa_passed=True,
            workspace_audit_passed=True,
        )

    def new_cycle(self):
        return create_remediation_cycle(spec=self.spec, handoff=self.failed_handoff())

    def approve(self, request, *, approved=True):
        task_spec = remediation_task_spec(request)
        return self.approvals.record_decision(
            request.remediation_id, ApprovalStage.INTAKE, "human-reviewer",
            scope_fingerprint(task_spec), approved, now=self.now,
        )

    def test_create_load_and_append_only_cycle_events(self):
        cycle = self.new_cycle()
        created = self.store.create_cycle(cycle, actor_id="reviewer", now=self.now)
        self.assertEqual(created, cycle)
        loaded, revision = self.store.load_cycle(cycle.parent_task_id)
        self.assertEqual(loaded, cycle)
        self.assertEqual(revision, 1)
        events = self.store.events(cycle.parent_task_id)
        self.assertEqual([item["event_type"] for item in events], ["created"])
        with self.assertRaises(sqlite3.IntegrityError):
            self.store._connection.execute(
                "UPDATE remediation_cycle_events SET actor_id='tampered' WHERE event_id=1"
            )

    def test_create_is_idempotent_but_conflicting_cycle_is_rejected(self):
        cycle = self.new_cycle()
        self.store.create_cycle(cycle, actor_id="reviewer", now=self.now)
        self.assertEqual(
            self.store.create_cycle(cycle, actor_id="another-reviewer", now=self.now),
            cycle,
        )
        changed = replace(cycle, max_attempts=2)
        with self.assertRaises(RemediationStoreError):
            self.store.create_cycle(changed, actor_id="reviewer", now=self.now)

    def test_audit_result_uses_revision_and_idempotency_key(self):
        cycle = self.new_cycle()
        self.store.create_cycle(cycle, actor_id="reviewer", now=self.now)
        updated = record_remediation_result(
            cycle, spec=self.spec, handoff=self.passed_handoff(),
        )
        self.assertEqual(updated.status, CycleStatus.PASSED)
        saved, revision = self.store.save_cycle(
            updated, expected_revision=1, event_type="audit_recorded",
            actor_id="auditor", idempotency_key="audit:remediate-store-001:1",
            handoff=self.passed_handoff(), now=self.now,
        )
        self.assertEqual(revision, 2)
        replay, replay_revision = self.store.save_cycle(
            updated, expected_revision=1, event_type="audit_recorded",
            actor_id="auditor", idempotency_key="audit:remediate-store-001:1",
            now=self.now,
        )
        self.assertEqual(replay, saved)
        self.assertEqual(replay_revision, 2)
        self.assertEqual(len(self.store.events(cycle.parent_task_id)), 2)

    def test_cycle_attempt_history_is_append_only(self):
        cycle = self.new_cycle()
        self.store.create_cycle(cycle, actor_id="reviewer", now=self.now)
        second = record_remediation_result(
            cycle, spec=self.spec, handoff=self.failed_handoff(security=True),
        )
        self.assertEqual(len(second.attempts), 2)
        saved, revision = self.store.save_cycle(
            second, expected_revision=1, event_type="audit_recorded",
            actor_id="auditor", idempotency_key="audit:second-attempt",
            handoff=self.failed_handoff(security=True), now=self.now,
        )
        altered_first = replace(saved.attempts[0], prompt="changed approved prompt")
        forged = replace(saved, attempts=(altered_first,) + saved.attempts[1:])
        with self.assertRaises(RemediationStoreError):
            self.store.save_cycle(
                forged, expected_revision=revision, event_type="audit_recorded",
                actor_id="auditor", idempotency_key="audit:tamper",
                handoff=self.failed_handoff(security=True), now=self.now,
            )

    def test_terminal_cycle_cannot_be_reopened(self):
        cycle = self.new_cycle()
        self.store.create_cycle(cycle, actor_id="reviewer", now=self.now)
        passed_handoff = self.passed_handoff()
        passed = record_remediation_result(
            cycle, spec=self.spec, handoff=passed_handoff,
        )
        saved, revision = self.store.save_cycle(
            passed, expected_revision=1, event_type="audit_recorded",
            actor_id="auditor", idempotency_key="audit:terminal",
            handoff=passed_handoff, now=self.now,
        )
        reopened = replace(
            saved, status=CycleStatus.NEEDS_AUTHORIZATION,
            latest_audit_passed=False,
        )
        with self.assertRaises(RemediationStoreError):
            self.store.save_cycle(
                reopened, expected_revision=revision, event_type="audit_recorded",
                actor_id="auditor", idempotency_key="audit:reopen",
                handoff=self.failed_handoff(), now=self.now,
            )

    def test_audit_record_requires_matching_fresh_handoff(self):
        cycle = self.new_cycle()
        self.store.create_cycle(cycle, actor_id="reviewer", now=self.now)
        fabricated_pass = replace(
            cycle, status=CycleStatus.PASSED, latest_audit_passed=True,
        )
        with self.assertRaises(RemediationStoreError):
            self.store.save_cycle(
                fabricated_pass, expected_revision=1, event_type="audit_recorded",
                actor_id="auditor", idempotency_key="audit:forged",
                now=self.now,
            )

    def test_remediation_prompt_fits_queue_task_contract(self):
        cycle = self.new_cycle()
        request = cycle.attempts[0]
        self.assertLessEqual(len(request.prompt), MAX_TASK_CHARS)
        task_spec = remediation_task_spec(request)
        self.assertEqual(task_spec.task, request.prompt)
        self.assertEqual(task_spec.allowed_paths, self.spec.allowed_paths)

    def test_dispatch_requires_exact_human_approval_and_is_idempotent(self):
        cycle = self.new_cycle()
        self.store.create_cycle(cycle, actor_id="reviewer", now=self.now)
        request = cycle.attempts[0]
        self.approve(request)
        self.store.authorize_attempt(
            cycle, request.remediation_id, approval_ledger=self.approvals,
            actor_id="reviewer", now=self.now,
        )
        queued = self.store.dispatch_attempt(
            request.remediation_id, queue=self.queue,
            approval_ledger=self.approvals, actor_id="dispatcher", now=self.now,
        )
        self.assertEqual(queued.status, QueueStatus.PENDING)
        self.assertEqual(queued.spec.task, request.prompt)
        self.assertEqual(queued.spec.allowed_paths, request.allowed_paths)
        self.assertEqual([event.event_type for event in self.queue.events_for(request.remediation_id)], ["enqueued"])
        self.assertEqual(len(self.store.dispatch_events(request.remediation_id)), 1)
        with self.assertRaises(sqlite3.IntegrityError):
            self.store._connection.execute(
                "UPDATE remediation_dispatches SET task_digest='tampered' WHERE remediation_id=?",
                (request.remediation_id,),
            )
        self.store._connection.rollback()
        with self.assertRaises(sqlite3.IntegrityError):
            self.store._connection.execute(
                "UPDATE remediation_attempt_index SET request_digest='tampered' WHERE remediation_id=?",
                (request.remediation_id,),
            )
        self.store._connection.rollback()

        replay = self.store.dispatch_attempt(
            request.remediation_id, queue=self.queue,
            approval_ledger=self.approvals, actor_id="retry-dispatcher", now=self.now,
        )
        self.assertEqual(replay, queued)
        self.assertEqual(len(self.queue.events_for(request.remediation_id)), 1)
        self.assertEqual(len(self.store.dispatch_events(request.remediation_id)), 1)

    def test_concurrent_dispatches_create_one_queue_task_and_one_receipt(self):
        cycle = self.new_cycle()
        self.store.create_cycle(cycle, actor_id="reviewer", now=self.now)
        request = cycle.attempts[0]
        self.approve(request)

        def dispatch_once(actor):
            store = SQLiteRemediationCycleStore(self.db_path)
            queue = SQLiteTaskQueue(self.db_path)
            approvals = SQLiteApprovalLedger(self.db_path)
            try:
                return store.dispatch_attempt(
                    request.remediation_id, queue=queue,
                    approval_ledger=approvals, actor_id=actor, now=self.now,
                ).task_id
            finally:
                approvals.close()
                queue.close()
                store.close()

        with ThreadPoolExecutor(max_workers=2) as pool:
            results = tuple(pool.map(dispatch_once, ("dispatcher-a", "dispatcher-b")))
        self.assertEqual(results, (request.remediation_id, request.remediation_id))
        self.assertEqual(len(self.queue.events_for(request.remediation_id)), 1)
        self.assertEqual(len(self.store.dispatch_events(request.remediation_id)), 1)

    def test_dispatch_rejects_missing_or_superseded_approval(self):
        cycle = self.new_cycle()
        self.store.create_cycle(cycle, actor_id="reviewer", now=self.now)
        request = cycle.attempts[0]
        with self.assertRaises(RemediationStoreError):
            self.store.dispatch_attempt(
                request.remediation_id, queue=self.queue,
                approval_ledger=self.approvals, actor_id="dispatcher", now=self.now,
            )
        self.approve(request, approved=True)
        self.approve(request, approved=False)
        with self.assertRaises(RemediationStoreError):
            self.store.dispatch_attempt(
                request.remediation_id, queue=self.queue,
                approval_ledger=self.approvals, actor_id="dispatcher", now=self.now,
            )
        self.assertIsNone(self.queue.get(request.remediation_id))

    def test_dispatch_rejects_scope_mismatch_and_task_id_collision(self):
        cycle = self.new_cycle()
        self.store.create_cycle(cycle, actor_id="reviewer", now=self.now)
        request = cycle.attempts[0]
        self.approvals.record_decision(
            request.remediation_id, ApprovalStage.INTAKE, "human-reviewer",
            scope_fingerprint(self.spec), True, now=self.now,
        )
        with self.assertRaises(RemediationStoreError):
            self.store.dispatch_attempt(
                request.remediation_id, queue=self.queue,
                approval_ledger=self.approvals, actor_id="dispatcher", now=self.now,
            )
        self.assertIsNone(self.queue.get(request.remediation_id))

        self.approve(request)
        self.queue.enqueue(request.remediation_id, {
            "task": "unrelated task",
            "project": request.project,
            "allowed_paths": list(request.allowed_paths),
        }, now=self.now)
        with self.assertRaises(RemediationStoreError):
            self.store.dispatch_attempt(
                request.remediation_id, queue=self.queue,
                approval_ledger=self.approvals, actor_id="dispatcher", now=self.now,
            )

    def test_dispatch_rejects_components_on_different_databases(self):
        other_path = str(Path(self.temp.name) / "other.sqlite")
        other_queue = SQLiteTaskQueue(other_path)
        try:
            cycle = self.new_cycle()
            self.store.create_cycle(cycle, actor_id="reviewer", now=self.now)
            request = cycle.attempts[0]
            self.approve(request)
            with self.assertRaises(RemediationStoreError):
                self.store.dispatch_attempt(
                    request.remediation_id, queue=other_queue,
                    approval_ledger=self.approvals, actor_id="dispatcher", now=self.now,
                )
        finally:
            other_queue.close()


if __name__ == "__main__":
    unittest.main()
