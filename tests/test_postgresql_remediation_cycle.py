"""Real PostgreSQL integration tests for durable remediation parity."""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import os
from pathlib import Path
import unittest
import uuid

try:
    import psycopg
    from psycopg import sql
except ImportError:  # pragma: no cover
    psycopg = None
    sql = None

from orchestrator.agents import Phase, Role, WorkflowState
from orchestrator.approvals import ApprovalStage, scope_fingerprint
from orchestrator.audit_handoff import coordinate_independent_audit
from orchestrator.dispatcher import Artifact, TaskRun, create_run
from orchestrator.independent_auditor import SecurityFinding, Severity
from orchestrator.postgresql_approvals import PostgreSQLApprovalLedger
from orchestrator.postgresql_migrations import PostgreSQLMigrationRunner
from orchestrator.postgresql_remediation_cycle_store import PostgreSQLRemediationCycleStore
from orchestrator.postgresql_task_queue import PostgreSQLTaskQueue
from orchestrator.remediation_cycle import CycleStatus, create_remediation_cycle, record_remediation_result
from orchestrator.remediation_cycle_store import RemediationStoreError, remediation_task_spec
from orchestrator.task_contract import TaskSpec


DSN = os.environ.get("TEST_POSTGRES_DSN")
SKIP_REASON = "Set TEST_POSTGRES_DSN and install psycopg[binary] to run real PostgreSQL tests."


@unittest.skipUnless(DSN and psycopg is not None, SKIP_REASON)
class PostgreSQLRemediationCycleTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.admin = psycopg.connect(DSN)
        cls.migration_dir = Path(__file__).resolve().parents[1] / "migrations" / "postgresql"

        def connect():
            conn = psycopg.connect(DSN)
            conn.execute(sql.SQL("SET search_path TO {}").format(sql.Identifier(cls.schema)))
            conn.commit()
            return conn

        cls.connect = staticmethod(connect)

    @classmethod
    def tearDownClass(cls):
        cls.admin.close()

    def setUp(self):
        cls = type(self)
        cls.schema = "fp_remediation_" + uuid.uuid4().hex
        cls.admin.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(cls.schema)))
        cls.admin.commit()
        applied = PostgreSQLMigrationRunner(cls.connect, cls.migration_dir).apply_all()
        self.assertEqual(tuple(item.version for item in applied), tuple(range(1, 12)))
        self.connect = cls.connect
        self.store = PostgreSQLRemediationCycleStore(self.connect)
        self.queue = PostgreSQLTaskQueue(self.connect)
        self.approvals = PostgreSQLApprovalLedger(self.connect)
        self.now = datetime.now(timezone.utc)

        self.spec = TaskSpec("Implement strict parser", "PostgreSQL remediation test", ("src", "tests"))
        base = create_run(self.spec, "pg-remediation-" + uuid.uuid4().hex[:12])
        artifacts = (
            Artifact("1", base.task_id, Role.TECHNICAL_LEAD, "acceptance_criteria", "Reject malformed input.", Phase.PLANNING),
            Artifact("2", base.task_id, Role.SPECIALIST_ENGINEER, "implementation_proposal", "Implement strict parser.", Phase.SPECIALIST_WORK),
            Artifact("3", base.task_id, Role.SPECIALIST_ENGINEER, "changed_file_list", "- src/parser.py\\n- tests/test_parser.py", Phase.SPECIALIST_WORK),
            Artifact("4", base.task_id, Role.QA_ENGINEER, "test_evidence", "Initial tests executed.", Phase.QA),
        )
        self.run = TaskRun(
            base.task_id, base.spec, WorkflowState(phase=Phase.INDEPENDENT_REVIEW),
            base.assignments, artifacts,
        )

    def tearDown(self):
        self.approvals.close()
        self.queue.close()
        self.store.close()
        cls = type(self)
        cls.admin.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(cls.schema)))
        cls.admin.commit()

    def handoff(self, passed=False):
        findings = () if passed else (SecurityFinding(
            Severity.HIGH, "Input validation gap",
            "Untrusted input is not checked.",
        ),)
        return coordinate_independent_audit(
            self.run,
            observed_changed_paths=("src/parser.py", "tests/test_parser.py"),
            qa_passed=passed,
            workspace_audit_passed=True,
            security_findings=findings,
        )

    def new_cycle(self):
        return create_remediation_cycle(spec=self.spec, handoff=self.handoff())

    def approve(self, request, approved=True):
        task_spec = remediation_task_spec(request)
        return self.approvals.record_decision(
            request.remediation_id, ApprovalStage.INTAKE, "human-reviewer",
            scope_fingerprint(task_spec), approved, now=self.now,
        )

    def test_create_cycle_is_idempotent_and_events_are_append_only(self):
        cycle = self.new_cycle()
        self.assertEqual(self.store.create_cycle(cycle, actor_id="reviewer", now=self.now), cycle)
        self.assertEqual(self.store.create_cycle(cycle, actor_id="other", now=self.now), cycle)
        loaded, revision = self.store.load_cycle(cycle.parent_task_id)
        self.assertEqual(loaded, cycle)
        self.assertEqual(revision, 1)
        self.assertEqual([event["event_type"] for event in self.store.events(cycle.parent_task_id)], ["created"])
        with self.connect() as conn:
            with self.assertRaises(psycopg.errors.ObjectNotInPrerequisiteState):
                conn.execute(
                    "UPDATE remediation_cycle_events SET actor_id='tampered' WHERE parent_task_id=%s",
                    (cycle.parent_task_id,),
                )

    def test_audit_revision_requires_fresh_handoff_and_terminal_state_is_locked(self):
        cycle = self.new_cycle()
        self.store.create_cycle(cycle, actor_id="reviewer", now=self.now)
        passed_handoff = self.handoff(passed=True)
        passed = record_remediation_result(cycle, spec=self.spec, handoff=passed_handoff)
        saved, revision = self.store.save_cycle(
            passed, expected_revision=1, event_type="audit_recorded",
            actor_id="auditor", idempotency_key="audit:" + cycle.parent_task_id,
            handoff=passed_handoff, now=self.now,
        )
        self.assertEqual(saved.status, CycleStatus.PASSED)
        self.assertEqual(revision, 2)
        with self.assertRaises(RemediationStoreError):
            self.store.save_cycle(
                cycle, expected_revision=2, event_type="audit_recorded",
                actor_id="auditor", idempotency_key="audit:reopen:" + cycle.parent_task_id,
                handoff=self.handoff(), now=self.now,
            )

    def test_dispatch_is_exact_scope_approved_atomic_and_idempotent(self):
        cycle = self.new_cycle()
        self.store.create_cycle(cycle, actor_id="reviewer", now=self.now)
        request = cycle.attempts[0]
        self.approve(request)
        self.store.authorize_attempt(
            cycle, request.remediation_id, approval_ledger=self.approvals,
            actor_id="reviewer", now=self.now,
        )
        first = self.store.dispatch_attempt(
            request.remediation_id, queue=self.queue,
            approval_ledger=self.approvals, actor_id="dispatcher", now=self.now,
        )
        second = self.store.dispatch_attempt(
            request.remediation_id, queue=self.queue,
            approval_ledger=self.approvals, actor_id="retry", now=self.now,
        )
        self.assertEqual(first, second)
        self.assertEqual(first.status.value, "pending")
        self.assertEqual(first.spec.task, request.prompt)
        self.assertEqual(first.spec.allowed_paths, request.allowed_paths)
        self.assertEqual(len(self.store.dispatch_events(request.remediation_id)), 1)
        with self.connect() as conn:
            count = conn.execute(
                "SELECT COUNT(*) FROM queue_events WHERE task_id=%s AND event_type='enqueued'",
                (request.remediation_id,),
            ).fetchone()[0]
        self.assertEqual(count, 1)

    def test_concurrent_dispatches_produce_one_receipt_and_one_queue_event(self):
        cycle = self.new_cycle()
        self.store.create_cycle(cycle, actor_id="reviewer", now=self.now)
        request = cycle.attempts[0]
        self.approve(request)

        def dispatch(actor):
            store = PostgreSQLRemediationCycleStore(self.connect)
            queue = PostgreSQLTaskQueue(self.connect)
            approvals = PostgreSQLApprovalLedger(self.connect)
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
            result = tuple(pool.map(dispatch, ("worker-a", "worker-b")))
        self.assertEqual(result, (request.remediation_id, request.remediation_id))
        self.assertEqual(len(self.store.dispatch_events(request.remediation_id)), 1)
        with self.connect() as conn:
            count = conn.execute(
                "SELECT COUNT(*) FROM queue_events WHERE task_id=%s AND event_type='enqueued'",
                (request.remediation_id,),
            ).fetchone()[0]
        self.assertEqual(count, 1)

    def test_latest_rejected_approval_blocks_dispatch(self):
        cycle = self.new_cycle()
        self.store.create_cycle(cycle, actor_id="reviewer", now=self.now)
        request = cycle.attempts[0]
        self.approve(request, True)
        self.approve(request, False)
        with self.assertRaises(RemediationStoreError):
            self.store.dispatch_attempt(
                request.remediation_id, queue=self.queue,
                approval_ledger=self.approvals, actor_id="dispatcher", now=self.now,
            )
        with self.connect() as conn:
            self.assertIsNone(conn.execute(
                "SELECT 1 FROM queued_tasks WHERE task_id=%s", (request.remediation_id,),
            ).fetchone())


if __name__ == "__main__":
    unittest.main()
