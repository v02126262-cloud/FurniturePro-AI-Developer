import sqlite3
from datetime import datetime, timezone
import tempfile
import unittest
from pathlib import Path

from orchestrator.approvals import ApprovalStage, SQLiteApprovalLedger
from orchestrator.postgresql_sandbox_execution_requests import PostgreSQLSandboxExecutionRequestStore
from orchestrator.sandbox_execution_requests import (
    SandboxRequestError, SQLiteSandboxExecutionRequestStore,
)


class SQLiteSandboxExecutionRequestStoreTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.path = Path(self.temp.name) / "execution.sqlite"
        self.scope = "a" * 64
        self.payload = {
            "task_spec_digest": self.scope,
            "plan": {"command": ["python", "-m", "pytest"]},
            "source_revision": "git:abc123",
            "image_digest": "sha256:" + "b" * 64,
            "command": ["python", "-m", "pytest"],
            "resource_limits": {"cpu": 1, "memory_mb": 512},
            "writable_paths": ["reports/"],
        }

    def tearDown(self):
        self.temp.cleanup()

    def create(self, store, revision=1, request_id="req-001", task_id="task-001"):
        return store.create_revision(
            request_id, revision, task_id, self.scope, self.payload,
            "operator", now_epoch=100 + revision,
        )

    def test_revision_content_is_immutable_and_sequential(self):
        with SQLiteSandboxExecutionRequestStore(self.path) as store:
            first = self.create(store)
            self.assertEqual(first.state, "proposed")
            self.assertEqual(len(first.request_digest), 64)
            with self.assertRaises(SandboxRequestError):
                self.create(store, revision=3)
            with self.assertRaises(SandboxRequestError):
                store.create_revision(
                    "req-001", 1, "task-001", self.scope, self.payload,
                    "operator", now_epoch=102,
                )
            second = self.create(store, revision=2)
            self.assertEqual(second.revision, 2)
            self.assertEqual(store.get("req-001").revision, 2)

    def test_scope_must_match_embedded_task_spec_digest(self):
        with SQLiteSandboxExecutionRequestStore(self.path) as store:
            with self.assertRaises(SandboxRequestError):
                store.create_revision(
                    "req-001", 1, "task-001", "c" * 64, self.payload,
                    "operator", now_epoch=100,
                )

    def test_human_approval_must_be_latest_exact_task_and_scope_decision(self):
        with SQLiteApprovalLedger(self.path) as approvals, SQLiteSandboxExecutionRequestStore(self.path) as store:
            self.create(store)
            store.transition("req-001", 1, "proposed", "awaiting_human_approval",
                             "operator", now_epoch=101)
            record = approvals.record_decision(
                "task-001", ApprovalStage.SANDBOX_EXECUTION, "reviewer",
                self.scope, True,
            )
            linked = store.link_human_approval(
                "req-001", 1, record.approval_id, "reviewer", self.scope,
                now_epoch=103,
            )
            self.assertEqual(linked.state, "approved")
            self.assertEqual(linked.approval_event_id, record.approval_id)
            executing = store.transition(
                "req-001", 1, "approved", "executing", "orchestrator",
                now_epoch=104,
            )
            self.assertEqual(executing.state, "executing")

    def test_rejection_or_superseding_approval_cannot_be_linked(self):
        with SQLiteApprovalLedger(self.path) as approvals, SQLiteSandboxExecutionRequestStore(self.path) as store:
            self.create(store)
            store.transition("req-001", 1, "proposed", "awaiting_human_approval",
                             "operator", now_epoch=101)
            approved = approvals.record_decision(
                "task-001", ApprovalStage.SANDBOX_EXECUTION, "reviewer",
                self.scope, True,
            )
            approvals.record_decision(
                "task-001", ApprovalStage.SANDBOX_EXECUTION, "reviewer",
                self.scope, False,
            )
            with self.assertRaises(SandboxRequestError):
                store.link_human_approval(
                    "req-001", 1, approved.approval_id, "reviewer", self.scope,
                    now_epoch=104,
                )

    def test_revocation_after_link_prevents_execution_transition(self):
        with SQLiteApprovalLedger(self.path) as approvals, SQLiteSandboxExecutionRequestStore(self.path) as store:
            self.create(store)
            store.transition("req-001", 1, "proposed", "awaiting_human_approval",
                             "operator", now_epoch=101)
            record = approvals.record_decision(
                "task-001", ApprovalStage.SANDBOX_EXECUTION, "reviewer",
                self.scope, True,
            )
            store.link_human_approval(
                "req-001", 1, record.approval_id, "reviewer", self.scope,
                now_epoch=103,
            )
            approvals.record_decision(
                "task-001", ApprovalStage.SANDBOX_EXECUTION, "reviewer",
                self.scope, False,
            )
            with self.assertRaises(SandboxRequestError):
                store.transition(
                    "req-001", 1, "approved", "executing", "orchestrator",
                    now_epoch=105,
                )

    def test_approval_for_another_task_or_scope_is_rejected(self):
        with SQLiteApprovalLedger(self.path) as approvals, SQLiteSandboxExecutionRequestStore(self.path) as store:
            self.create(store)
            store.transition("req-001", 1, "proposed", "awaiting_human_approval",
                             "operator", now_epoch=101)
            other = approvals.record_decision(
                "task-002", ApprovalStage.SANDBOX_EXECUTION, "reviewer",
                self.scope, True,
            )
            with self.assertRaises(SandboxRequestError):
                store.link_human_approval(
                    "req-001", 1, other.approval_id, "reviewer", self.scope,
                    now_epoch=103,
                )

    def test_cannot_execute_without_linked_human_approval(self):
        with SQLiteSandboxExecutionRequestStore(self.path) as store:
            self.create(store)
            store.transition("req-001", 1, "proposed", "awaiting_human_approval",
                             "operator", now_epoch=101)
            with self.assertRaises(SandboxRequestError):
                store.transition("req-001", 1, "awaiting_human_approval", "approved",
                                 "agent", now_epoch=102)
            with self.assertRaises(SandboxRequestError):
                store.transition("req-001", 1, "awaiting_human_approval", "executing",
                                 "agent", now_epoch=102)

    def test_database_rejects_direct_approval_state_without_latest_event(self):
        with SQLiteSandboxExecutionRequestStore(self.path) as store:
            self.create(store)
            store.transition("req-001", 1, "proposed", "awaiting_human_approval",
                             "operator", now_epoch=101)
        with sqlite3.connect(self.path) as db:
            with self.assertRaises(sqlite3.IntegrityError):
                db.execute(
                    "UPDATE sandbox_execution_requests SET state='approved' WHERE request_id='req-001' AND revision=1"
                )

    def test_event_history_is_append_only_and_survives_reopen(self):
        with SQLiteApprovalLedger(self.path) as approvals, SQLiteSandboxExecutionRequestStore(self.path) as store:
            self.create(store)
            store.transition("req-001", 1, "proposed", "awaiting_human_approval",
                             "operator", now_epoch=101)
            record = approvals.record_decision(
                "task-001", ApprovalStage.SANDBOX_EXECUTION, "reviewer",
                self.scope, True,
            )
            store.link_human_approval("req-001", 1, record.approval_id,
                                      "reviewer", self.scope, now_epoch=103)
            self.assertEqual(
                [event.event_type for event in store.events("req-001", 1)],
                ["request_created", "state_changed", "approval_linked"],
            )
        with sqlite3.connect(self.path) as db:
            with self.assertRaises(sqlite3.IntegrityError):
                db.execute("UPDATE sandbox_execution_request_events SET actor_id='tampered'")
            with self.assertRaises(sqlite3.IntegrityError):
                db.execute("DELETE FROM sandbox_execution_request_events")
            with self.assertRaises(sqlite3.IntegrityError):
                db.execute("DELETE FROM sandbox_execution_requests")
        with SQLiteSandboxExecutionRequestStore(self.path) as store:
            self.assertEqual(store.get("req-001", 1).state, "approved")
            self.assertEqual(len(store.events("req-001", 1)), 3)

    def test_postgresql_projection_maps_all_persisted_columns(self):
        stamp = datetime.fromtimestamp(100, timezone.utc)
        row = (
            "req-001", 1, "task-001", self.scope, "d" * 64,
            self.payload, "proposed", "operator", stamp, stamp, None,
        )
        request = PostgreSQLSandboxExecutionRequestStore._request(row)
        self.assertEqual(request.request_id, "req-001")
        self.assertEqual(request.state, "proposed")
        self.assertEqual(request.created_by, "operator")
        self.assertEqual(request.created_at, 100)
        self.assertIsNone(request.approval_event_id)

    def test_invalid_identity_and_non_json_payloads_are_rejected(self):
        with SQLiteSandboxExecutionRequestStore(self.path) as store:
            with self.assertRaises(SandboxRequestError):
                store.create_revision("../bad", 1, "task-001", self.scope,
                                      self.payload, "operator", now_epoch=100)
            invalid = dict(self.payload)
            invalid["extra"] = object()
            with self.assertRaises(SandboxRequestError):
                store.create_revision("req-001", 1, "task-001", self.scope,
                                      invalid, "operator", now_epoch=100)


if __name__ == "__main__":
    unittest.main()
