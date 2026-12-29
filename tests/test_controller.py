import json
import sqlite3
import tempfile
import subprocess
import sys
import textwrap
from datetime import datetime, timedelta, timezone
from dataclasses import replace
import unittest
from pathlib import Path

from orchestrator.agents import Role, WorkflowState
from orchestrator.approvals import ApprovalStage, SQLiteApprovalLedger, scope_fingerprint
from orchestrator.controller import ControllerError, build_run_report, build_learning_report, execute_current_phase, resume_task, resume_claimed_task, resume_claimed_execution
from orchestrator.dispatcher import advance_run, create_run
from orchestrator.agents import Phase
from orchestrator.providers import ProviderConfig, ProviderGateway
from orchestrator.storage import RunStoreError, SQLiteRunStore
from orchestrator.learning import SQLiteLearningLedger, EvidenceKind, LessonDecision
from orchestrator.task_contract import TaskSpec
from orchestrator.task_queue import QueueStatus, SQLiteTaskQueue
from orchestrator.handoff_anchor import SignedHandoffAnchor, VersionedAnchor
from orchestrator.handoff_anchor_runtime import initialize_handoff_anchor


class SequenceAdapter:
    provider_id = "offline"
    model_id = "fixture"

    def __init__(self, outputs, fail_at=None):
        self.outputs = list(outputs)
        self.calls = 0
        self.fail_at = fail_at
        self.last_request = None

    def generate(self, request):
        self.calls += 1
        self.last_request = request
        if self.calls == self.fail_at:
            raise RuntimeError("simulated interruption")
        return self.outputs.pop(0)


def make_gateway(outputs, fail_at=None):
    adapter = SequenceAdapter(outputs, fail_at=fail_at)
    return ProviderGateway(ProviderConfig(
        "offline", "fixture", max_requests_per_run=10,
        max_input_chars=20_000, max_output_chars=8_000,
        max_total_chars_per_run=60_000,
     free_tier_only=False), adapter), adapter


def coordinator_output():
    return json.dumps({"task_record": "Scope captured", "status_report": "Ready"})


def lead_output():
    return json.dumps({"technical_plan": "Plan", "acceptance_criteria": "Criteria"})


class MemoryAnchorStore:
    def __init__(self):
        self.records = {}
        self.counter = 0

    def read(self, journal_id):
        return self.records.get(journal_id)

    def compare_and_swap(self, journal_id, expected_revision, payload):
        current = self.records.get(journal_id)
        if (current.revision if current else None) != expected_revision:
            return None
        self.counter += 1
        revision = f'"controller-rev-{self.counter}"'
        self.records[journal_id] = VersionedAnchor(revision, payload)
        return revision


class ResumableControllerTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.store = SQLiteRunStore(Path(self.temp.name) / "runs.sqlite")
        self.run = create_run(
            TaskSpec("Create a bounded feature", "Demo", ("src/feature.py",)),
            "resume-run-001",
        )

    def tearDown(self):
        self.store.close()
        self.temp.cleanup()

    def test_runs_current_phase_and_persists_role_output(self):
        gateway, adapter = make_gateway([coordinator_output()])
        result = execute_current_phase(self.run, gateway, self.store)
        from orchestrator.handoff_journal import verify_handoff_journal
        journal_report = verify_handoff_journal(self.store.db_path)
        self.assertTrue(journal_report["ok"], journal_report["issues"])
        self.assertEqual(journal_report["event_count"], 1)
        from orchestrator.handoff_journal import SQLiteHandoffJournal
        with SQLiteHandoffJournal(self.store.db_path) as journal:
            events = journal.events(self.run.task_id)
        self.assertEqual(events[0]["from_agent"], "orchestrator")
        self.assertEqual(events[0]["to_agent"], Role.COORDINATOR.value)
        self.assertEqual(events[0]["phase"], "intake")
        self.assertEqual(result.completed_roles, (Role.COORDINATOR.value,))
        self.assertEqual(len(self.store.load(self.run.task_id).artifacts), 2)
        self.assertEqual(adapter.calls, 1)

    def test_external_anchor_is_verified_and_advanced_by_controller(self):
        gateway, _ = make_gateway([coordinator_output()])
        first = execute_current_phase(self.run, gateway, self.store)
        remote_store = MemoryAnchorStore()
        anchor = SignedHandoffAnchor(remote_store, b"z" * 32)
        journal_id = "controller-global-journal"
        initial = initialize_handoff_anchor(anchor, self.store.db_path, journal_id)
        self.assertEqual(initial.sequence, 1)

        planned = advance_run(first.run, Phase.PLANNING)
        self.store.save(planned)
        next_gateway, adapter = make_gateway([lead_output()])
        result = execute_current_phase(
            planned, next_gateway, self.store,
            handoff_anchor=anchor, anchor_journal_id=journal_id,
        )
        self.assertEqual(result.completed_roles, (Role.TECHNICAL_LEAD.value,))
        self.assertEqual(adapter.calls, 1)
        self.assertEqual(anchor.read_trusted(journal_id).sequence, 2)

    def test_external_anchor_missing_blocks_provider_before_call(self):
        remote_store = MemoryAnchorStore()
        anchor = SignedHandoffAnchor(remote_store, b"z" * 32)
        gateway, adapter = make_gateway([coordinator_output()])
        with self.assertRaises(ControllerError):
            execute_current_phase(
                self.run, gateway, self.store,
                handoff_anchor=anchor, anchor_journal_id="controller-global-journal",
            )
        self.assertEqual(adapter.calls, 0)

    def test_external_anchor_detects_local_journal_tampering_before_provider(self):
        gateway, _ = make_gateway([coordinator_output()])
        first = execute_current_phase(self.run, gateway, self.store)
        remote_store = MemoryAnchorStore()
        anchor = SignedHandoffAnchor(remote_store, b"z" * 32)
        journal_id = "controller-global-journal"
        initialize_handoff_anchor(anchor, self.store.db_path, journal_id)
        connection = sqlite3.connect(self.store.db_path)
        try:
            connection.execute("DROP TRIGGER agent_handoff_events_no_update")
            connection.execute(
                "UPDATE agent_handoff_events SET event_hash=? WHERE sequence=1",
                ("f" * 64,),
            )
            connection.commit()
        finally:
            connection.close()
        gateway2, adapter = make_gateway([lead_output()])
        with self.assertRaises(ControllerError):
            execute_current_phase(
                first.run, gateway2, self.store,
                handoff_anchor=anchor, anchor_journal_id=journal_id,
            )
        self.assertEqual(adapter.calls, 0)

    def test_resume_rejects_artifact_from_another_execution_before_provider_call(self):
        from orchestrator.dispatcher import record_role_outputs

        stale = record_role_outputs(
            self.run, Role.COORDINATOR,
            {"task_record": "Scope captured", "status_report": "Ready"},
            provenance={
                "execution_id": "different-execution",
                "request_revision": "a" * 64,
                "provider_id": "offline",
                "model_id": "fixture",
            },
        )

        class IdentityStore:
            def save(self, run):
                pass

            def get_execution_id(self, task_id):
                return "current-execution"

        gateway, adapter = make_gateway([coordinator_output()])
        with self.assertRaisesRegex(ControllerError, "different or unknown execution"):
            execute_current_phase(stale, gateway, IdentityStore())
        self.assertEqual(adapter.calls, 0)

    def test_resume_rejects_mixed_attempts_for_one_role_before_provider_call(self):
        from orchestrator.dispatcher import record_role_outputs

        stale = record_role_outputs(
            self.run, Role.COORDINATOR,
            {"task_record": "Scope captured", "status_report": "Ready"},
            provenance={
                "execution_id": "current-execution",
                "request_revision": "a" * 64,
                "attempt_id": "attempt-a",
                "provider_id": "offline",
                "model_id": "fixture",
            },
        )
        mixed = replace(
            stale,
            artifacts=(stale.artifacts[0], replace(stale.artifacts[1], attempt_id="attempt-b")),
        )

        class IdentityStore:
            def save(self, run):
                pass

            def get_execution_id(self, task_id):
                return "current-execution"

        gateway, adapter = make_gateway([coordinator_output()])
        with self.assertRaisesRegex(ControllerError, "span multiple provider attempts"):
            execute_current_phase(mixed, gateway, IdentityStore())
        self.assertEqual(adapter.calls, 0)

    def test_resume_rejects_artifact_content_tampering_against_handoff_digest(self):
        first_gateway, _ = make_gateway([coordinator_output()])
        first = execute_current_phase(self.run, first_gateway, self.store)

        # Simulate an out-of-band database edit after the artifact was sealed
        # by its handoff event. The normal append-only trigger is deliberately
        # removed to model direct database tampering.
        connection = sqlite3.connect(self.store.db_path)
        try:
            connection.execute("DROP TRIGGER artifacts_no_update")
            connection.execute(
                "UPDATE artifacts SET content='tampered after handoff' WHERE task_id=?",
                (self.run.task_id,),
            )
            connection.commit()
        finally:
            connection.close()

        gateway, adapter = make_gateway([lead_output()])
        with self.assertRaises(ControllerError):
            resume_task(self.run.task_id, gateway, self.store)
        self.assertEqual(adapter.calls, 0)
        self.assertIn(
            "tampered after handoff",
            [item.content for item in self.store.load(self.run.task_id).artifacts],
        )

    def test_resume_rejects_artifact_request_revision_tampering_against_handoff_digest(self):
        first_gateway, _ = make_gateway([coordinator_output()])
        execute_current_phase(self.run, first_gateway, self.store)

        connection = sqlite3.connect(self.store.db_path)
        try:
            connection.execute("DROP TRIGGER artifacts_no_update")
            connection.execute(
                "UPDATE artifacts SET request_revision=? WHERE task_id=?",
                ("f" * 64, self.run.task_id),
            )
            connection.commit()
        finally:
            connection.close()

        gateway, adapter = make_gateway([lead_output()])
        with self.assertRaises(ControllerError):
            resume_task(self.run.task_id, gateway, self.store)
        self.assertEqual(adapter.calls, 0)

    def test_resume_blocks_existing_artifacts_when_handoff_journal_is_missing(self):
        from orchestrator.dispatcher import record_role_outputs

        saved = record_role_outputs(self.run, Role.COORDINATOR, {
            "task_record": "Scope captured",
            "status_report": "Ready",
        })
        self.store.save(saved)
        with sqlite3.connect(self.store.db_path) as connection:
            table = connection.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='agent_handoff_events'"
            ).fetchone()
        self.assertIsNone(table, "the test must start from a store with no handoff journal")

        gateway, adapter = make_gateway([lead_output()])
        with self.assertRaises(ControllerError):
            resume_task(self.run.task_id, gateway, self.store)
        self.assertEqual(adapter.calls, 0)

    def test_corrupt_handoff_journal_blocks_provider_call_on_resume(self):
        first_gateway, _ = make_gateway([coordinator_output()])
        first = execute_current_phase(self.run, first_gateway, self.store)
        connection = sqlite3.connect(self.store.db_path)
        try:
            connection.execute("DROP TRIGGER agent_handoff_events_no_update")
            connection.execute(
                "UPDATE agent_handoff_events SET event_hash=? WHERE task_id=?",
                ("0" * 64, self.run.task_id),
            )
            connection.commit()
        finally:
            connection.close()

        gateway, adapter = make_gateway([lead_output()])
        with self.assertRaises(ControllerError):
            execute_current_phase(first.run, gateway, self.store)
        self.assertEqual(adapter.calls, 0)

    def test_resume_skips_already_saved_roles(self):
        gateway, _ = make_gateway([coordinator_output()])
        first = execute_current_phase(self.run, gateway, self.store)
        from orchestrator.handoff_journal import verify_handoff_journal
        self.assertEqual(verify_handoff_journal(self.store.db_path)["event_count"], 1)
        next_phase = advance_run(first.run, Phase.PLANNING)
        self.store.save(next_phase)
        second_gateway, second_adapter = make_gateway([lead_output()])
        resumed = resume_task(self.run.task_id, second_gateway, self.store)
        self.assertEqual(first.completed_roles, (Role.COORDINATOR.value,))
        self.assertEqual(resumed.completed_roles, (Role.TECHNICAL_LEAD.value,))
        self.assertEqual(resumed.skipped_roles, ())
        self.assertEqual(len([a for a in self.store.load(self.run.task_id).artifacts if a.role == Role.COORDINATOR]), 2)
        self.assertEqual(second_adapter.calls, 1)

    def test_interruption_preserves_completed_role_for_resume(self):
        gateway, adapter = make_gateway([coordinator_output()])
        first = execute_current_phase(self.run, gateway, self.store)
        next_phase = advance_run(first.run, Phase.PLANNING)
        self.store.save(next_phase)
        interrupted_gateway, interrupted_adapter = make_gateway([lead_output()], fail_at=1)
        from orchestrator.providers import ProviderError
        with self.assertRaises(ProviderError):
            execute_current_phase(next_phase, interrupted_gateway, self.store)
        saved = self.store.load(self.run.task_id)
        self.assertEqual(len(saved.artifacts), 2)
        self.assertEqual(interrupted_adapter.calls, 1)
        next_gateway, next_adapter = make_gateway([lead_output()])
        resumed = resume_task(self.run.task_id, next_gateway, self.store)
        self.assertEqual(resumed.skipped_roles, ())
        self.assertEqual(len([a for a in self.store.load(self.run.task_id).artifacts if a.role == Role.COORDINATOR]), 2)
        self.assertEqual(resumed.completed_roles, (Role.TECHNICAL_LEAD.value,))
        self.assertEqual(next_adapter.calls, 1)

    def test_process_crash_after_artifact_commit_before_handoff_journal_is_reconciled(self):
        script = textwrap.dedent(
            """
            import json
            import os
            import sys
            from orchestrator.agents import Role
            from orchestrator.controller import execute_current_phase
            import orchestrator.controller as controller
            from orchestrator.dispatcher import create_run
            from orchestrator.providers import ProviderConfig, ProviderGateway
            from orchestrator.storage import SQLiteRunStore
            from orchestrator.task_contract import TaskSpec

            class LocalAdapter:
                provider_id = "offline"
                model_id = "fixture"
                def generate(self, request):
                    return json.dumps({
                        "task_record": "Scope captured",
                        "status_report": "Ready",
                    })

            store = SQLiteRunStore(sys.argv[1])
            run = create_run(
                TaskSpec("Create a bounded feature", "Demo", ("src/feature.py",)),
                "resume-run-001",
            )
            controller._ensure_role_handoff = lambda *args: os._exit(41)
            gateway = ProviderGateway(
                ProviderConfig("offline", "fixture", free_tier_only=False),
                LocalAdapter(),
            )
            execute_current_phase(run, gateway, store)
            os._exit(42)
            """
        )
        completed = subprocess.run(
            [sys.executable, "-c", script, str(self.store.db_path)],
            cwd=Path(__file__).resolve().parents[1],
            capture_output=True,
            text=True,
            timeout=15,
        )
        self.assertEqual(completed.returncode, 41, completed.stderr)

        saved = self.store.load(self.run.task_id)
        self.assertIsNotNone(saved)
        self.assertEqual(len(saved.artifacts), 2)
        from orchestrator.handoff_journal import SQLiteHandoffJournal, verify_handoff_journal
        with SQLiteHandoffJournal(self.store.db_path) as journal:
            self.assertEqual(journal.events(self.run.task_id), ())
        self.assertTrue(verify_handoff_journal(self.store.db_path)["ok"])

        # Advance after the crash, before the old phase's journal event is repaired.
        planned = advance_run(saved, Phase.PLANNING)
        self.store.save(planned)
        recovery_gateway, adapter = make_gateway([lead_output()])
        recovered = execute_current_phase(planned, recovery_gateway, self.store)
        self.assertEqual(adapter.calls, 1)
        self.assertEqual(recovered.completed_roles, (Role.TECHNICAL_LEAD.value,))
        self.assertEqual(recovered.skipped_roles, ())
        with SQLiteHandoffJournal(self.store.db_path) as journal:
            events = journal.events(self.run.task_id)
        self.assertEqual(len(events), 2)
        self.assertEqual(
            [(event["to_agent"], event["phase"]) for event in events],
            [(Role.COORDINATOR.value, Phase.INTAKE.value),
             (Role.TECHNICAL_LEAD.value, Phase.PLANNING.value)],
        )
        self.assertEqual(len(self.store.load(self.run.task_id).artifacts), 4)

    def test_resume_claimed_queue_task_renews_lease_and_resumes_saved_run(self):
        self.store.save(self.run)
        queue = SQLiteTaskQueue(Path(self.store.db_path))
        try:
            queue.enqueue(self.run.task_id, {
                "task": self.run.spec.task,
                "project": self.run.spec.project,
                "allowed_paths": list(self.run.spec.allowed_paths),
            })
            claim = queue.claim_next_fenced("worker-1")
            gateway, adapter = make_gateway([coordinator_output()])
            with SQLiteApprovalLedger(Path(self.temp.name) / "intake-approval.sqlite") as approvals:
                approvals.record_decision(
                    self.run.task_id, ApprovalStage.INTAKE, "human-reviewer",
                    scope_fingerprint(self.run.spec), True,
                )
                result = resume_claimed_task(
                    self.run.task_id, "worker-1", gateway, queue, self.store,
                    approval_ledger=approvals, lease_claim=claim,
                )
            self.assertEqual(result.completed_roles, (Role.COORDINATOR.value,))
            self.assertEqual(adapter.calls, 1)
            self.assertEqual(queue.get(self.run.task_id).status, QueueStatus.CLAIMED)
            self.assertEqual(queue.events_for(self.run.task_id)[-1].event_type, "lease_renewed")
        finally:
            queue.close()


    def test_resume_claimed_execution_uses_unified_fenced_store(self):
        from orchestrator.sqlite_execution_store import SQLiteFencedExecutionStore

        path = Path(self.temp.name) / "unified-execution.sqlite"
        execution_store = SQLiteFencedExecutionStore(path)
        try:
            # Seed the durable run before enqueue/claim, as an intake workflow
            # is created by the explicit task intake path.
            execution_store.runs.save(self.run)
            execution_store.enqueue(self.run.task_id, {
                "task": self.run.spec.task,
                "project": self.run.spec.project,
                "allowed_paths": list(self.run.spec.allowed_paths),
            })
            claim = execution_store.claim_next_fenced("unified-worker")
            gateway, adapter = make_gateway([coordinator_output()])
            with SQLiteApprovalLedger(Path(self.temp.name) / "unified-approval.sqlite") as approvals:
                approvals.record_decision(
                    self.run.task_id, ApprovalStage.INTAKE, "human-reviewer",
                    scope_fingerprint(self.run.spec), True,
                )
                result = resume_claimed_execution(
                    self.run.task_id, "unified-worker", gateway,
                    execution_store, approvals, lease_claim=claim,
                )
            self.assertEqual(result.completed_roles, (Role.COORDINATOR.value,))
            self.assertEqual(adapter.calls, 1)
            self.assertEqual(
                len(execution_store.load_run(self.run.task_id).artifacts), 2
            )
            self.assertEqual(
                execution_store.get(self.run.task_id).status, QueueStatus.CLAIMED
            )
        finally:
            execution_store.close()

    def test_unified_fenced_resume_rejects_missing_original_claim(self):
        from orchestrator.sqlite_execution_store import SQLiteFencedExecutionStore

        path = Path(self.temp.name) / "missing-claim.sqlite"
        execution_store = SQLiteFencedExecutionStore(path)
        try:
            execution_store.runs.save(self.run)
            execution_store.enqueue(self.run.task_id, {
                "task": self.run.spec.task,
                "project": self.run.spec.project,
                "allowed_paths": list(self.run.spec.allowed_paths),
            })
            execution_store.claim_next_fenced("unified-worker")
            gateway, adapter = make_gateway([coordinator_output()])
            with SQLiteApprovalLedger(Path(self.temp.name) / "missing-claim-approval.sqlite") as approvals:
                approvals.record_decision(
                    self.run.task_id, ApprovalStage.INTAKE, "human-reviewer",
                    scope_fingerprint(self.run.spec), True,
                )
                with self.assertRaises(ControllerError):
                    resume_claimed_execution(
                        self.run.task_id, "unified-worker", gateway,
                        execution_store, approvals,
                    )
            self.assertEqual(adapter.calls, 0)
        finally:
            execution_store.close()

    def test_reclaimed_generation_with_same_worker_id_blocks_provider_output(self):
        queue = SQLiteTaskQueue(Path(self.store.db_path))
        try:
            self.store.save(self.run)
            queue.enqueue(self.run.task_id, {
                "task": self.run.spec.task,
                "project": self.run.spec.project,
                "allowed_paths": list(self.run.spec.allowed_paths),
            })
            claim = queue.claim_next_fenced("worker-1", lease_seconds=30)
            class ReclaimingAdapter(SequenceAdapter):
                def generate(inner_self, request):
                    response = super(ReclaimingAdapter, inner_self).generate(request)
                    queue._connection.execute(
                        "UPDATE queued_tasks SET lease_generation=lease_generation+1 WHERE task_id=?",
                        (self.run.task_id,),
                    )
                    queue._connection.commit()
                    return response
            adapter = ReclaimingAdapter([coordinator_output()])
            gateway = ProviderGateway(ProviderConfig(
                "offline", "fixture", max_requests_per_run=10,
                max_input_chars=20_000, max_output_chars=8_000,
                max_total_chars_per_run=60_000, free_tier_only=False,
            ), adapter)
            with SQLiteApprovalLedger(Path(self.temp.name) / "same-worker-reclaim.sqlite") as approvals:
                approvals.record_decision(
                    self.run.task_id, ApprovalStage.INTAKE, "human-reviewer",
                    scope_fingerprint(self.run.spec), True,
                )
                with self.assertRaises(ControllerError):
                    resume_claimed_task(
                        self.run.task_id, "worker-1", gateway, queue, self.store,
                        approval_ledger=approvals, lease_claim=claim,
                    )
            self.assertEqual(adapter.calls, 1)
            self.assertEqual(self.store.load(self.run.task_id).artifacts, ())
        finally:
            queue.close()

    def test_old_original_claim_cannot_resume_after_worker_id_is_reused(self):
        from datetime import datetime, timedelta, timezone
        queue = SQLiteTaskQueue(Path(self.store.db_path))
        try:
            self.store.save(self.run)
            queue.enqueue(self.run.task_id, {
                "task": self.run.spec.task,
                "project": self.run.spec.project,
                "allowed_paths": list(self.run.spec.allowed_paths),
            })
            now = datetime.now(timezone.utc)
            stale = queue.claim_next_fenced("worker-1", lease_seconds=30, now=now)
            queue.claim_next("worker-2", lease_seconds=30, now=now + timedelta(seconds=31))
            queue.claim_next_fenced("worker-1", now=now + timedelta(seconds=62))
            gateway, adapter = make_gateway([coordinator_output()])
            with SQLiteApprovalLedger(Path(self.temp.name) / "old-claim-reuse.sqlite") as approvals:
                approvals.record_decision(
                    self.run.task_id, ApprovalStage.INTAKE, "human-reviewer",
                    scope_fingerprint(self.run.spec), True,
                )
                with self.assertRaises(ControllerError):
                    resume_claimed_task(
                        self.run.task_id, "worker-1", gateway, queue, self.store,
                        approval_ledger=approvals, now=now + timedelta(seconds=63),
                        lease_claim=stale,
                    )
            self.assertEqual(adapter.calls, 0)
            self.assertEqual(self.store.load(self.run.task_id).artifacts, ())
        finally:
            queue.close()


    def test_worker_presence_loss_after_provider_response_prevents_artifact_persistence(self):
        queue = SQLiteTaskQueue(Path(self.store.db_path))
        approvals = SQLiteApprovalLedger(Path(self.store.db_path))
        try:
            self.store.save(self.run)
            queue.enqueue(self.run.task_id, {
                "task": self.run.spec.task,
                "project": self.run.spec.project,
                "allowed_paths": list(self.run.spec.allowed_paths),
            })
            approvals.record_decision(
                self.run.task_id, ApprovalStage.INTAKE, "human-reviewer",
                scope_fingerprint(self.run.spec), True,
            )
            claim = queue.claim_next_fenced("worker-presence-test")
            gateway, adapter = make_gateway([coordinator_output()])
            guard_calls = 0

            def lose_worker_generation():
                nonlocal guard_calls
                guard_calls += 1
                if guard_calls == 4:
                    raise RuntimeError("Worker Fleet generation was superseded.")

            with self.assertRaisesRegex(RuntimeError, "generation was superseded"):
                resume_claimed_task(
                    self.run.task_id, "worker-presence-test", gateway,
                    queue, self.store, approvals, lease_claim=claim,
                    worker_presence_guard=lose_worker_generation,
                )
            self.assertEqual(adapter.calls, 1)
            self.assertEqual(self.store.load(self.run.task_id).artifacts, ())
            self.assertEqual(queue.get(self.run.task_id).status, QueueStatus.CLAIMED)
            self.assertEqual(guard_calls, 4)
        finally:
            approvals.close()
            queue.close()

    def test_superseded_worker_registration_cannot_persist_before_heartbeat_poll(self):
        from orchestrator.worker_fleet import SQLiteWorkerFleet

        worker_id = "worker-presence-persist"
        queue = SQLiteTaskQueue(Path(self.store.db_path))
        approvals = SQLiteApprovalLedger(Path(self.store.db_path))
        fleet = SQLiteWorkerFleet(Path(self.store.db_path), stale_after_seconds=30)
        try:
            self.store.save(self.run)
            queue.enqueue(self.run.task_id, {
                "task": self.run.spec.task,
                "project": self.run.spec.project,
                "allowed_paths": list(self.run.spec.allowed_paths),
            })
            approvals.record_decision(
                self.run.task_id, ApprovalStage.INTAKE, "human-reviewer",
                scope_fingerprint(self.run.spec), True,
            )
            original_registration = fleet.register(worker_id)
            claim = queue.claim_next_fenced(
                worker_id, worker_registration=original_registration,
                worker_stale_after_seconds=30,
            )
            gateway, adapter = make_gateway([coordinator_output()])
            original_generate = adapter.generate
            replacement = []

            def supersede_during_provider_call(request):
                response = original_generate(request)
                stale_stamp = (
                    datetime.now(timezone.utc) - timedelta(seconds=60)
                ).isoformat()
                fleet._connection.execute(
                    "UPDATE worker_presence SET last_seen_at=? WHERE worker_id=?",
                    (stale_stamp, worker_id),
                )
                fleet._connection.commit()
                replacement.append(fleet.register(worker_id))
                return response

            adapter.generate = supersede_during_provider_call
            # This no-op models the interval before the background presence
            # heartbeat notices the takeover. The durable write itself must
            # still fence the old registration inside its SQLite transaction.
            with self.assertRaisesRegex(
                ControllerError, "Worker Fleet registration could not be atomically verified"
            ):
                resume_claimed_task(
                    self.run.task_id, worker_id, gateway, queue, self.store,
                    approvals, lease_claim=claim,
                    worker_registration=original_registration,
                    worker_stale_after_seconds=30,
                    worker_presence_guard=lambda: None,
                )

            self.assertEqual(adapter.calls, 1)
            self.assertEqual(len(replacement), 1)
            self.assertEqual(replacement[0].generation, original_registration.generation + 1)
            self.assertEqual(self.store.load(self.run.task_id).artifacts, ())
            self.assertEqual(queue.get(self.run.task_id).status, QueueStatus.CLAIMED)
            current = fleet.list_workers()[0]
            self.assertEqual((current.generation, current.state), (2, "active"))
        finally:
            fleet.close()
            approvals.close()
            queue.close()

    def test_expired_claim_prevents_provider_output_from_being_persisted(self):
        gateway, adapter = make_gateway([coordinator_output()])
        guard_calls = 0

        def lose_claim_after_provider_returns():
            nonlocal guard_calls
            guard_calls += 1
            if guard_calls == 4:
                raise ControllerError("The queue claim was lost.")

        with self.assertRaises(ControllerError):
            execute_current_phase(
                self.run, gateway, self.store, lease_guard=lose_claim_after_provider_returns
            )
        saved = self.store.load(self.run.task_id)
        self.assertEqual(adapter.calls, 1)
        self.assertEqual(saved.artifacts, ())
        self.assertEqual(guard_calls, 4)

    def test_old_live_worker_cannot_persist_provider_output_after_lease_reclaim(self):
        from orchestrator.worker_fleet import SQLiteWorkerFleet

        worker_id = "worker-live-stale-lease"
        queue = SQLiteTaskQueue(Path(self.store.db_path))
        approvals = SQLiteApprovalLedger(Path(self.store.db_path))
        fleet = SQLiteWorkerFleet(Path(self.store.db_path), stale_after_seconds=30)
        try:
            self.store.save(self.run)
            queue.enqueue(self.run.task_id, {
                "task": self.run.spec.task,
                "project": self.run.spec.project,
                "allowed_paths": list(self.run.spec.allowed_paths),
            })
            approvals.record_decision(
                self.run.task_id, ApprovalStage.INTAKE, "human-reviewer",
                scope_fingerprint(self.run.spec), True,
            )
            original_registration = fleet.register(worker_id)
            original_claim = queue.claim_next_fenced(
                worker_id, lease_seconds=30,
                worker_registration=original_registration,
                worker_stale_after_seconds=30,
            )

            class ReclaimDuringProviderAdapter(SequenceAdapter):
                def generate(adapter_self, request):
                    response = super().generate(request)
                    stale_stamp = (
                        datetime.now(timezone.utc) - timedelta(seconds=60)
                    ).isoformat()
                    fleet._connection.execute(
                        "UPDATE worker_presence SET last_seen_at=? WHERE worker_id=?",
                        (stale_stamp, worker_id),
                    )
                    fleet._connection.commit()
                    replacement_registration = fleet.register(worker_id)
                    expired = (
                        datetime.now(timezone.utc) - timedelta(seconds=1)
                    ).isoformat()
                    queue._connection.execute(
                        "UPDATE queued_tasks SET lease_until=? WHERE task_id=?",
                        (expired, self.run.task_id),
                    )
                    queue._connection.commit()
                    replacement_claim = queue.claim_next_fenced(
                        worker_id, lease_seconds=30,
                        worker_registration=replacement_registration,
                        worker_stale_after_seconds=30,
                    )
                    self.assertIsNotNone(replacement_claim)
                    self.assertEqual(
                        replacement_claim.lease_generation,
                        original_claim.lease_generation + 1,
                    )
                    adapter_self.replacement_claim = replacement_claim
                    return response

            adapter = ReclaimDuringProviderAdapter([coordinator_output()])
            gateway = ProviderGateway(ProviderConfig(
                "offline", "fixture", max_requests_per_run=10,
                max_input_chars=20_000, max_output_chars=8_000,
                max_total_chars_per_run=60_000, free_tier_only=False,
            ), adapter)

            with self.assertRaises(ControllerError):
                resume_claimed_task(
                    self.run.task_id, worker_id, gateway, queue, self.store,
                    approvals, lease_seconds=30,
                    lease_claim=original_claim,
                    worker_registration=original_registration,
                    worker_stale_after_seconds=30,
                )

            self.assertEqual(adapter.calls, 1)
            self.assertEqual(self.store.load(self.run.task_id).artifacts, ())
            self.assertEqual(queue.get(self.run.task_id).status, QueueStatus.CLAIMED)
            self.assertEqual(
                queue.assert_claim(adapter.replacement_claim).lease_generation,
                original_claim.lease_generation + 1,
            )
        finally:
            fleet.close()
            approvals.close()
            queue.close()

    def test_queued_task_requires_explicit_intake_approval_before_provider_call(self):
        queue = SQLiteTaskQueue(Path(self.store.db_path))
        try:
            self.store.save(self.run)
            queue.enqueue(self.run.task_id, {
                "task": self.run.spec.task,
                "project": self.run.spec.project,
                "allowed_paths": list(self.run.spec.allowed_paths),
            })
            claim = queue.claim_next_fenced("worker-1")
            gateway, adapter = make_gateway([coordinator_output()])
            with self.assertRaises(ControllerError):
                resume_claimed_task(
                    self.run.task_id, "worker-1", gateway, queue, self.store, lease_claim=claim
                )
            self.assertEqual(adapter.calls, 0)
        finally:
            queue.close()

    def test_rejected_intake_approval_blocks_queued_provider_call(self):
        queue = SQLiteTaskQueue(Path(self.store.db_path))
        try:
            self.store.save(self.run)
            queue.enqueue(self.run.task_id, {
                "task": self.run.spec.task,
                "project": self.run.spec.project,
                "allowed_paths": list(self.run.spec.allowed_paths),
            })
            claim = queue.claim_next_fenced("worker-1")
            gateway, adapter = make_gateway([coordinator_output()])
            with SQLiteApprovalLedger(Path(self.temp.name) / "rejected-approval.sqlite") as approvals:
                approvals.record_decision(
                    self.run.task_id, ApprovalStage.INTAKE, "human-reviewer",
                    scope_fingerprint(self.run.spec), False,
                )
                with self.assertRaises(ControllerError):
                    resume_claimed_task(
                        self.run.task_id, "worker-1", gateway, queue, self.store,
                        approval_ledger=approvals,
                    )
            self.assertEqual(adapter.calls, 0)
        finally:
            queue.close()

    def test_resume_claimed_queue_task_rejects_non_owner_before_provider_call(self):
        queue = SQLiteTaskQueue(Path(self.store.db_path))
        try:
            self.store.save(self.run)
            queue.enqueue(self.run.task_id, {
                "task": self.run.spec.task,
                "project": self.run.spec.project,
                "allowed_paths": list(self.run.spec.allowed_paths),
            })
            claim = queue.claim_next_fenced("worker-1")
            gateway, adapter = make_gateway([coordinator_output()])
            with self.assertRaises(ControllerError):
                resume_claimed_task(
                    self.run.task_id, "worker-2", gateway, queue, self.store, lease_claim=claim
                )
            self.assertEqual(adapter.calls, 0)
        finally:
            queue.close()

    def test_resume_claimed_queue_task_rejects_scope_mismatch_before_provider_call(self):
        queue = SQLiteTaskQueue(Path(self.store.db_path))
        try:
            self.store.save(self.run)
            queue.enqueue(self.run.task_id, {
                "task": "Different task",
                "project": self.run.spec.project,
                "allowed_paths": list(self.run.spec.allowed_paths),
            })
            claim = queue.claim_next_fenced("worker-1")
            gateway, adapter = make_gateway([coordinator_output()])
            with self.assertRaises(ControllerError):
                resume_claimed_task(
                    self.run.task_id, "worker-1", gateway, queue, self.store, lease_claim=claim
                )
            self.assertEqual(adapter.calls, 0)
        finally:
            queue.close()

    def test_report_shows_phase_and_approval_state(self):
        gateway, _ = make_gateway([coordinator_output()])
        result = execute_current_phase(self.run, gateway, self.store)
        report = build_run_report(result.run)
        self.assertIn("Phase: intake", report)
        self.assertIn("coordinator: saved (2 artifacts)", report)
        self.assertIn("Plan approved: False", report)

    def test_only_human_approved_lessons_for_explicit_scope_reach_agent(self):
        learning_path = Path(self.temp.name) / "learning.sqlite"
        gateway, adapter = make_gateway([coordinator_output()])
        with SQLiteLearningLedger(learning_path) as ledger:
            ledger.record_evidence(
                "evidence-1", self.run.task_id, "artifact-1",
                EvidenceKind.HUMAN_REVIEW, "review-1", "a" * 64,
                "human-review-v1",
            )
            ledger.propose_lesson(
                "lesson-1", "Demo", "Keep database writes transactional.",
                0.9, ("evidence-1",),
            )
            self.assertEqual(ledger.approved_lessons("Demo"), ())
            ledger.decide_human(
                "lesson-1", "reviewer", LessonDecision.ACCEPT, "Reviewed and accepted."
            )
            lesson_digest = ledger.approved_lessons("Demo")[0].lesson_digest
            adapter.outputs[0] = json.dumps({
                "task_record": "Scope captured",
                "status_report": "Ready; applied lesson " + lesson_digest,
            })
            result = execute_current_phase(
                self.run, gateway, self.store,
                learning_ledger=ledger, learning_scope="Demo",
            )
            self.assertEqual(result.completed_roles, (Role.COORDINATOR.value,))
            self.assertIn("Keep database writes transactional.", adapter.last_request.prompt)
            self.assertIn(ledger.approved_lessons("Demo")[0].lesson_digest,
                          adapter.last_request.prompt)
            report = json.loads(build_learning_report(result.run, ledger, "Demo"))
            self.assertEqual(report["total_cases"], 1)
            self.assertEqual(report["declared_cases"], 1)
            self.assertEqual(report["evaluator_version"], "declared-lesson-use-v2")

    def test_learning_ledger_requires_explicit_scope_before_provider_call(self):
        learning_path = Path(self.temp.name) / "learning-scope.sqlite"
        gateway, adapter = make_gateway([coordinator_output()])
        with SQLiteLearningLedger(learning_path) as ledger:
            with self.assertRaises(ControllerError):
                execute_current_phase(
                    self.run, gateway, self.store, learning_ledger=ledger
                )
            self.assertEqual(adapter.calls, 0)

    def test_missing_task_cannot_be_resumed(self):
        gateway, _ = make_gateway([])
        with self.assertRaises(ControllerError):
            resume_task("missing-task", gateway, self.store)

    def test_intake_phase_requires_human_authorization_before_any_provider_call(self):
        approval_path = Path(self.temp.name) / "intake-approvals.sqlite"
        gateway, adapter = make_gateway([coordinator_output()])
        with SQLiteApprovalLedger(approval_path) as ledger:
            with self.assertRaises(ControllerError):
                execute_current_phase(self.run, gateway, self.store, ledger)
            self.assertEqual(adapter.calls, 0)
            ledger.record_decision(
                self.run.task_id, ApprovalStage.INTAKE, "human-reviewer",
                scope_fingerprint(self.run.spec), True,
            )
            result = execute_current_phase(self.run, gateway, self.store, ledger)
            self.assertEqual(result.completed_roles, (Role.COORDINATOR.value,))
            self.assertEqual(adapter.calls, 1)

    def test_specialist_phase_requires_scope_bound_durable_plan_approval(self):
        approval_path = Path(self.temp.name) / "approvals.sqlite"
        workflow = WorkflowState(
            phase=Phase.SPECIALIST_WORK,
            human_plan_approved=True,
            history=("intake", "planning", "specialist_work"),
        )
        specialist_run = replace(self.run, workflow=workflow)
        gateway, adapter = make_gateway([json.dumps({
            "implementation_proposal": "Proposal",
            "changed_file_list": "src/feature.py",
        })])
        with SQLiteApprovalLedger(approval_path) as ledger:
            with self.assertRaises(ControllerError):
                execute_current_phase(specialist_run, gateway, self.store, ledger)
            self.assertEqual(adapter.calls, 0)
            ledger.record_decision(
                specialist_run.task_id, ApprovalStage.PLAN, "human-reviewer",
                scope_fingerprint(specialist_run.spec), True,
            )
            result = execute_current_phase(specialist_run, gateway, self.store, ledger)
            self.assertEqual(result.completed_roles, (Role.SPECIALIST_ENGINEER.value,))
            self.assertEqual(adapter.calls, 1)


    def test_fenced_run_persistence_lock_timeout_is_typed_and_rolls_back(self):
        path = Path(self.temp.name) / "runs.sqlite"
        with SQLiteTaskQueue(path) as queue:
            queue.enqueue(self.run.task_id, {
                "task": self.run.spec.task,
                "project": self.run.spec.project,
                "allowed_paths": list(self.run.spec.allowed_paths),
            })
            claim = queue.claim_next_fenced("worker-lock-test", lease_seconds=60)

            self.store._connection.execute("PRAGMA busy_timeout=25")
            blocker = sqlite3.connect(path, timeout=5, isolation_level=None)
            try:
                blocker.execute("BEGIN IMMEDIATE")
                with self.assertRaises(RunStoreError):
                    self.store.save_if_claim_owned(self.run, path, claim)
                self.assertIsNone(self.store.load(self.run.task_id))
                current = queue.get(self.run.task_id)
                self.assertEqual(current.status, QueueStatus.CLAIMED)
                self.assertEqual(current.worker_id, claim.worker_id)
                self.assertEqual(current.lease_generation, claim.lease_generation)
                self.assertEqual(
                    [event.event_type for event in queue.events_for(self.run.task_id)],
                    ["enqueued", "claimed"],
                )
            finally:
                if blocker.in_transaction:
                    blocker.rollback()
                blocker.close()


if __name__ == "__main__":
    unittest.main()
