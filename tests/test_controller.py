import json
import sqlite3
import tempfile
from dataclasses import replace
import unittest
from pathlib import Path

from orchestrator.agents import Role, WorkflowState
from orchestrator.approvals import ApprovalStage, SQLiteApprovalLedger, scope_fingerprint
from orchestrator.controller import ControllerError, LeaseLostError, build_run_report, build_learning_report, execute_current_phase, resume_task, resume_claimed_task, resume_claimed_execution, _require_queued_gateway_controls
from orchestrator.dispatcher import advance_run, create_run
from orchestrator.agents import Phase
from orchestrator.providers import ProviderConfig, ProviderGateway
from orchestrator.storage import SQLiteRunStore
from orchestrator.learning import SQLiteLearningLedger, EvidenceKind, LessonDecision
from orchestrator.task_contract import TaskSpec
from orchestrator.task_queue import QueueStatus, SQLiteTaskQueue
from orchestrator.handoff_anchor import SignedHandoffAnchor, VersionedAnchor
from orchestrator.handoff_anchor_runtime import initialize_handoff_anchor
from orchestrator.parent_owned_task_lease import ParentOwnedTaskLease




class MemoryRequestQuotaStore:
    def __init__(self):
        self.reservations = 0

    def reserve(self, provider_id, daily_limit, now=None):
        self.reservations += 1
        return self.reservations


class MemoryProviderUsageStore:
    def __init__(self):
        self.attempts = []
        self.events = []

    def begin_request(self, **kwargs):
        attempt_id = f"attempt-{len(self.events) + 1}"
        self.events.append(("started", attempt_id, kwargs))
        return attempt_id

    def finish_request(self, attempt_id, event_type, **kwargs):
        self.events.append((event_type, attempt_id, kwargs))
        return len(self.events)

    def record_attempt(self, **kwargs):
        self.attempts.append(kwargs)
        return len(self.attempts)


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

    def generate_with_context(self, request, execution):
        execution.raise_if_cancelled()
        result = self.generate(request)
        execution.raise_if_cancelled()
        return result


def make_gateway(outputs, fail_at=None):
    adapter = SequenceAdapter(outputs, fail_at=fail_at)
    return ProviderGateway(ProviderConfig(
        "offline", "fixture", max_requests_per_run=10,
        max_input_chars=20_000, max_output_chars=8_000,
        max_total_chars_per_run=60_000,
     free_tier_only=False), adapter,
        usage_ledger=MemoryRequestQuotaStore(),
        telemetry_ledger=MemoryProviderUsageStore()), adapter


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

    def test_crash_after_artifact_persistence_repairs_missing_handoff_without_provider_replay(self):
        from unittest.mock import patch
        from orchestrator.handoff_journal import verify_handoff_journal

        gateway, first_adapter = make_gateway([coordinator_output()])
        with patch(
            "orchestrator.controller._ensure_role_handoff",
            side_effect=RuntimeError("simulated crash after artifact commit"),
        ):
            with self.assertRaisesRegex(RuntimeError, "simulated crash"):
                execute_current_phase(self.run, gateway, self.store)

        persisted = self.store.load(self.run.task_id)
        self.assertEqual(len(persisted.artifacts), 2)
        before_recovery = verify_handoff_journal(self.store.db_path)
        self.assertTrue(before_recovery["ok"], before_recovery["issues"])
        self.assertEqual(before_recovery["event_count"], 0)
        self.assertEqual(first_adapter.calls, 1)

        recovery_gateway, recovery_adapter = make_gateway([])
        resumed = resume_task(self.run.task_id, recovery_gateway, self.store)

        self.assertEqual(resumed.completed_roles, ())
        self.assertEqual(resumed.skipped_roles, (Role.COORDINATOR.value,))
        self.assertEqual(recovery_adapter.calls, 0)
        after_recovery = verify_handoff_journal(self.store.db_path)
        self.assertTrue(after_recovery["ok"], after_recovery["issues"])
        self.assertEqual(after_recovery["event_count"], 1)
        from orchestrator.handoff_journal import SQLiteHandoffJournal
        with SQLiteHandoffJournal(self.store.db_path) as journal:
            events = journal.events(self.run.task_id)
        self.assertEqual(len(events), 1)
        self.assertEqual(
            events[0]["idempotency_key"],
            f"role:{self.run.task_id}:{self.run.workflow.phase.value}:{Role.COORDINATOR.value}",
        )

    def test_crash_after_local_handoff_before_external_anchor_advance_recovers_without_replay(self):
        from unittest.mock import patch
        from orchestrator.handoff_journal import verify_handoff_journal
        from orchestrator.handoff_anchor_runtime import verify_and_advance_handoff_anchor as advance_anchor

        remote_store = MemoryAnchorStore()
        anchor = SignedHandoffAnchor(remote_store, b"z" * 32)
        journal_id = "controller-global-journal"
        # Bootstrap requires the journal schema and append-only triggers to exist,
        # even when the verified journal is intentionally empty.
        from orchestrator.handoff_journal import SQLiteHandoffJournal
        with SQLiteHandoffJournal(self.store.db_path):
            pass
        initial = initialize_handoff_anchor(anchor, self.store.db_path, journal_id)
        self.assertEqual(initial.sequence, 0)

        gateway, first_adapter = make_gateway([coordinator_output()])
        calls = 0

        def fail_after_local_append(*args, **kwargs):
            nonlocal calls
            calls += 1
            if calls == 2:
                raise RuntimeError("simulated crash before external anchor advance")
            return advance_anchor(*args, **kwargs)

        with patch(
            "orchestrator.controller.verify_and_advance_handoff_anchor",
            side_effect=fail_after_local_append,
        ):
            with self.assertRaisesRegex(ControllerError, "external handoff checkpoint"):
                execute_current_phase(
                    self.run, gateway, self.store,
                    handoff_anchor=anchor, anchor_journal_id=journal_id,
                )

        self.assertEqual(first_adapter.calls, 1)
        self.assertEqual(anchor.read_trusted(journal_id).sequence, 0)
        local_after_crash = verify_handoff_journal(self.store.db_path)
        self.assertTrue(local_after_crash["ok"], local_after_crash["issues"])
        self.assertEqual(local_after_crash["event_count"], 1)

        recovery_gateway, recovery_adapter = make_gateway([])
        resumed = resume_task(
            self.run.task_id, recovery_gateway, self.store,
            handoff_anchor=anchor, anchor_journal_id=journal_id,
        )

        self.assertEqual(recovery_adapter.calls, 0)
        self.assertEqual(resumed.skipped_roles, (Role.COORDINATOR.value,))
        self.assertEqual(anchor.read_trusted(journal_id).sequence, 1)
        recovered_journal = verify_handoff_journal(self.store.db_path)
        self.assertTrue(recovered_journal["ok"], recovered_journal["issues"])
        self.assertEqual(recovered_journal["event_count"], 1)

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


    def test_resume_claimed_task_reuses_parent_heartbeat_without_second_heartbeat(self):
        from unittest.mock import patch

        queue = SQLiteTaskQueue(Path(self.store.db_path))
        parent_lease = None
        try:
            self.store.save(self.run)
            queue.enqueue(self.run.task_id, {
                "task": self.run.spec.task,
                "project": self.run.spec.project,
                "allowed_paths": list(self.run.spec.allowed_paths),
            })
            parent_lease = ParentOwnedTaskLease(
                queue, "parent-worker", lease_seconds=60,
                heartbeat_interval_seconds=0.02,
            )
            claim = parent_lease.acquire()
            self.assertIsNotNone(claim)
            gateway, adapter = make_gateway([coordinator_output()])
            with SQLiteApprovalLedger(Path(self.temp.name) / "parent-lease-approval.sqlite") as approvals:
                approvals.record_decision(
                    self.run.task_id, ApprovalStage.INTAKE, "human-reviewer",
                    scope_fingerprint(self.run.spec), True,
                )
                with patch(
                    "orchestrator.controller.FencedLeaseHeartbeat",
                    side_effect=AssertionError("controller created a second heartbeat"),
                ):
                    result = resume_claimed_task(
                        self.run.task_id, "parent-worker", gateway, queue, self.store,
                        approval_ledger=approvals, lease_claim=claim,
                        parent_lease=parent_lease,
                    )
            self.assertEqual(result.completed_roles, (Role.COORDINATOR.value,))
            self.assertEqual(adapter.calls, 1)
            self.assertEqual(queue.get(self.run.task_id).status, QueueStatus.CLAIMED)
            self.assertTrue(parent_lease.require_live())
            self.assertEqual(parent_lease.current_claim.lease_generation, claim.lease_generation)
        finally:
            if parent_lease is not None:
                parent_lease.close()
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

    def test_unified_fenced_resume_propagates_typed_lease_loss(self):
        from unittest.mock import patch
        import threading
        from orchestrator.sqlite_execution_store import SQLiteFencedExecutionStore

        path = Path(self.temp.name) / "unified-lease-loss.sqlite"
        execution_store = SQLiteFencedExecutionStore(path)
        try:
            execution_store.runs.save(self.run)
            execution_store.enqueue(self.run.task_id, {
                "task": self.run.spec.task,
                "project": self.run.spec.project,
                "allowed_paths": list(self.run.spec.allowed_paths),
            })
            claim = execution_store.claim_next_fenced("unified-worker")
            gateway, adapter = make_gateway([coordinator_output()])

            class LostHeartbeat:
                cancel_event = threading.Event()

                def __enter__(self):
                    return self

                def __exit__(self, exc_type, exc, traceback):
                    return None

                def require_live(self):
                    self.cancel_event.set()
                    raise RuntimeError("simulated unified lease loss")

            heartbeat = LostHeartbeat()
            with SQLiteApprovalLedger(Path(self.temp.name) / "unified-loss-approval.sqlite") as approvals:
                approvals.record_decision(
                    self.run.task_id, ApprovalStage.INTAKE, "human-reviewer",
                    scope_fingerprint(self.run.spec), True,
                )
                with patch.object(execution_store, "heartbeat", return_value=heartbeat):
                    with self.assertRaises(LeaseLostError):
                        resume_claimed_execution(
                            self.run.task_id, "unified-worker", gateway,
                            execution_store, approvals, lease_claim=claim,
                        )
            # The heartbeat is checked before the provider call; lease loss must fail closed.
            self.assertEqual(adapter.calls, 0)
            self.assertEqual(execution_store.load_run(self.run.task_id).artifacts, ())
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
            ), adapter, usage_ledger=MemoryRequestQuotaStore(),
                telemetry_ledger=MemoryProviderUsageStore())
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

    def test_heartbeat_loss_during_provider_call_blocks_output_persistence(self):
        from unittest.mock import patch
        import threading
        from orchestrator.task_queue import QueueError

        queue = SQLiteTaskQueue(Path(self.store.db_path))
        try:
            self.store.save(self.run)
            queue.enqueue(self.run.task_id, {
                "task": self.run.spec.task,
                "project": self.run.spec.project,
                "allowed_paths": list(self.run.spec.allowed_paths),
            })
            claim = queue.claim_next_fenced("worker-heartbeat")
            gateway, adapter = make_gateway([coordinator_output()])

            heartbeat_instances = []

            class LostAfterProviderHeartbeat:
                def __init__(inner_self, *_args, **_kwargs):
                    inner_self.checks = 0
                    inner_self.current_claim = claim
                    inner_self.cancel_event = threading.Event()
                    heartbeat_instances.append(inner_self)

                def __enter__(inner_self):
                    return inner_self

                def __exit__(inner_self, exc_type, exc, traceback):
                    return None

                def require_live(inner_self):
                    inner_self.checks += 1
                    if inner_self.checks == 5:
                        raise QueueError("simulated heartbeat renewal failure")

            original_generate = adapter.generate

            def lose_lease_during_provider(request):
                self.assertIs(request.cancel_event, heartbeat_instances[0].cancel_event)
                heartbeat_instances[0].cancel_event.set()
                original_generate(request)

            adapter.generate = lose_lease_during_provider

            with SQLiteApprovalLedger(
                Path(self.temp.name) / "heartbeat-loss-approval.sqlite"
            ) as approvals:
                approvals.record_decision(
                    self.run.task_id, ApprovalStage.INTAKE, "human-reviewer",
                    scope_fingerprint(self.run.spec), True,
                )
                with patch(
                    "orchestrator.controller.FencedLeaseHeartbeat",
                    LostAfterProviderHeartbeat,
                ):
                    with self.assertRaisesRegex(
                        LeaseLostError, "The queue claim was lost; refusing to persist provider output."
                    ):
                        resume_claimed_task(
                            self.run.task_id, "worker-heartbeat", gateway,
                            queue, self.store, approval_ledger=approvals,
                            lease_claim=claim,
                        )

            self.assertEqual(adapter.calls, 1)
            self.assertTrue(adapter.last_request.cancel_event.is_set())
            self.assertEqual(
                self.store.load(self.run.task_id).artifacts, ()
            )
        finally:
            queue.close()

    def test_expired_claim_prevents_provider_output_from_being_persisted(self):
        gateway, adapter = make_gateway([coordinator_output()])
        guard_calls = 0

        def lose_claim_after_provider_returns():
            nonlocal guard_calls
            guard_calls += 1
            if guard_calls == 3:
                raise ControllerError("The queue claim was lost.")

        with self.assertRaises(ControllerError):
            execute_current_phase(
                self.run, gateway, self.store, lease_guard=lose_claim_after_provider_returns
            )
        saved = self.store.load(self.run.task_id)
        self.assertEqual(adapter.calls, 1)
        self.assertEqual(saved.artifacts, ())
        self.assertEqual(guard_calls, 3)

    def test_parent_owned_gateway_requires_callable_generate_method(self):
        class InvocationService:
            def invoke(self, *args, **kwargs):
                raise AssertionError("Provider invocation must not occur during capability validation.")

        class InvalidGateway:
            accounting_mode = "parent_owned"
            invocation_service = InvocationService()
            generate = None

        with self.assertRaisesRegex(ControllerError, "callable provider gateway generate method"):
            _require_queued_gateway_controls(InvalidGateway(), self.run)

    def test_queued_task_requires_shared_quota_and_provider_journal(self):
        queue = SQLiteTaskQueue(Path(self.store.db_path))
        try:
            self.store.save(self.run)
            queue.enqueue(self.run.task_id, {
                "task": self.run.spec.task,
                "project": self.run.spec.project,
                "allowed_paths": list(self.run.spec.allowed_paths),
            })
            claim = queue.claim_next_fenced("worker-1")
            adapter = SequenceAdapter([coordinator_output()])
            gateway = ProviderGateway(ProviderConfig(
                "offline", "fixture", max_requests_per_run=10,
                max_input_chars=20_000, max_output_chars=8_000,
                max_total_chars_per_run=60_000, free_tier_only=False,
            ), adapter)
            with SQLiteApprovalLedger(Path(self.temp.name) / "shared-quota-approval.sqlite") as approvals:
                approvals.record_decision(
                    self.run.task_id, ApprovalStage.INTAKE, "human-reviewer",
                    scope_fingerprint(self.run.spec), True,
                )
                with self.assertRaisesRegex(ControllerError, "shared daily request-quota"):
                    resume_claimed_task(
                        self.run.task_id, "worker-1", gateway, queue, self.store,
                        approval_ledger=approvals, lease_claim=claim,
                    )
            self.assertEqual(adapter.calls, 0)
        finally:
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


if __name__ == "__main__":
    unittest.main()
