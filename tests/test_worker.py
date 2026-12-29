import sqlite3
from dataclasses import replace
import subprocess
import sys
import tempfile
import textwrap
import unittest
from pathlib import Path

from orchestrator.approvals import ApprovalStage, SQLiteApprovalLedger, scope_fingerprint
from orchestrator.dispatcher import Artifact, create_run
from orchestrator.agents import Phase, Role
from orchestrator.providers import ProviderConfig, ProviderFailure, ProviderGateway
from orchestrator.task_contract import TaskSpec
from orchestrator.storage import SQLiteRunStore
from orchestrator.task_queue import QueueStatus, SQLiteTaskQueue
from orchestrator.provider_usage import SQLiteProviderUsageLedger
from orchestrator.provider_invocation_journal import SQLiteProviderInvocationJournal
from orchestrator.worker import run_one_iteration


class NeverCalledGateway:
    provider_id = "offline"
    model_id = "fixture"

    def generate(self, request):
        raise AssertionError("Provider must not be called for a missing saved run.")


class StaticOutputAdapter:
    provider_id = "offline"
    model_id = "fixture"

    def __init__(self, output):
        self.output = output
        self.calls = []

    def generate(self, request):
        self.calls.append(request)
        return self.output


class RateLimitedAdapter:
    provider_id = "offline"
    model_id = "fixture"

    def __init__(self, failure):
        self.failure = failure

    def generate(self, request):
        raise self.failure


class WorkerIterationTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.db = str(Path(self.temp.name) / "worker.sqlite3")
        self.queue = SQLiteTaskQueue(self.db)
        self.store = SQLiteRunStore(self.db)
        self.approvals = SQLiteApprovalLedger(self.db)

    def tearDown(self):
        self.approvals.close()
        self.store.close()
        self.queue.close()
        self.temp.cleanup()

    def test_replacement_worker_reuses_saved_artifact_without_new_provider_attempt(self):
        from datetime import datetime, timedelta, timezone
        import json

        task_id = "worker-replacement-saved-artifact"
        spec = TaskSpec(
            "Verify a replacement worker reuses the saved artifact and original provider lineage.",
            "AI Developer", ("orchestrator/worker.py",),
        )
        run = create_run(spec, task_id)
        self.store.save(run)
        self.queue.enqueue(task_id, {
            "task": spec.task, "project": spec.project,
            "allowed_paths": list(spec.allowed_paths),
        })
        self.approvals.record_decision(
            task_id, ApprovalStage.INTAKE, "human-reviewer",
            scope_fingerprint(spec), True,
        )
        ledger = SQLiteProviderUsageLedger(
            str(Path(self.temp.name) / "provider-replacement.sqlite")
        )
        adapter = StaticOutputAdapter(json.dumps({
            "task_record": "Scope captured",
            "status_report": "Ready",
        }))
        gateway = ProviderGateway(
            ProviderConfig("offline", "fixture", free_tier_only=False),
            adapter, telemetry_ledger=ledger,
        )
        first_time = datetime.now(timezone.utc)
        try:
            first = run_one_iteration(
                "worker-original", gateway, self.queue, self.store,
                self.approvals, now=first_time,
            )
            self.assertEqual(first.outcome, "PHASE_EXECUTED")
            saved = self.store.load(task_id)
            self.assertEqual(len(saved.artifacts), 2)
            self.assertEqual(len(adapter.calls), 1)
            first_events = ledger.list_request_events(
                task_id=task_id, phase=run.workflow.phase.value
            )
            self.assertEqual(
                [event["event_type"] for event in first_events],
                ["started", "response_received"],
            )
            original_attempt = first_events[0]["attempt_id"]
            original_execution = first_events[0]["execution_id"]
            original_revision = first_events[0]["request_revision"]
            self.assertTrue(original_execution)
            self.assertTrue(original_revision)
            self.assertTrue(all(
                artifact.attempt_id == original_attempt
                and artifact.execution_id == original_execution
                and artifact.request_revision == original_revision
                for artifact in saved.artifacts
            ))

            replacement_time = first_time + timedelta(hours=1)
            second = run_one_iteration(
                "worker-replacement", gateway, self.queue, self.store,
                self.approvals, now=replacement_time,
            )
            self.assertEqual(second.outcome, "PHASE_EXECUTED")
            self.assertEqual(len(adapter.calls), 1)
            after = self.store.load(task_id)
            self.assertEqual(after.artifacts, saved.artifacts)
            events = ledger.list_request_events(
                task_id=task_id, phase=run.workflow.phase.value
            )
            self.assertEqual(
                [event["event_type"] for event in events],
                ["started", "response_received"],
            )
            self.assertEqual(events[0]["attempt_id"], original_attempt)
            self.assertEqual(events[0]["execution_id"], original_execution)
            self.assertEqual(events[0]["request_revision"], original_revision)
            self.assertEqual(self.queue.get(task_id).worker_id, "worker-replacement")
        finally:
            ledger.close()

    def test_confirmed_429_schedules_retry_in_real_worker_iteration(self):
        from datetime import datetime, timezone
        task_id = "worker-rate-limit"
        spec = TaskSpec("Implement a bounded worker.", "AI Developer", ("orchestrator/worker.py",))
        run = create_run(spec, task_id)
        self.store.save(run)
        self.queue.enqueue(task_id, {
            "task": spec.task, "project": spec.project,
            "allowed_paths": list(spec.allowed_paths),
        })
        self.approvals.record_decision(
            task_id, ApprovalStage.INTAKE, "human-reviewer",
            scope_fingerprint(spec), True,
        )
        failure = ProviderFailure(
            "rate limited", failure_class="rate_limited",
            request_outcome="rejected", safe_to_retry=True,
            retry_after_seconds=30,
        )
        gateway = ProviderGateway(
            ProviderConfig("offline", "fixture", free_tier_only=False),
            RateLimitedAdapter(failure),
        )
        now = datetime.now(timezone.utc)
        result = run_one_iteration(
            "worker-rate-limit", gateway, self.queue, self.store, self.approvals,
            now=now,
        )
        self.assertEqual(result.outcome, "RETRY_SCHEDULED")
        task = self.queue.get(task_id)
        self.assertEqual(task.status, QueueStatus.PENDING)
        self.assertGreaterEqual(
            datetime.fromisoformat(task.next_attempt_at),
            now + __import__("datetime").timedelta(seconds=30),
        )
        self.assertEqual(self.queue.events_for(task_id)[-1].event_type, "retry_scheduled")

    def test_confirmed_429_with_journal_remains_retryable_after_due_time(self):
        from datetime import datetime, timedelta, timezone
        task_id = "worker-rate-limit-journaled"
        spec = TaskSpec("Implement a bounded worker.", "AI Developer", ("orchestrator/worker.py",))
        run = create_run(spec, task_id)
        self.store.save(run)
        self.queue.enqueue(task_id, {
            "task": spec.task, "project": spec.project,
            "allowed_paths": list(spec.allowed_paths),
        })
        self.approvals.record_decision(
            task_id, ApprovalStage.INTAKE, "human-reviewer",
            scope_fingerprint(spec), True,
        )
        failure = ProviderFailure(
            "rate limited", failure_class="rate_limited",
            request_outcome="rejected", safe_to_retry=True,
            retry_after_seconds=30,
        )
        ledger = SQLiteProviderUsageLedger(str(Path(self.temp.name) / "provider-rate-limit.sqlite"))
        gateway = ProviderGateway(
            ProviderConfig("offline", "fixture", free_tier_only=False),
            RateLimitedAdapter(failure), telemetry_ledger=ledger,
        )
        now = datetime.now(timezone.utc)
        try:
            first = run_one_iteration(
                "worker-rate-limit-journaled", gateway, self.queue, self.store,
                self.approvals, now=now,
            )
            self.assertEqual(first.outcome, "RETRY_SCHEDULED")
            second = run_one_iteration(
                "worker-rate-limit-journaled", gateway, self.queue, self.store,
                self.approvals, now=now + timedelta(seconds=60),
            )
            self.assertEqual(second.outcome, "RETRY_SCHEDULED")
            events = ledger.list_request_events(task_id=task_id, phase=run.workflow.phase.value)
            self.assertEqual(
                [event["event_type"] for event in events],
                ["started", "provider_rejected", "started", "provider_rejected"],
            )
            attempt_ids = {event["attempt_id"] for event in events}
            self.assertEqual(len(attempt_ids), 2)
            self.assertTrue(all(event["execution_id"] for event in events))
            self.assertEqual(len({event["execution_id"] for event in events}), 1)
            self.assertTrue(all(event["request_revision"] for event in events))
            self.assertEqual(len({event["request_revision"] for event in events}), 1)
            self.assertEqual(self.queue.get(task_id).status, QueueStatus.PENDING)
        finally:
            ledger.close()

    def test_ambiguous_provider_failure_blocks_real_worker_iteration(self):
        from datetime import datetime, timezone
        task_id = "worker-ambiguous"
        spec = TaskSpec("Implement a bounded worker.", "AI Developer", ("orchestrator/worker.py",))
        run = create_run(spec, task_id)
        self.store.save(run)
        self.queue.enqueue(task_id, {
            "task": spec.task, "project": spec.project,
            "allowed_paths": list(spec.allowed_paths),
        })
        self.approvals.record_decision(
            task_id, ApprovalStage.INTAKE, "human-reviewer",
            scope_fingerprint(spec), True,
        )
        failure = ProviderFailure(
            "timeout", failure_class="unknown",
            request_outcome="ambiguous", safe_to_retry=False,
        )
        gateway = ProviderGateway(
            ProviderConfig("offline", "fixture", free_tier_only=False),
            RateLimitedAdapter(failure),
        )
        result = run_one_iteration(
            "worker-ambiguous", gateway, self.queue, self.store, self.approvals,
            now=datetime.now(timezone.utc),
        )
        self.assertEqual(result.outcome, "BLOCKED")
        self.assertEqual(self.queue.get(task_id).status, QueueStatus.BLOCKED)
        self.assertEqual(self.queue.events_for(task_id)[-1].event_type, "blocked")

    def test_worker_blocks_claim_when_post_claim_recovery_inspection_fails(self):
        from unittest.mock import patch
        from orchestrator.worker import WorkerError

        task_id = "worker-post-claim-inspection-failure"
        spec = TaskSpec("Do not start if recovery inspection becomes unavailable.", "AI Developer", ("orchestrator/worker.py",))
        run = create_run(spec, task_id)
        self.store.save(run)
        self.queue.enqueue(task_id, {
            "task": spec.task, "project": spec.project,
            "allowed_paths": list(spec.allowed_paths),
        })
        self.approvals.record_decision(
            task_id, ApprovalStage.INTAKE, "human-reviewer",
            scope_fingerprint(spec), True,
        )
        ledger = SQLiteProviderUsageLedger(str(Path(self.temp.name) / "provider-post-claim.sqlite3"))
        gateway = ProviderGateway(
            ProviderConfig("offline", "fixture", free_tier_only=False),
            NeverCalledGateway(), telemetry_ledger=ledger,
        )
        safe_report = {"ok": True, "items": [{"task_id": task_id, "provider_safety": "safe"}]}
        try:
            with patch(
                "orchestrator.worker._provider_recovery_report",
                side_effect=[safe_report, WorkerError("inspection unavailable")],
            ):
                result = run_one_iteration(
                    "worker-post-claim-inspection", gateway,
                    self.queue, self.store, self.approvals,
                )
            self.assertEqual(result.outcome, "BLOCKED")
            self.assertEqual(result.reason_code, "RecoveryInspectionFailure")
            self.assertEqual(self.queue.get(task_id).status, QueueStatus.BLOCKED)
            self.assertEqual(self.queue.events_for(task_id)[-1].event_type, "blocked")
        finally:
            ledger.close()

    def test_worker_blocks_unresolved_provider_request_before_duplicate_call(self):
        task_id = "worker-recovery-unknown"
        spec = TaskSpec("Implement a bounded worker.", "AI Developer", ("orchestrator/worker.py",))
        run = create_run(spec, task_id)
        self.store.save(run)
        self.queue.enqueue(task_id, {
            "task": spec.task, "project": spec.project,
            "allowed_paths": list(spec.allowed_paths),
        })
        self.approvals.record_decision(
            task_id, ApprovalStage.INTAKE, "human-reviewer",
            scope_fingerprint(spec), True,
        )
        ledger = SQLiteProviderUsageLedger(str(Path(self.temp.name) / "provider.sqlite3"))
        ledger.begin_request(
            provider_id="offline", model_id="fixture", role="SPECIALIST_ENGINEER",
            task_id=task_id, phase=run.workflow.phase.value,
        )
        gateway = ProviderGateway(
            ProviderConfig("offline", "fixture", free_tier_only=False),
            NeverCalledGateway(), telemetry_ledger=ledger,
        )
        try:
            result = run_one_iteration("worker-recovery", gateway, self.queue, self.store, self.approvals)
            self.assertEqual(result.outcome, "BLOCKED")
            self.assertEqual(result.reason_code, "ProviderReconciliationRequired")
            self.assertEqual(self.queue.get(task_id).status, QueueStatus.BLOCKED)
            self.assertIn("no duplicate request was sent", self.queue.events_for(task_id)[-1].reason)
        finally:
            ledger.close()

    def test_worker_blocks_response_without_matching_saved_artifact(self):
        task_id = "worker-recovery-response"
        spec = TaskSpec("Implement a bounded worker.", "AI Developer", ("orchestrator/worker.py",))
        run = create_run(spec, task_id)
        self.store.save(run)
        self.queue.enqueue(task_id, {
            "task": spec.task, "project": spec.project,
            "allowed_paths": list(spec.allowed_paths),
        })
        self.approvals.record_decision(
            task_id, ApprovalStage.INTAKE, "human-reviewer",
            scope_fingerprint(spec), True,
        )
        ledger = SQLiteProviderUsageLedger(str(Path(self.temp.name) / "provider-response.sqlite3"))
        attempt = ledger.begin_request(
            provider_id="offline", model_id="fixture", role="SPECIALIST_ENGINEER",
            task_id=task_id, phase=run.workflow.phase.value,
        )
        ledger.finish_request(attempt, "response_received")
        gateway = ProviderGateway(
            ProviderConfig("offline", "fixture", free_tier_only=False),
            NeverCalledGateway(), telemetry_ledger=ledger,
        )
        try:
            result = run_one_iteration("worker-recovery", gateway, self.queue, self.store, self.approvals)
            self.assertEqual(result.outcome, "BLOCKED")
            self.assertEqual(result.reason_code, "ProviderReconciliationRequired")
            self.assertEqual(self.queue.get(task_id).status, QueueStatus.BLOCKED)
        finally:
            ledger.close()

    def test_worker_fails_closed_when_handoff_journal_is_corrupt_before_claim(self):
        from orchestrator.handoff_journal import SQLiteHandoffJournal
        from orchestrator.worker import WorkerError
        with SQLiteHandoffJournal(self.db) as journal:
            journal.record_handoff(
                task_id="journal-task", from_agent="lead", to_agent="qa",
                phase="qa", artifact_digests=("a" * 64,),
                idempotency_key="journal-event-1", occurred_at=1,
            )
        with sqlite3.connect(self.db) as connection:
            connection.execute("DROP TRIGGER agent_handoff_events_no_update")
            connection.execute(
                "UPDATE agent_handoff_events SET phase='tampered' WHERE sequence=1"
            )
        with self.assertRaises(WorkerError):
            run_one_iteration(
                "worker-corrupt-handoff", NeverCalledGateway(),
                self.queue, self.store, self.approvals,
            )
        self.assertIsNone(self.queue.get("unrelated-task"))

    def test_worker_rejects_missing_handoff_journal_when_artifacts_exist(self):
        from orchestrator.worker import WorkerError
        spec = TaskSpec("Existing artifact task", "AI Developer", ("src/a.py",))
        run = create_run(spec, "legacy-artifact-task")
        run = replace(run, artifacts=(Artifact(
            "legacy-artifact-1", run.task_id, Role.COORDINATOR,
            "task_record", "Captured task scope", Phase.INTAKE,
        ),))
        self.store.save(run)
        with sqlite3.connect(self.db) as connection:
            connection.execute("DROP TABLE IF EXISTS agent_handoff_events")
        with self.assertRaises(WorkerError):
            run_one_iteration(
                "worker-missing-handoff", NeverCalledGateway(),
                self.queue, self.store, self.approvals,
            )

    def test_worker_fails_closed_when_provider_journal_is_corrupt(self):
        task_id = "worker-recovery-corrupt"
        spec = TaskSpec("Implement a bounded worker.", "AI Developer", ("orchestrator/worker.py",))
        run = create_run(spec, task_id)
        self.store.save(run)
        self.queue.enqueue(task_id, {
            "task": spec.task, "project": spec.project,
            "allowed_paths": list(spec.allowed_paths),
        })
        ledger = SQLiteProviderUsageLedger(str(Path(self.temp.name) / "provider-corrupt.sqlite3"))
        with ledger._connection:
            ledger._connection.execute(
                "INSERT INTO provider_request_events(attempt_id,occurred_at,provider_id,model_id,role,task_id,phase,event_type) "
                "VALUES('bad','2026-12-20T00:00:00+00:00','offline','fixture','SPECIALIST_ENGINEER',?,?, 'response_received')",
                (task_id, run.workflow.phase.value),
            )
        gateway = ProviderGateway(
            ProviderConfig("offline", "fixture", free_tier_only=False),
            NeverCalledGateway(), telemetry_ledger=ledger,
        )
        try:
            with self.assertRaisesRegex(Exception, "inspection failed closed"):
                run_one_iteration("worker-recovery", gateway, self.queue, self.store, self.approvals)
            self.assertEqual(self.queue.get(task_id).status, QueueStatus.PENDING)
        finally:
            ledger.close()

    def test_network_adapter_requires_durable_request_journal_before_claim(self):
        from orchestrator.openai_compatible import OpenAICompatibleAdapter
        from orchestrator.worker import WorkerError

        task_id = "worker-network-no-journal"
        spec = TaskSpec("Do not start without a durable request journal.", "AI Developer", ("src/a.py",))
        self.store.save(create_run(spec, task_id))
        self.queue.enqueue(task_id, {
            "task": spec.task, "project": spec.project,
            "allowed_paths": list(spec.allowed_paths),
        })
        adapter = OpenAICompatibleAdapter(
            provider_id="openai-compatible", model_id="test-model",
            endpoint="https://api.example.test/v1/chat/completions",
            api_key_env="TEST_PROVIDER_API_KEY",
        )
        gateway = ProviderGateway(
            ProviderConfig("openai-compatible", "test-model", free_tier_only=False),
            adapter,
        )
        with self.assertRaisesRegex(WorkerError, "require a durable request journal"):
            run_one_iteration(
                "worker-network-no-journal", gateway,
                self.queue, self.store, self.approvals,
            )
        self.assertEqual(self.queue.get(task_id).status, QueueStatus.PENDING)

    def test_idle_worker_does_not_call_provider(self):
        result = run_one_iteration(
            "worker-a", NeverCalledGateway(), self.queue, self.store, self.approvals
        )
        self.assertEqual(result.outcome, "IDLE")
        self.assertIsNone(result.task_id)

    def test_missing_persisted_run_is_blocked_without_provider_call(self):
        self.queue.enqueue("worker-task", {
            "task": "Implement bounded worker.",
            "project": "AI Developer",
            "allowed_paths": ["orchestrator/worker.py"],
        })
        result = run_one_iteration(
            "worker-a", NeverCalledGateway(), self.queue, self.store, self.approvals
        )
        self.assertEqual(result.outcome, "BLOCKED")
        self.assertEqual(result.reason_code, "ControllerError")
        queued = self.queue.get("worker-task")
        self.assertEqual(queued.status, QueueStatus.BLOCKED)
        events = self.queue.events_for("worker-task")
        self.assertEqual(events[-1].event_type, "blocked")
        self.assertIn("ControllerError", events[-1].reason)


    def test_worker_blocks_after_crash_after_response_receipt_before_artifact_save(self):
        from datetime import datetime, timedelta, timezone

        task_id = "worker-crash-after-response-receipt"
        spec = TaskSpec(
            "Do not repeat a provider request after its response receipt is persisted.",
            "AI Developer",
            ("orchestrator/worker.py",),
        )
        run = create_run(spec, task_id)
        self.store.save(run)
        self.queue.enqueue(task_id, {
            "task": spec.task,
            "project": spec.project,
            "allowed_paths": list(spec.allowed_paths),
        })
        self.approvals.record_decision(
            task_id, ApprovalStage.INTAKE, "human-reviewer",
            scope_fingerprint(spec), True,
        )

        provider_db = str(Path(self.temp.name) / "provider-response-crash.sqlite3")
        with SQLiteProviderUsageLedger(provider_db):
            pass

        script = textwrap.dedent(
            """
            import os
            import sys
            from orchestrator.approvals import SQLiteApprovalLedger
            from orchestrator.providers import ProviderConfig, ProviderGateway
            from orchestrator.provider_usage import SQLiteProviderUsageLedger
            from orchestrator.storage import SQLiteRunStore
            from orchestrator.task_queue import SQLiteTaskQueue
            from orchestrator.worker import run_one_iteration

            class CrashAfterResponseReceipt(SQLiteProviderUsageLedger):
                def finish_request(self, attempt_id, event_type, **kwargs):
                    result = super().finish_request(attempt_id, event_type, **kwargs)
                    if event_type == "response_received":
                        os._exit(31)
                    return result

            class SuccessfulLocalAdapter:
                provider_id = "offline"
                model_id = "fixture"
                def generate(self, request):
                    return "Local fixture response; no network request."

            queue = SQLiteTaskQueue(sys.argv[1])
            store = SQLiteRunStore(sys.argv[1])
            approvals = SQLiteApprovalLedger(sys.argv[1])
            ledger = CrashAfterResponseReceipt(sys.argv[2])
            gateway = ProviderGateway(
                ProviderConfig("offline", "fixture", free_tier_only=False),
                SuccessfulLocalAdapter(),
                telemetry_ledger=ledger,
            )
            run_one_iteration(
                "worker-crash-after-response", gateway, queue, store, approvals
            )
            os._exit(32)
            """
        )
        completed = subprocess.run(
            [sys.executable, "-c", script, self.db, provider_db],
            cwd=Path(__file__).resolve().parents[1],
            capture_output=True,
            text=True,
            timeout=20,
        )
        self.assertEqual(completed.returncode, 31, completed.stderr)

        recovery_ledger = SQLiteProviderUsageLedger(provider_db)
        recovery_gateway = ProviderGateway(
            ProviderConfig("offline", "fixture", free_tier_only=False),
            NeverCalledGateway(),
            telemetry_ledger=recovery_ledger,
        )
        try:
            result = run_one_iteration(
                "worker-after-response-crash", recovery_gateway,
                self.queue, self.store, self.approvals,
                now=datetime.now(timezone.utc) + timedelta(days=1),
            )
            self.assertEqual(result.outcome, "BLOCKED")
            self.assertEqual(result.reason_code, "ProviderReconciliationRequired")
            self.assertEqual(self.queue.get(task_id).status, QueueStatus.BLOCKED)
            events = recovery_ledger.list_request_events(
                task_id=task_id, phase=run.workflow.phase.value
            )
            self.assertEqual(
                [event["event_type"] for event in events],
                ["started", "response_received"],
            )
            self.assertEqual(self.store.load(task_id).artifacts, ())
        finally:
            recovery_ledger.close()

    def test_worker_blocks_after_process_crash_between_request_start_and_adapter_call(self):
        from datetime import datetime, timedelta, timezone

        task_id = "worker-process-crash-after-journal"
        spec = TaskSpec(
            "Recover safely after a worker process exits.",
            "AI Developer",
            ("orchestrator/worker.py",),
        )
        run = create_run(spec, task_id)
        self.store.save(run)
        self.queue.enqueue(task_id, {
            "task": spec.task,
            "project": spec.project,
            "allowed_paths": list(spec.allowed_paths),
        })
        self.approvals.record_decision(
            task_id, ApprovalStage.INTAKE, "human-reviewer",
            scope_fingerprint(spec), True,
        )

        provider_db = str(Path(self.temp.name) / "provider-process-crash.sqlite3")
        with SQLiteProviderUsageLedger(provider_db):
            pass

        script = textwrap.dedent(
            """
            import os
            import sys
            from orchestrator.approvals import SQLiteApprovalLedger
            from orchestrator.providers import ProviderConfig, ProviderGateway
            from orchestrator.provider_usage import SQLiteProviderUsageLedger
            from orchestrator.storage import SQLiteRunStore
            from orchestrator.task_queue import SQLiteTaskQueue
            from orchestrator.worker import run_one_iteration

            class CrashImmediatelyAfterJournalStart:
                provider_id = "offline"
                model_id = "fixture"
                def generate(self, request):
                    os._exit(29)

            queue = SQLiteTaskQueue(sys.argv[1])
            store = SQLiteRunStore(sys.argv[1])
            approvals = SQLiteApprovalLedger(sys.argv[1])
            ledger = SQLiteProviderUsageLedger(sys.argv[2])
            gateway = ProviderGateway(
                ProviderConfig("offline", "fixture", free_tier_only=False),
                CrashImmediatelyAfterJournalStart(),
                telemetry_ledger=ledger,
            )
            run_one_iteration(
                "worker-crash-before-adapter", gateway, queue, store, approvals
            )
            os._exit(30)
            """
        )
        completed = subprocess.run(
            [sys.executable, "-c", script, self.db, provider_db],
            cwd=Path(__file__).resolve().parents[1],
            capture_output=True,
            text=True,
            timeout=20,
        )
        self.assertEqual(completed.returncode, 29, completed.stderr)

        recovery_ledger = SQLiteProviderUsageLedger(provider_db)
        recovery_gateway = ProviderGateway(
            ProviderConfig("offline", "fixture", free_tier_only=False),
            NeverCalledGateway(),
            telemetry_ledger=recovery_ledger,
        )
        try:
            result = run_one_iteration(
                "worker-after-crash", recovery_gateway,
                self.queue, self.store, self.approvals,
                now=datetime.now(timezone.utc) + timedelta(days=1),
            )
            self.assertEqual(result.outcome, "BLOCKED")
            self.assertEqual(result.reason_code, "ProviderReconciliationRequired")
            self.assertEqual(self.queue.get(task_id).status, QueueStatus.BLOCKED)
            events = recovery_ledger.list_request_events(
                task_id=task_id, phase=run.workflow.phase.value
            )
            self.assertEqual([event["event_type"] for event in events], ["started"])
        finally:
            recovery_ledger.close()


if __name__ == "__main__":
    unittest.main()


class WorkerLoopTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.db = str(Path(self.temp.name) / "loop.sqlite3")
        self.queue = SQLiteTaskQueue(self.db)
        self.store = SQLiteRunStore(self.db)
        self.approvals = SQLiteApprovalLedger(self.db)

    def tearDown(self):
        self.approvals.close()
        self.store.close()
        self.queue.close()
        self.temp.cleanup()

    def test_retry_scheduled_outcome_is_counted_separately_from_blocked(self):
        from orchestrator.worker import WorkerIteration, run_worker_loop
        report = run_worker_loop(
            "worker-retry-count", NeverCalledGateway(), self.queue, self.store, self.approvals,
            max_iterations=2, idle_sleep_seconds=0.01, max_idle_sleep_seconds=0.02,
            iteration_runner=lambda worker_id, *args, **kwargs:
                WorkerIteration("task", worker_id, "RETRY_SCHEDULED"),
            sleeper=lambda _: None,
        )
        self.assertEqual(report.retry_scheduled, 2)
        self.assertEqual(report.blocked, 0)

    def test_idle_backoff_is_capped_and_loop_is_bounded(self):
        from orchestrator.worker import WorkerIteration, run_worker_loop

        sleeps = []
        def idle_runner(worker_id, gateway, queue, store, approvals, **kwargs):
            return WorkerIteration(None, worker_id, "IDLE")

        report = run_worker_loop(
            "worker-loop", NeverCalledGateway(), self.queue, self.store, self.approvals,
            max_iterations=4, idle_sleep_seconds=1, max_idle_sleep_seconds=3,
            idle_jitter_ratio=0, sleeper=sleeps.append, iteration_runner=idle_runner,
        )
        self.assertEqual(report.iterations, 4)
        self.assertEqual(report.idle, 4)
        self.assertEqual(report.stop_reason, "iteration_limit")
        self.assertEqual(sleeps, [1.0, 2.0, 3.0, 3.0])

    def test_stop_is_checked_before_claiming(self):
        from orchestrator.worker import run_worker_loop

        report = run_worker_loop(
            "worker-stop", NeverCalledGateway(), self.queue, self.store, self.approvals,
            max_iterations=5, should_stop=lambda: True,
            sleeper=lambda _: self.fail("must not sleep"),
        )
        self.assertEqual(report.iterations, 0)
        self.assertEqual(report.stop_reason, "stop_requested")

    def test_stop_during_active_iteration_drains_current_iteration_before_exit(self):
        from orchestrator.worker import WorkerIteration, run_worker_loop

        stop = {"requested": False}
        calls = []

        def active_iteration(worker_id, gateway, queue, store, approvals, **kwargs):
            calls.append(worker_id)
            stop["requested"] = True
            return WorkerIteration("task-active", worker_id, "PHASE_EXECUTED")

        report = run_worker_loop(
            "worker-drain", NeverCalledGateway(), self.queue, self.store, self.approvals,
            max_iterations=5, should_stop=lambda: stop["requested"],
            iteration_runner=active_iteration,
        )
        self.assertEqual(calls, ["worker-drain"])
        self.assertEqual(report.iterations, 1)
        self.assertEqual(report.executed, 1)
        self.assertEqual(report.stop_reason, "stop_requested")

    def test_idle_backoff_jitter_spreads_polling_without_exceeding_configured_cap(self):
        from orchestrator.worker import WorkerIteration, run_worker_loop

        sleeps = []
        samples = iter((0.0, 1.0, 0.5, 0.0))
        def idle_runner(worker_id, gateway, queue, store, approvals, **kwargs):
            return WorkerIteration(None, worker_id, "IDLE")

        report = run_worker_loop(
            "worker-jitter", NeverCalledGateway(), self.queue, self.store, self.approvals,
            max_iterations=4, idle_sleep_seconds=1, max_idle_sleep_seconds=3,
            idle_jitter_ratio=0.2, jitter_source=lambda: next(samples),
            sleeper=sleeps.append, iteration_runner=idle_runner,
        )
        self.assertEqual(report.idle, 4)
        for actual, expected in zip(sleeps, [0.8, 2.4, 3.0, 2.4]):
            self.assertAlmostEqual(actual, expected, places=12)

    def test_invalid_idle_jitter_configuration_fails_closed(self):
        from orchestrator.worker import WorkerError, run_worker_loop

        with self.assertRaises(WorkerError):
            run_worker_loop(
                "worker-jitter-invalid", NeverCalledGateway(), self.queue, self.store,
                self.approvals, max_iterations=1, idle_jitter_ratio=0.6,
            )

    def test_invalid_jitter_sample_fails_closed(self):
        from orchestrator.worker import WorkerError, run_worker_loop

        with self.assertRaises(WorkerError):
            run_worker_loop(
                "worker-jitter-invalid-sample", NeverCalledGateway(), self.queue,
                self.store, self.approvals, max_iterations=1,
                jitter_source=lambda: 1.5, sleeper=lambda _: None,
                iteration_runner=lambda worker_id, *args, **kwargs:
                    __import__("orchestrator.worker", fromlist=["WorkerIteration"]).WorkerIteration(
                        None, worker_id, "IDLE"
                    ),
            )

    def test_invalid_unbounded_loop_limit_is_rejected(self):
        from orchestrator.worker import WorkerError, run_worker_loop

        with self.assertRaises(WorkerError):
            run_worker_loop(
                "worker-invalid", NeverCalledGateway(), self.queue, self.store, self.approvals,
                max_iterations=0,
            )


    def test_heartbeat_cleanup_failure_does_not_mask_primary_worker_error(self):
        from unittest.mock import patch
        from orchestrator.worker import WorkerError, run_registered_worker_loop
        from orchestrator.worker_fleet import SQLiteWorkerFleet, WorkerFleetError

        fleet = SQLiteWorkerFleet(self.db, stale_after_seconds=30)

        class FailingHeartbeat:
            def __init__(self, *args, **kwargs):
                pass

            def start(self):
                return self

            def require_live(self):
                raise WorkerFleetError("registration was superseded")

            def stop(self):
                raise WorkerFleetError("heartbeat thread stopped after loss")

        try:
            with patch("orchestrator.worker_fleet._FleetHeartbeatThread", FailingHeartbeat):
                with self.assertRaisesRegex(
                    WorkerError, "Worker fleet registration or heartbeat failed"
                ):
                    run_registered_worker_loop(
                        "worker-cleanup-error", NeverCalledGateway(),
                        self.queue, self.store, self.approvals, fleet,
                        max_iterations=1, heartbeat_interval_seconds=1,
                    )
            presence = fleet.list_workers()[0]
            self.assertEqual(presence.state, "stopped")
        finally:
            fleet.close()


class WorkerIsolatedDispatchCrashTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.db = str(Path(self.temp.name) / "worker-isolated.sqlite3")
        self.provider_db = str(Path(self.temp.name) / "provider-ledger.sqlite3")
        self.invocation_db = str(Path(self.temp.name) / "provider-invocation.sqlite3")
        self.queue = SQLiteTaskQueue(self.db)
        self.store = SQLiteRunStore(self.db)
        self.approvals = SQLiteApprovalLedger(self.db)

    def tearDown(self):
        self.approvals.close()
        self.store.close()
        self.queue.close()
        self.temp.cleanup()

    def test_worker_crash_after_isolated_child_start_is_blocked_without_reissue(self):
        from datetime import datetime, timedelta, timezone

        task_id = "worker-isolated-child-crash"
        spec = TaskSpec(
            "Verify the worker and isolated invocation journals stay correlated after a crash.",
            "AI Developer",
            ("orchestrator/worker.py",),
        )
        run = create_run(spec, task_id)
        self.store.save(run)
        self.queue.enqueue(task_id, {
            "task": spec.task,
            "project": spec.project,
            "allowed_paths": list(spec.allowed_paths),
        })
        self.approvals.record_decision(
            task_id, ApprovalStage.INTAKE, "human-reviewer",
            scope_fingerprint(spec), True,
        )

        with SQLiteProviderUsageLedger(self.provider_db):
            pass

        script = textwrap.dedent(
            """
            import os
            import sys
            from orchestrator.approvals import SQLiteApprovalLedger
            from orchestrator.isolated_provider_adapter import IsolatedOpenRouterAdapter
            from orchestrator.provider_invocation_journal import SQLiteProviderInvocationJournal
            from orchestrator.provider_usage import SQLiteProviderUsageLedger
            from orchestrator.providers import ProviderConfig, ProviderGateway
            from orchestrator.storage import SQLiteRunStore
            from orchestrator.task_queue import SQLiteTaskQueue
            import orchestrator.provider_dispatch_runner as dispatch_runner
            from orchestrator.worker import run_one_iteration

            def crash_after_child_started(request, api_key, **kwargs):
                kwargs["on_started"]()
                os._exit(35)

            dispatch_runner.launch_provider_invocation = crash_after_child_started

            queue = SQLiteTaskQueue(sys.argv[1])
            store = SQLiteRunStore(sys.argv[1])
            approvals = SQLiteApprovalLedger(sys.argv[1])
            provider_ledger = SQLiteProviderUsageLedger(sys.argv[2])
            invocation_journal = SQLiteProviderInvocationJournal(sys.argv[3])
            adapter = IsolatedOpenRouterAdapter(
                "openai/gpt-oss-120b:free",
                invocation_journal,
                cwd=os.getcwd(),
            )
            gateway = ProviderGateway(
                ProviderConfig(
                    "openrouter", "openai/gpt-oss-120b:free",
                    free_tier_only=False,
                ),
                adapter,
                telemetry_ledger=provider_ledger,
            )
            run_one_iteration(
                "worker-isolated-crash", gateway, queue, store, approvals
            )
            os._exit(36)
            """
        )
        env = dict(__import__("os").environ)
        env["OPENROUTER_API_KEY"] = "test-only-not-a-real-credential"
        completed = subprocess.run(
            [sys.executable, "-c", script, self.db, self.provider_db, self.invocation_db],
            cwd=Path(__file__).resolve().parents[1],
            env=env,
            capture_output=True,
            text=True,
            timeout=20,
        )
        self.assertEqual(completed.returncode, 35, completed.stderr)

        recovery_ledger = SQLiteProviderUsageLedger(self.provider_db)
        invocation_journal = SQLiteProviderInvocationJournal(self.invocation_db)
        recovery_gateway = ProviderGateway(
            ProviderConfig("offline", "fixture", free_tier_only=False),
            NeverCalledGateway(),
            telemetry_ledger=recovery_ledger,
        )
        try:
            request_events = recovery_ledger.list_request_events(
                task_id=task_id, phase=run.workflow.phase.value
            )
            self.assertEqual(
                [event["event_type"] for event in request_events],
                ["started"],
            )
            attempt_id = request_events[0]["attempt_id"]
            self.assertEqual(
                [event["event_type"] for event in invocation_journal.list_events(attempt_id)],
                ["dispatch_committed", "child_started"],
            )

            result = run_one_iteration(
                "worker-after-isolated-crash",
                recovery_gateway,
                self.queue,
                self.store,
                self.approvals,
                now=datetime.now(timezone.utc) + timedelta(days=1),
            )
            self.assertEqual(result.outcome, "BLOCKED")
            self.assertEqual(result.reason_code, "ProviderReconciliationRequired")
            self.assertEqual(self.queue.get(task_id).status, QueueStatus.BLOCKED)
            self.assertEqual(
                [event["event_type"] for event in recovery_ledger.list_request_events(
                    task_id=task_id, phase=run.workflow.phase.value
                )],
                ["started"],
            )
            self.assertEqual(
                [event["event_type"] for event in invocation_journal.list_events(attempt_id)],
                ["dispatch_committed", "child_started"],
            )
        finally:
            invocation_journal.close()
            recovery_ledger.close()


    def test_worker_crash_after_isolated_response_receipt_is_blocked_without_reissue(self):
        from datetime import datetime, timedelta, timezone

        task_id = "worker-isolated-response-crash"
        spec = TaskSpec(
            "Verify no provider reissue occurs after an isolated response is durably received.",
            "AI Developer",
            ("orchestrator/worker.py",),
        )
        run = create_run(spec, task_id)
        self.store.save(run)
        self.queue.enqueue(task_id, {
            "task": spec.task,
            "project": spec.project,
            "allowed_paths": list(spec.allowed_paths),
        })
        self.approvals.record_decision(
            task_id, ApprovalStage.INTAKE, "human-reviewer",
            scope_fingerprint(spec), True,
        )

        script = textwrap.dedent(
            """
            import os
            import sys
            from orchestrator.approvals import SQLiteApprovalLedger
            from orchestrator.isolated_provider_adapter import IsolatedOpenRouterAdapter
            from orchestrator.provider_invocation_client import (
                ProviderInvocationProcessMetadata, ProviderInvocationRun,
            )
            from orchestrator.provider_invocation_envelope import ProviderInvocationResult
            from orchestrator.provider_invocation_journal import SQLiteProviderInvocationJournal
            from orchestrator.provider_usage import SQLiteProviderUsageLedger
            from orchestrator.providers import ProviderConfig, ProviderGateway
            from orchestrator.storage import SQLiteRunStore
            from orchestrator.task_queue import SQLiteTaskQueue
            import orchestrator.provider_dispatch_runner as dispatch_runner
            from orchestrator.worker import run_one_iteration

            def return_local_fixture(request, api_key, **kwargs):
                kwargs["on_started"]()
                result = ProviderInvocationResult(
                    task_id=request.task_id,
                    worker_id=request.worker_id,
                    lease_generation=request.lease_generation,
                    attempt_id=request.attempt_id,
                    phase=request.phase,
                    request_revision=request.request_revision,
                    execution_id=request.execution_id,
                    request_digest=request.request_digest,
                    outcome="success",
                    text="local fixture response",
                    input_tokens=3,
                    output_tokens=4,
                )
                return ProviderInvocationRun(
                    result=result,
                    process=ProviderInvocationProcessMetadata(
                        exit_code=0, output_bytes=128, timed_out=False,
                        output_limited=False, terminated=False,
                    ),
                )

            dispatch_runner.launch_provider_invocation = return_local_fixture

            original_finish = SQLiteProviderUsageLedger.finish_request
            def crash_after_response_receipt(self, attempt_id, event_type, **kwargs):
                result = original_finish(self, attempt_id, event_type, **kwargs)
                if event_type == "response_received":
                    os._exit(37)
                return result
            SQLiteProviderUsageLedger.finish_request = crash_after_response_receipt

            queue = SQLiteTaskQueue(sys.argv[1])
            store = SQLiteRunStore(sys.argv[1])
            approvals = SQLiteApprovalLedger(sys.argv[1])
            provider_ledger = SQLiteProviderUsageLedger(sys.argv[2])
            invocation_journal = SQLiteProviderInvocationJournal(sys.argv[3])
            adapter = IsolatedOpenRouterAdapter(
                "openai/gpt-oss-120b:free",
                invocation_journal,
                cwd=os.getcwd(),
            )
            gateway = ProviderGateway(
                ProviderConfig(
                    "openrouter", "openai/gpt-oss-120b:free",
                    free_tier_only=False,
                ),
                adapter,
                telemetry_ledger=provider_ledger,
            )
            run_one_iteration(
                "worker-isolated-response-crash", gateway, queue, store, approvals
            )
            os._exit(38)
            """
        )
        env = dict(__import__("os").environ)
        env["OPENROUTER_API_KEY"] = "test-only-not-a-real-credential"
        completed = subprocess.run(
            [sys.executable, "-c", script, self.db, self.provider_db, self.invocation_db],
            cwd=Path(__file__).resolve().parents[1],
            env=env,
            capture_output=True,
            text=True,
            timeout=20,
        )
        self.assertEqual(completed.returncode, 37, completed.stderr)

        recovery_ledger = SQLiteProviderUsageLedger(self.provider_db)
        invocation_journal = SQLiteProviderInvocationJournal(self.invocation_db)
        recovery_gateway = ProviderGateway(
            ProviderConfig("offline", "fixture", free_tier_only=False),
            NeverCalledGateway(),
            telemetry_ledger=recovery_ledger,
        )
        try:
            request_events = recovery_ledger.list_request_events(
                task_id=task_id, phase=run.workflow.phase.value
            )
            self.assertEqual(
                [event["event_type"] for event in request_events],
                ["started", "response_received"],
            )
            attempt_id = request_events[0]["attempt_id"]
            self.assertEqual(
                [event["event_type"] for event in invocation_journal.list_events(attempt_id)],
                ["dispatch_committed", "child_started", "response_received"],
            )

            result = run_one_iteration(
                "worker-after-isolated-response-crash",
                recovery_gateway,
                self.queue,
                self.store,
                self.approvals,
                now=datetime.now(timezone.utc) + timedelta(days=1),
            )
            self.assertEqual(result.outcome, "BLOCKED")
            self.assertEqual(result.reason_code, "ProviderReconciliationRequired")
            self.assertEqual(self.queue.get(task_id).status, QueueStatus.BLOCKED)
            self.assertEqual(
                [event["event_type"] for event in recovery_ledger.list_request_events(
                    task_id=task_id, phase=run.workflow.phase.value
                )],
                ["started", "response_received"],
            )
            self.assertEqual(
                [event["event_type"] for event in invocation_journal.list_events(attempt_id)],
                ["dispatch_committed", "child_started", "response_received"],
            )
            self.assertEqual(self.store.load(task_id).artifacts, ())
        finally:
            invocation_journal.close()
            recovery_ledger.close()


    def test_registered_worker_cleans_up_registration_when_heartbeat_start_fails(self):
        from unittest.mock import patch
        from orchestrator.worker import WorkerError, run_registered_worker_loop
        from orchestrator.worker_fleet import SQLiteWorkerFleet, WorkerFleetError

        fleet = SQLiteWorkerFleet(self.db, stale_after_seconds=15)

        class FailedHeartbeat:
            def __init__(self):
                self.stopped = False

            def start(self):
                raise WorkerFleetError("simulated heartbeat startup failure")

            def stop(self):
                self.stopped = True

        heartbeat = FailedHeartbeat()
        try:
            with patch(
                "orchestrator.worker_fleet._FleetHeartbeatThread",
                return_value=heartbeat,
            ):
                with self.assertRaises(WorkerError):
                    run_registered_worker_loop(
                        "worker-heartbeat-startup-failure",
                        None, self.queue, self.store, self.approvals, fleet,
                        max_iterations=1,
                    )

            self.assertTrue(heartbeat.stopped)
            workers = fleet.list_workers()
            self.assertEqual(len(workers), 1)
            self.assertEqual(workers[0].state, "stopped")
        finally:
            fleet.close()

    def test_registered_worker_stops_registration_when_os_rejects_heartbeat_thread_start(self):
        from unittest.mock import patch
        from orchestrator.worker import WorkerError, run_registered_worker_loop
        from orchestrator.worker_fleet import SQLiteWorkerFleet

        fleet = SQLiteWorkerFleet(self.db, stale_after_seconds=15)
        try:
            with patch(
                "threading.Thread.start",
                side_effect=RuntimeError("simulated thread resource exhaustion"),
            ):
                with self.assertRaises(WorkerError):
                    run_registered_worker_loop(
                        "worker-thread-start-rejected",
                        None, self.queue, self.store, self.approvals, fleet,
                        max_iterations=1,
                    )

            workers = fleet.list_workers()
            self.assertEqual(len(workers), 1)
            self.assertEqual(workers[0].state, "stopped")
        finally:
            fleet.close()

    def test_registered_worker_restart_after_isolated_response_crash_reclaims_presence_and_blocks_reissue(self):
        from datetime import datetime, timedelta, timezone
        from orchestrator.worker_fleet import SQLiteWorkerFleet
        from orchestrator.worker import run_one_iteration, run_registered_worker_loop

        task_id = "worker-fleet-isolated-response-crash"
        worker_id = "worker-fleet-restart"
        spec = TaskSpec(
            "Verify Worker Fleet restart, queue recovery, and both provider journals remain consistent after a crash.",
            "AI Developer",
            ("orchestrator/worker.py",),
        )
        run = create_run(spec, task_id)
        self.store.save(run)
        self.queue.enqueue(task_id, {
            "task": spec.task,
            "project": spec.project,
            "allowed_paths": list(spec.allowed_paths),
        })
        self.approvals.record_decision(
            task_id, ApprovalStage.INTAKE, "human-reviewer",
            scope_fingerprint(spec), True,
        )
        with SQLiteProviderUsageLedger(self.provider_db):
            pass

        script = textwrap.dedent(
            """
            import os
            import sys
            from orchestrator.approvals import SQLiteApprovalLedger
            from orchestrator.isolated_provider_adapter import IsolatedOpenRouterAdapter
            from orchestrator.provider_invocation_client import (
                ProviderInvocationProcessMetadata, ProviderInvocationRun,
            )
            from orchestrator.provider_invocation_envelope import ProviderInvocationResult
            from orchestrator.provider_invocation_journal import SQLiteProviderInvocationJournal
            from orchestrator.provider_usage import SQLiteProviderUsageLedger
            from orchestrator.providers import ProviderConfig, ProviderGateway
            from orchestrator.storage import SQLiteRunStore
            from orchestrator.task_queue import SQLiteTaskQueue
            from orchestrator.worker import run_registered_worker_loop
            from orchestrator.worker_fleet import SQLiteWorkerFleet
            import orchestrator.provider_dispatch_runner as dispatch_runner

            def return_local_fixture(request, api_key, **kwargs):
                kwargs["on_started"]()
                result = ProviderInvocationResult(
                    task_id=request.task_id,
                    worker_id=request.worker_id,
                    lease_generation=request.lease_generation,
                    attempt_id=request.attempt_id,
                    phase=request.phase,
                    request_revision=request.request_revision,
                    execution_id=request.execution_id,
                    request_digest=request.request_digest,
                    outcome="success",
                    text="local fixture response",
                    input_tokens=3,
                    output_tokens=4,
                )
                return ProviderInvocationRun(
                    result=result,
                    process=ProviderInvocationProcessMetadata(
                        exit_code=0, output_bytes=128, timed_out=False,
                        output_limited=False, terminated=False,
                    ),
                )

            dispatch_runner.launch_provider_invocation = return_local_fixture
            original_finish = SQLiteProviderUsageLedger.finish_request

            def crash_after_response_receipt(self, attempt_id, event_type, **kwargs):
                result = original_finish(self, attempt_id, event_type, **kwargs)
                if event_type == "response_received":
                    os._exit(37)
                return result

            SQLiteProviderUsageLedger.finish_request = crash_after_response_receipt
            queue = SQLiteTaskQueue(sys.argv[1])
            store = SQLiteRunStore(sys.argv[1])
            approvals = SQLiteApprovalLedger(sys.argv[1])
            provider_ledger = SQLiteProviderUsageLedger(sys.argv[2])
            invocation_journal = SQLiteProviderInvocationJournal(sys.argv[3])
            fleet = SQLiteWorkerFleet(sys.argv[1], stale_after_seconds=15)
            adapter = IsolatedOpenRouterAdapter(
                "openai/gpt-oss-120b:free", invocation_journal, cwd=os.getcwd()
            )
            gateway = ProviderGateway(
                ProviderConfig("openrouter", "openai/gpt-oss-120b:free", free_tier_only=False),
                adapter, telemetry_ledger=provider_ledger,
            )
            run_registered_worker_loop(
                sys.argv[4], gateway, queue, store, approvals, fleet,
                max_iterations=1, heartbeat_interval_seconds=1,
            )
            os._exit(38)
            """
        )
        env = dict(__import__("os").environ)
        env["OPENROUTER_API_KEY"] = "test-only-not-a-real-credential"
        completed = subprocess.run(
            [
                sys.executable, "-c", script, self.db, self.provider_db,
                self.invocation_db, worker_id,
            ],
            cwd=Path(__file__).resolve().parents[1],
            env=env,
            capture_output=True,
            text=True,
            timeout=20,
        )
        self.assertEqual(completed.returncode, 37, completed.stderr)

        fleet = SQLiteWorkerFleet(self.db, stale_after_seconds=15)
        recovery_ledger = SQLiteProviderUsageLedger(self.provider_db)
        invocation_journal = SQLiteProviderInvocationJournal(self.invocation_db)
        recovery_gateway = ProviderGateway(
            ProviderConfig("offline", "fixture", free_tier_only=False),
            NeverCalledGateway(),
            telemetry_ledger=recovery_ledger,
        )
        future = datetime.now(timezone.utc) + timedelta(days=1)
        try:
            self.assertEqual(
                fleet.mark_stale(now=future), 1,
                "crashed worker presence should become stale before restart",
            )
            request_events = recovery_ledger.list_request_events(
                task_id=task_id, phase=run.workflow.phase.value
            )
            self.assertEqual(
                [event["event_type"] for event in request_events],
                ["started", "response_received"],
            )
            attempt_id = request_events[0]["attempt_id"]
            self.assertEqual(
                [event["event_type"] for event in invocation_journal.list_events(attempt_id)],
                ["dispatch_committed", "child_started", "response_received"],
            )

            def restart_iteration(worker_id, gateway, queue, store, approvals, **kwargs):
                return run_one_iteration(
                    worker_id, gateway, queue, store, approvals, now=future, **kwargs
                )

            report = run_registered_worker_loop(
                worker_id, recovery_gateway, self.queue, self.store, self.approvals,
                fleet, max_iterations=1, heartbeat_interval_seconds=1,
                iteration_runner=restart_iteration,
            )
            self.assertEqual(report.blocked, 1)
            self.assertEqual(self.queue.get(task_id).status, QueueStatus.BLOCKED)
            presence = fleet.list_workers()[0]
            self.assertEqual(presence.generation, 2)
            self.assertEqual(presence.state, "stopped")
            self.assertEqual(
                [event["event_type"] for event in recovery_ledger.list_request_events(
                    task_id=task_id, phase=run.workflow.phase.value
                )],
                ["started", "response_received"],
            )
            self.assertEqual(
                [event["event_type"] for event in invocation_journal.list_events(attempt_id)],
                ["dispatch_committed", "child_started", "response_received"],
            )
            self.assertEqual(self.store.load(task_id).artifacts, ())
        finally:
            invocation_journal.close()
            recovery_ledger.close()
            fleet.close()


    def test_registered_worker_restart_after_child_start_before_journal_commit_blocks_reissue(self):
        from datetime import datetime, timedelta, timezone
        from orchestrator.worker import run_one_iteration, run_registered_worker_loop
        from orchestrator.worker_fleet import SQLiteWorkerFleet

        task_id = "worker-fleet-child-start-journal-gap"
        worker_id = "worker-fleet-child-start-journal-gap"
        spec = TaskSpec(
            "Verify recovery when a child starts but the durable child-start event is not committed.",
            "AI Developer",
            ("orchestrator/worker.py",),
        )
        run = create_run(spec, task_id)
        self.store.save(run)
        self.queue.enqueue(task_id, {
            "task": spec.task, "project": spec.project,
            "allowed_paths": list(spec.allowed_paths),
        })
        self.approvals.record_decision(
            task_id, ApprovalStage.INTAKE, "human-reviewer",
            scope_fingerprint(spec), True,
        )
        with SQLiteProviderUsageLedger(self.provider_db):
            pass

        script = textwrap.dedent(
            """
            import os
            import sys
            from orchestrator.approvals import SQLiteApprovalLedger
            from orchestrator.isolated_provider_adapter import IsolatedOpenRouterAdapter
            from orchestrator.provider_invocation_journal import SQLiteProviderInvocationJournal
            from orchestrator.provider_usage import SQLiteProviderUsageLedger
            from orchestrator.providers import ProviderConfig, ProviderGateway
            from orchestrator.storage import SQLiteRunStore
            from orchestrator.task_queue import SQLiteTaskQueue
            from orchestrator.worker import run_registered_worker_loop
            from orchestrator.worker_fleet import SQLiteWorkerFleet
            import orchestrator.provider_dispatch_runner as dispatch_runner

            original_record_event = SQLiteProviderInvocationJournal.record_event

            def crash_before_child_started_commit(self, attempt_id, event_type, **kwargs):
                if event_type == "child_started":
                    os._exit(34)
                return original_record_event(self, attempt_id, event_type, **kwargs)

            SQLiteProviderInvocationJournal.record_event = crash_before_child_started_commit

            def child_started_but_parent_lost(request, api_key, **kwargs):
                # The launcher has crossed its child-start boundary. The callback
                # simulates parent death before that fact reaches the durable journal.
                kwargs["on_started"]()
                os._exit(35)

            dispatch_runner.launch_provider_invocation = child_started_but_parent_lost
            queue = SQLiteTaskQueue(sys.argv[1])
            store = SQLiteRunStore(sys.argv[1])
            approvals = SQLiteApprovalLedger(sys.argv[1])
            provider_ledger = SQLiteProviderUsageLedger(sys.argv[2])
            invocation_journal = SQLiteProviderInvocationJournal(sys.argv[3])
            fleet = SQLiteWorkerFleet(sys.argv[1], stale_after_seconds=15)
            adapter = IsolatedOpenRouterAdapter(
                "openai/gpt-oss-120b:free", invocation_journal, cwd=os.getcwd()
            )
            gateway = ProviderGateway(
                ProviderConfig("openrouter", "openai/gpt-oss-120b:free", free_tier_only=False),
                adapter, telemetry_ledger=provider_ledger,
            )
            run_registered_worker_loop(
                sys.argv[4], gateway, queue, store, approvals, fleet,
                max_iterations=1, heartbeat_interval_seconds=1,
            )
            os._exit(36)
            """
        )
        env = dict(__import__("os").environ)
        env["OPENROUTER_API_KEY"] = "test-only-not-a-real-credential"
        completed = subprocess.run(
            [
                sys.executable, "-c", script, self.db, self.provider_db,
                self.invocation_db, worker_id,
            ],
            cwd=Path(__file__).resolve().parents[1],
            env=env,
            capture_output=True,
            text=True,
            timeout=20,
        )
        self.assertEqual(completed.returncode, 34, completed.stderr)

        fleet = SQLiteWorkerFleet(self.db, stale_after_seconds=15)
        recovery_ledger = SQLiteProviderUsageLedger(self.provider_db)
        invocation_journal = SQLiteProviderInvocationJournal(self.invocation_db)
        recovery_gateway = ProviderGateway(
            ProviderConfig("offline", "fixture", free_tier_only=False),
            NeverCalledGateway(), telemetry_ledger=recovery_ledger,
        )
        future = datetime.now(timezone.utc) + timedelta(days=1)
        try:
            self.assertEqual(fleet.mark_stale(now=future), 1)
            request_events = recovery_ledger.list_request_events(
                task_id=task_id, phase=run.workflow.phase.value
            )
            self.assertEqual([event["event_type"] for event in request_events], ["started"])
            attempt_id = request_events[0]["attempt_id"]
            self.assertEqual(
                [event["event_type"] for event in invocation_journal.list_events(attempt_id)],
                ["dispatch_committed"],
            )

            def restart_iteration(worker_id, gateway, queue, store, approvals, **kwargs):
                return run_one_iteration(
                    worker_id, gateway, queue, store, approvals, now=future, **kwargs
                )

            report = run_registered_worker_loop(
                worker_id, recovery_gateway, self.queue, self.store, self.approvals,
                fleet, max_iterations=1, heartbeat_interval_seconds=1,
                iteration_runner=restart_iteration,
            )
            self.assertEqual(report.blocked, 1)
            self.assertEqual(self.queue.get(task_id).status, QueueStatus.BLOCKED)
            self.assertEqual(fleet.list_workers()[0].generation, 2)
            self.assertEqual(
                [event["event_type"] for event in recovery_ledger.list_request_events(
                    task_id=task_id, phase=run.workflow.phase.value
                )],
                ["started"],
            )
            self.assertEqual(
                [event["event_type"] for event in invocation_journal.list_events(attempt_id)],
                ["dispatch_committed"],
            )
            self.assertEqual(self.store.load(task_id).artifacts, ())
        finally:
            invocation_journal.close()
            recovery_ledger.close()
            fleet.close()

    def test_registered_worker_restart_after_isolated_child_start_crash_blocks_reissue(self):
        from datetime import datetime, timedelta, timezone
        from orchestrator.worker import run_one_iteration, run_registered_worker_loop
        from orchestrator.worker_fleet import SQLiteWorkerFleet

        task_id = "worker-fleet-child-start-crash"
        worker_id = "worker-fleet-child-restart"
        spec = TaskSpec(
            "Verify registered Worker recovery after durable child-start but before provider handoff.",
            "AI Developer",
            ("orchestrator/worker.py",),
        )
        run = create_run(spec, task_id)
        self.store.save(run)
        self.queue.enqueue(task_id, {
            "task": spec.task, "project": spec.project,
            "allowed_paths": list(spec.allowed_paths),
        })
        self.approvals.record_decision(
            task_id, ApprovalStage.INTAKE, "human-reviewer",
            scope_fingerprint(spec), True,
        )
        with SQLiteProviderUsageLedger(self.provider_db):
            pass

        script = textwrap.dedent(
            """
            import os
            import sys
            from orchestrator.approvals import SQLiteApprovalLedger
            from orchestrator.isolated_provider_adapter import IsolatedOpenRouterAdapter
            from orchestrator.provider_invocation_journal import SQLiteProviderInvocationJournal
            from orchestrator.provider_usage import SQLiteProviderUsageLedger
            from orchestrator.providers import ProviderConfig, ProviderGateway
            from orchestrator.storage import SQLiteRunStore
            from orchestrator.task_queue import SQLiteTaskQueue
            from orchestrator.worker import run_registered_worker_loop
            from orchestrator.worker_fleet import SQLiteWorkerFleet
            import orchestrator.provider_dispatch_runner as dispatch_runner

            def crash_after_child_started(request, api_key, **kwargs):
                kwargs["on_started"]()
                os._exit(35)

            dispatch_runner.launch_provider_invocation = crash_after_child_started
            queue = SQLiteTaskQueue(sys.argv[1])
            store = SQLiteRunStore(sys.argv[1])
            approvals = SQLiteApprovalLedger(sys.argv[1])
            provider_ledger = SQLiteProviderUsageLedger(sys.argv[2])
            invocation_journal = SQLiteProviderInvocationJournal(sys.argv[3])
            fleet = SQLiteWorkerFleet(sys.argv[1], stale_after_seconds=15)
            adapter = IsolatedOpenRouterAdapter(
                "openai/gpt-oss-120b:free", invocation_journal, cwd=os.getcwd()
            )
            gateway = ProviderGateway(
                ProviderConfig("openrouter", "openai/gpt-oss-120b:free", free_tier_only=False),
                adapter, telemetry_ledger=provider_ledger,
            )
            run_registered_worker_loop(
                sys.argv[4], gateway, queue, store, approvals, fleet,
                max_iterations=1, heartbeat_interval_seconds=1,
            )
            os._exit(36)
            """
        )
        env = dict(__import__("os").environ)
        env["OPENROUTER_API_KEY"] = "test-only-not-a-real-credential"
        completed = subprocess.run(
            [
                sys.executable, "-c", script, self.db, self.provider_db,
                self.invocation_db, worker_id,
            ],
            cwd=Path(__file__).resolve().parents[1],
            env=env,
            capture_output=True,
            text=True,
            timeout=20,
        )
        self.assertEqual(completed.returncode, 35, completed.stderr)

        fleet = SQLiteWorkerFleet(self.db, stale_after_seconds=15)
        recovery_ledger = SQLiteProviderUsageLedger(self.provider_db)
        invocation_journal = SQLiteProviderInvocationJournal(self.invocation_db)
        recovery_gateway = ProviderGateway(
            ProviderConfig("offline", "fixture", free_tier_only=False),
            NeverCalledGateway(), telemetry_ledger=recovery_ledger,
        )
        future = datetime.now(timezone.utc) + timedelta(days=1)
        try:
            self.assertEqual(fleet.mark_stale(now=future), 1)
            request_events = recovery_ledger.list_request_events(
                task_id=task_id, phase=run.workflow.phase.value
            )
            self.assertEqual([event["event_type"] for event in request_events], ["started"])
            attempt_id = request_events[0]["attempt_id"]
            self.assertEqual(
                [event["event_type"] for event in invocation_journal.list_events(attempt_id)],
                ["dispatch_committed", "child_started"],
            )

            def restart_iteration(worker_id, gateway, queue, store, approvals, **kwargs):
                return run_one_iteration(
                    worker_id, gateway, queue, store, approvals, now=future, **kwargs
                )

            report = run_registered_worker_loop(
                worker_id, recovery_gateway, self.queue, self.store, self.approvals,
                fleet, max_iterations=1, heartbeat_interval_seconds=1,
                iteration_runner=restart_iteration,
            )
            self.assertEqual(report.blocked, 1)
            self.assertEqual(self.queue.get(task_id).status, QueueStatus.BLOCKED)
            presence = fleet.list_workers()[0]
            self.assertEqual(presence.generation, 2)
            self.assertEqual(presence.state, "stopped")
            self.assertEqual(
                [event["event_type"] for event in recovery_ledger.list_request_events(
                    task_id=task_id, phase=run.workflow.phase.value
                )],
                ["started"],
            )
            self.assertEqual(
                [event["event_type"] for event in invocation_journal.list_events(attempt_id)],
                ["dispatch_committed", "child_started"],
            )
            self.assertEqual(self.store.load(task_id).artifacts, ())
        finally:
            invocation_journal.close()
            recovery_ledger.close()
            fleet.close()
