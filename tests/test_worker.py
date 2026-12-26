import sqlite3
from dataclasses import replace
import tempfile
import unittest
from pathlib import Path

from orchestrator.approvals import ApprovalStage, SQLiteApprovalLedger, scope_fingerprint
from orchestrator.dispatcher import create_run, record_role_outputs
from orchestrator.agents import Phase, Role
from orchestrator.providers import ProviderConfig, ProviderFailure, ProviderGateway
from orchestrator.task_contract import TaskSpec
from orchestrator.storage import SQLiteRunStore
from orchestrator.task_queue import QueueStatus, SQLiteTaskQueue
from orchestrator.provider_usage import SQLiteProviderUsageLedger
from orchestrator.quota_ledger import DailyUsageLedger
from orchestrator.worker import run_one_iteration


class NeverCalledGateway:
    provider_id = "offline"
    model_id = "fixture"

    def generate(self, request):
        raise AssertionError("Provider must not be called for a missing saved run.")


class RateLimitedAdapter:
    provider_id = "offline"
    model_id = "fixture"

    def __init__(self, failure):
        self.failure = failure

    def generate(self, request):
        raise self.failure

    def generate_with_context(self, request, execution):
        execution.raise_if_cancelled()
        return self.generate(request)


class WorkerIterationTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.db = str(Path(self.temp.name) / "worker.sqlite3")
        self.queue = SQLiteTaskQueue(self.db)
        self.store = SQLiteRunStore(self.db)
        self.approvals = SQLiteApprovalLedger(self.db)
        self.quota = DailyUsageLedger(self.db)
        self.provider_usage = SQLiteProviderUsageLedger(self.db)

    def tearDown(self):
        self.approvals.close()
        self.quota.close()
        self.provider_usage.close()
        self.store.close()
        self.queue.close()
        self.temp.cleanup()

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
            RateLimitedAdapter(failure), usage_ledger=self.quota,
            telemetry_ledger=self.provider_usage,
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
            RateLimitedAdapter(failure), usage_ledger=self.quota,
            telemetry_ledger=ledger,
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
            RateLimitedAdapter(failure), usage_ledger=self.quota,
            telemetry_ledger=self.provider_usage,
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

        task_id = "worker-recovery-inspection-failure"
        spec = TaskSpec("Fail closed when recovery inspection changes.", "AI Developer", ("orchestrator/worker.py",))
        run = create_run(spec, task_id)
        self.store.save(run)
        self.queue.enqueue(task_id, {
            "task": spec.task, "project": spec.project,
            "allowed_paths": list(spec.allowed_paths),
        })
        safe_snapshot = {
            "ok": True,
            "items": [{
                "task_id": task_id,
                "provider_safety": "no_prior_provider_request",
            }],
        }
        with patch(
            "orchestrator.worker._provider_recovery_report",
            side_effect=[safe_snapshot, WorkerError("recovery snapshot unavailable")],
        ):
            result = run_one_iteration(
                "worker-recovery-inspection-failure",
                NeverCalledGateway(), self.queue, self.store, self.approvals,
            )

        self.assertEqual(result.outcome, "BLOCKED")
        self.assertEqual(result.reason_code, "RecoveryInspectionFailure")
        queued = self.queue.get(task_id)
        self.assertEqual(queued.status, QueueStatus.BLOCKED)
        self.assertIsNone(queued.worker_id)
        self.assertIsNone(queued.lease_until)
        self.assertEqual(self.queue.events_for(task_id)[-1].event_type, "blocked")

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

    def test_worker_rejects_partial_saved_role_before_claim_or_provider_call(self):
        from orchestrator.worker import WorkerError
        task_id = 'worker-incomplete-history'
        spec = TaskSpec('Resume only complete role output sets', 'AI Developer', ('orchestrator/worker.py',))
        run = create_run(spec, task_id)
        run = record_role_outputs(run, Role.COORDINATOR, {
            'task_record': 'Task accepted',
            'status_report': 'Ready for planning',
        })
        self.store.save(run)
        self.queue.enqueue(task_id, {
            'task': spec.task, 'project': spec.project,
            'allowed_paths': list(spec.allowed_paths),
        })
        with sqlite3.connect(self.db) as connection:
            connection.execute('DROP TRIGGER artifacts_no_delete')
            connection.execute(
                'DELETE FROM artifacts WHERE artifact_id=?',
                (f'{task_id}:{Role.COORDINATOR.value}:status_report',),
            )

        class CountingAdapter:
            provider_id = 'offline'
            model_id = 'fixture'

            def __init__(self):
                self.calls = 0

            def generate(self, request):
                self.calls += 1
                raise AssertionError('Provider must not be called for incomplete saved history.')

        adapter = CountingAdapter()
        gateway = ProviderGateway(
            ProviderConfig('offline', 'fixture', free_tier_only=False),
            adapter, usage_ledger=self.quota, telemetry_ledger=self.provider_usage,
        )
        with self.assertRaises(WorkerError):
            run_one_iteration(
                'worker-incomplete-history', gateway, self.queue, self.store, self.approvals,
            )
        self.assertEqual(adapter.calls, 0)
        self.assertEqual(self.queue.get(task_id).status, QueueStatus.PENDING)

    def test_worker_rejects_missing_handoff_journal_when_artifacts_exist(self):
        from orchestrator.worker import WorkerError
        spec = TaskSpec("Existing artifact task", "AI Developer", ("src/a.py",))
        run = create_run(spec, "legacy-artifact-task")
        run = record_role_outputs(run, Role.COORDINATOR, {
            "task_record": "Captured task scope",
            "status_report": "Existing saved coordinator result",
        })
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


    def test_registered_worker_loop_rejects_non_boolean_cancellation_signal(self):
        from orchestrator.worker import WorkerError, run_registered_worker_loop
        from orchestrator.worker_fleet import SQLiteWorkerFleet

        fleet = SQLiteWorkerFleet(self.db, stale_after_seconds=30)
        try:
            with self.assertRaisesRegex(WorkerError, "boolean"):
                run_registered_worker_loop(
                    "worker-invalid-stop", NeverCalledGateway(),
                    self.queue, self.store, self.approvals, fleet,
                    max_iterations=1, heartbeat_interval_seconds=1,
                    should_stop=lambda: "false",
                    iteration_runner=lambda *args, **kwargs: self.fail(
                        "invalid cancellation must stop before claiming work"
                    ),
                )
        finally:
            fleet.close()

    def test_registered_worker_loop_rejects_non_callable_cancellation_before_registration(self):
        from orchestrator.worker import WorkerError, run_registered_worker_loop
        from orchestrator.worker_fleet import SQLiteWorkerFleet

        fleet = SQLiteWorkerFleet(self.db, stale_after_seconds=30)
        try:
            with self.assertRaisesRegex(WorkerError, "callable"):
                run_registered_worker_loop(
                    "worker-invalid-callback", NeverCalledGateway(),
                    self.queue, self.store, self.approvals, fleet,
                    max_iterations=1, should_stop=True,
                )
            row = fleet._connection.execute(
                "SELECT state FROM worker_presence WHERE worker_id=?",
                ("worker-invalid-callback",),
            ).fetchone()
            self.assertIsNone(row)
        finally:
            fleet.close()

    def test_lease_loss_aborts_worker_invocation_without_claiming_another_task(self):
        from orchestrator.controller import LeaseLostError
        from orchestrator.worker import run_worker_loop

        calls = []
        def lost_lease_iteration(*args, **kwargs):
            calls.append("iteration")
            raise LeaseLostError("queue claim was lost")

        with self.assertRaisesRegex(LeaseLostError, "claim was lost"):
            run_worker_loop(
                "worker-lost-lease", NeverCalledGateway(),
                self.queue, self.store, self.approvals,
                max_iterations=5,
                iteration_runner=lost_lease_iteration,
                sleeper=lambda _: self.fail("worker must not continue polling"),
            )
        self.assertEqual(calls, ["iteration"])

    def test_worker_loop_rejects_non_boolean_cancellation_signal_before_claiming(self):
        from orchestrator.worker import WorkerError, run_worker_loop

        with self.assertRaisesRegex(WorkerError, "boolean"):
            run_worker_loop(
                "worker-invalid-stop", NeverCalledGateway(),
                self.queue, self.store, self.approvals,
                max_iterations=1, should_stop=lambda: "false",
                iteration_runner=lambda *args, **kwargs: self.fail(
                    "invalid cancellation must stop before claiming work"
                ),
            )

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
