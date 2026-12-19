import tempfile
import unittest
from pathlib import Path

from orchestrator.approvals import SQLiteApprovalLedger
from orchestrator.providers import ProviderGateway
from orchestrator.storage import SQLiteRunStore
from orchestrator.task_queue import QueueStatus, SQLiteTaskQueue
from orchestrator.worker import run_one_iteration


class NeverCalledGateway:
    def generate(self, request):
        raise AssertionError("Provider must not be called for a missing saved run.")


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
