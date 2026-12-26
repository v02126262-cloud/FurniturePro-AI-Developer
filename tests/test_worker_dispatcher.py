import tempfile
import unittest
from pathlib import Path

from orchestrator.approvals import SQLiteApprovalLedger
from orchestrator.storage import SQLiteRunStore
from orchestrator.task_queue import SQLiteTaskQueue
from orchestrator.worker import WorkerIteration
from orchestrator.worker_dispatcher import (
    DispatcherError, WorkerRuntime, run_worker_fleet_dispatch,
)
from orchestrator.worker_fleet import SQLiteWorkerFleet


class NeverCalledGateway:
    def generate(self, request):
        raise AssertionError("Idle workers must not call providers.")


class WorkerDispatcherTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.db = str(Path(self.temp.name) / "dispatcher.sqlite3")
        self.created = []

    def tearDown(self):
        self.temp.cleanup()

    def factory(self, worker_id):
        queue = SQLiteTaskQueue(self.db)
        store = SQLiteRunStore(self.db)
        approvals = SQLiteApprovalLedger(self.db)
        fleet = SQLiteWorkerFleet(self.db, stale_after_seconds=30)
        closed = []
        self.created.append((worker_id, closed))
        def close():
            fleet.close()
            approvals.close()
            store.close()
            queue.close()
            closed.append(True)
        return WorkerRuntime(
            NeverCalledGateway(), queue, store, approvals, fleet, close
        )

    def test_dispatch_runs_bounded_workers_and_closes_each_runtime(self):
        report = run_worker_fleet_dispatch(
            ["worker-a", "worker-b"], self.factory,
            max_iterations_per_worker=2, max_parallel_workers=2,
            heartbeat_interval_seconds=1, idle_sleep_seconds=0.01,
            max_idle_sleep_seconds=0.02,
        )
        self.assertEqual(report.workers_requested, 2)
        self.assertEqual(report.workers_started, 2)
        self.assertEqual(report.workers_failed, 0)
        self.assertEqual(report.iterations, 4)
        self.assertEqual(report.idle, 4)
        self.assertEqual(report.retry_scheduled, 0)
        self.assertEqual(sorted(x[0] for x in self.created), ["worker-a", "worker-b"])
        self.assertTrue(all(closed for _, closed in self.created))

    def test_runtime_failure_isolated_to_one_worker(self):
        def factory(worker_id):
            if worker_id == "worker-b":
                raise RuntimeError("private details must not be reported")
            return self.factory(worker_id)
        report = run_worker_fleet_dispatch(
            ["worker-a", "worker-b"], factory,
            max_iterations_per_worker=1, max_parallel_workers=2,
            heartbeat_interval_seconds=1, idle_sleep_seconds=0.01,
            max_idle_sleep_seconds=0.02,
        )
        self.assertEqual(report.workers_succeeded, 1)
        self.assertEqual(report.workers_failed, 1)
        self.assertEqual(report.results[1].error_code, "RuntimeError")

    def test_duplicate_worker_ids_are_rejected(self):
        with self.assertRaises(DispatcherError):
            run_worker_fleet_dispatch(
                ["same", "same"], self.factory,
                max_iterations_per_worker=1, max_parallel_workers=1,
            )

    def test_parallelism_above_worker_count_is_rejected(self):
        with self.assertRaises(DispatcherError):
            run_worker_fleet_dispatch(
                ["one"], self.factory,
                max_iterations_per_worker=1, max_parallel_workers=2,
            )


    def test_profiles_are_validated_before_workers_start(self):
        from orchestrator.worker_capabilities import WorkerCapabilityProfile
        with self.assertRaises(DispatcherError):
            run_worker_fleet_dispatch(
                ["worker-a"], self.factory,
                max_iterations_per_worker=1, max_parallel_workers=1,
                worker_profiles={"worker-a": WorkerCapabilityProfile("other", frozenset())},
            )


    def test_cooperative_cancellation_stops_workers_before_claiming(self):
        report = run_worker_fleet_dispatch(
            ["worker-a", "worker-b"], self.factory,
            max_iterations_per_worker=5, max_parallel_workers=2,
            heartbeat_interval_seconds=1, idle_sleep_seconds=0.01,
            max_idle_sleep_seconds=0.02,
            should_stop=lambda: True,
        )
        self.assertEqual(report.workers_requested, 2)
        self.assertEqual(report.workers_succeeded, 2)
        self.assertEqual(report.workers_failed, 0)
        self.assertEqual(report.iterations, 0)
        self.assertTrue(all(closed for _, closed in self.created))

    def test_non_boolean_cancellation_signal_fails_closed(self):
        report = run_worker_fleet_dispatch(
            ["worker-a"], self.factory,
            max_iterations_per_worker=1, max_parallel_workers=1,
            heartbeat_interval_seconds=1, idle_sleep_seconds=0.01,
            max_idle_sleep_seconds=0.02,
            should_stop=lambda: "yes",
        )
        self.assertEqual(report.workers_succeeded, 0)
        self.assertEqual(report.workers_failed, 1)
        self.assertEqual(report.results[0].error_code, "DispatcherError")
        self.assertTrue(all(closed for _, closed in self.created))

    def test_non_callable_cancellation_signal_is_rejected_before_start(self):
        with self.assertRaises(DispatcherError):
            run_worker_fleet_dispatch(
                ["worker-a"], self.factory,
                max_iterations_per_worker=1, max_parallel_workers=1,
                should_stop=True,
            )
        self.assertEqual(self.created, [])


    def test_runtime_close_failure_is_reported_not_silently_swallowed(self):
        def factory(worker_id):
            runtime = self.factory(worker_id)
            def close_then_fail():
                runtime.close()
                raise RuntimeError("cleanup failed")
            return WorkerRuntime(
                runtime.gateway, runtime.queue, runtime.store,
                runtime.approvals, runtime.fleet, close_then_fail,
            )
        report = run_worker_fleet_dispatch(
            ["worker-a"], factory,
            max_iterations_per_worker=1, max_parallel_workers=1,
            heartbeat_interval_seconds=1, idle_sleep_seconds=0.01,
            max_idle_sleep_seconds=0.02,
        )
        self.assertEqual(report.workers_started, 1)
        self.assertEqual(report.workers_succeeded, 0)
        self.assertEqual(report.workers_failed, 1)
        self.assertIsNotNone(report.results[0].report)
        self.assertIsNone(report.results[0].error_code)
        self.assertEqual(report.results[0].cleanup_error_code, "RuntimeError")
        self.assertTrue(all(closed for _, closed in self.created))

if __name__ == "__main__":
    unittest.main()
