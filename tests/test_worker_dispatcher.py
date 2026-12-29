import tempfile
import threading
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

    def test_dispatch_honors_graceful_stop_and_closes_runtime(self):
        report = run_worker_fleet_dispatch(
            ["worker-stop"], self.factory,
            max_iterations_per_worker=5, max_parallel_workers=1,
            heartbeat_interval_seconds=1, should_stop=lambda: True,
        )
        self.assertEqual(report.workers_succeeded, 1)
        self.assertEqual(report.iterations, 0)
        self.assertEqual(report.results[0].report.stop_reason, "stop_requested")
        self.assertTrue(all(closed for _, closed in self.created))
        fleet = SQLiteWorkerFleet(self.db, stale_after_seconds=30)
        try:
            presence = fleet.list_workers()
        finally:
            fleet.close()
        self.assertEqual(len(presence), 1)
        self.assertEqual(presence[0].state, "stopped")

    def test_parallel_workers_honor_graceful_stop_and_release_registrations(self):
        stop_barrier = threading.Barrier(2, timeout=10)

        def stop_together():
            stop_barrier.wait()
            return True

        report = run_worker_fleet_dispatch(
            ["worker-a", "worker-b"], self.factory,
            max_iterations_per_worker=3, max_parallel_workers=2,
            heartbeat_interval_seconds=1, should_stop=stop_together,
        )

        self.assertEqual(report.workers_requested, 2)
        self.assertEqual(report.workers_started, 2)
        self.assertEqual(report.workers_succeeded, 2)
        self.assertEqual(report.workers_failed, 0)
        self.assertEqual(report.iterations, 0)
        self.assertEqual(len(report.results), 2)
        self.assertTrue(all(
            result.report is not None
            and result.report.stop_reason == "stop_requested"
            and result.report.iterations == 0
            for result in report.results
        ))
        self.assertTrue(all(closed for _, closed in self.created))

        fleet = SQLiteWorkerFleet(self.db, stale_after_seconds=30)
        try:
            presence = sorted(fleet.list_workers(), key=lambda item: item.worker_id)
        finally:
            fleet.close()
        self.assertEqual([item.worker_id for item in presence], ["worker-a", "worker-b"])
        self.assertTrue(all(item.state == "stopped" for item in presence))

    def test_dispatch_rejects_non_callable_stop_signal(self):
        with self.assertRaises(DispatcherError):
            run_worker_fleet_dispatch(
                ["worker-stop-invalid"], self.factory,
                max_iterations_per_worker=1, max_parallel_workers=1,
                should_stop=True,
            )

    def test_runtime_close_failure_is_reported_without_masking_worker_report(self):
        def factory(worker_id):
            runtime = self.factory(worker_id)
            def close():
                runtime.close()
                raise RuntimeError("cleanup failed")
            return WorkerRuntime(
                runtime.gateway, runtime.queue, runtime.store, runtime.approvals,
                runtime.fleet, close,
            )

        report = run_worker_fleet_dispatch(
            ["worker-close-fails"], factory,
            max_iterations_per_worker=1, max_parallel_workers=1,
            heartbeat_interval_seconds=1, idle_sleep_seconds=0.01,
            max_idle_sleep_seconds=0.02,
        )
        result = report.results[0]
        self.assertIsNotNone(result.report)
        self.assertIsNone(result.error_code)
        self.assertEqual(result.cleanup_error_code, "RuntimeError")
        self.assertEqual(report.workers_succeeded, 0)
        self.assertEqual(report.workers_failed, 1)
        self.assertTrue(all(closed for _, closed in self.created))

    def test_runtime_cleanup_failure_is_reported_alongside_worker_failure(self):
        def factory(worker_id):
            runtime = self.factory(worker_id)
            def close():
                runtime.close()
                raise OSError("cleanup failed")
            return WorkerRuntime(
                runtime.gateway, runtime.queue, runtime.store, runtime.approvals,
                runtime.fleet, close,
            )

        def fail_stop_check():
            raise RuntimeError("worker failed")

        report = run_worker_fleet_dispatch(
            ["worker-and-cleanup-fail"], factory,
            max_iterations_per_worker=1, max_parallel_workers=1,
            heartbeat_interval_seconds=1, should_stop=fail_stop_check,
        )
        result = report.results[0]
        self.assertIsNone(result.report)
        self.assertEqual(result.error_code, "RuntimeError")
        self.assertEqual(result.cleanup_error_code, "OSError")
        self.assertEqual(report.workers_failed, 1)
        self.assertEqual(report.workers_succeeded, 0)


    def test_parallel_worker_failures_preserve_each_execution_and_cleanup_error(self):
        barrier = threading.Barrier(2, timeout=10)

        def factory(worker_id):
            runtime = self.factory(worker_id)

            def close():
                runtime.close()
                raise OSError("cleanup failed")

            return WorkerRuntime(
                runtime.gateway, runtime.queue, runtime.store, runtime.approvals,
                runtime.fleet, close,
            )

        def fail_together():
            barrier.wait()
            raise RuntimeError("worker failed")

        report = run_worker_fleet_dispatch(
            ["worker-a", "worker-b"], factory,
            max_iterations_per_worker=1, max_parallel_workers=2,
            heartbeat_interval_seconds=1, should_stop=fail_together,
        )

        self.assertEqual(report.workers_requested, 2)
        self.assertEqual(report.workers_started, 2)
        self.assertEqual(report.workers_succeeded, 0)
        self.assertEqual(report.workers_failed, 2)
        self.assertEqual(len(report.results), 2)
        for result in report.results:
            self.assertIsNone(result.report)
            self.assertEqual(result.error_code, "RuntimeError")
            self.assertEqual(result.cleanup_error_code, "OSError")
        self.assertEqual(
            sorted(worker_id for worker_id, _ in self.created),
            ["worker-a", "worker-b"],
        )
        self.assertTrue(all(closed for _, closed in self.created))

        fleet = SQLiteWorkerFleet(self.db, stale_after_seconds=30)
        try:
            presence = sorted(fleet.list_workers(), key=lambda item: item.worker_id)
        finally:
            fleet.close()
        self.assertEqual([item.worker_id for item in presence], ["worker-a", "worker-b"])
        self.assertTrue(all(item.state == "stopped" for item in presence))

        replacement_fleet = SQLiteWorkerFleet(self.db, stale_after_seconds=30)
        try:
            replacement = replacement_fleet.register(
                "worker-after-failures", max_active_workers=2,
            )
            replacement_fleet.stop(replacement)
        finally:
            replacement_fleet.close()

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
        self.assertEqual(report.workers_started, 1)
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

if __name__ == "__main__":
    unittest.main()
