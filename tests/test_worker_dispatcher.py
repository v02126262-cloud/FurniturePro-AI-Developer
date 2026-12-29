import multiprocessing
import tempfile
import threading
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

from orchestrator.approvals import SQLiteApprovalLedger
from orchestrator.storage import SQLiteRunStore
from orchestrator.task_queue import LeaseClaim, QueueError, SQLiteTaskQueue
from orchestrator.worker import WorkerIteration
from orchestrator.worker_dispatcher import (
    DispatcherError, WorkerRuntime, run_worker_fleet_dispatch,
)
from orchestrator.worker_fleet import SQLiteWorkerFleet


class NeverCalledGateway:
    def generate(self, request):
        raise AssertionError("Idle workers must not call providers.")


def _crash_dispatcher_after_claim(db_path, marker_path):
    """Run the real dispatcher, claim one task, then die without cleanup."""
    import os
    import orchestrator.worker_dispatcher as dispatcher
    from orchestrator.approvals import SQLiteApprovalLedger
    from orchestrator.storage import SQLiteRunStore
    from orchestrator.task_queue import SQLiteTaskQueue
    from orchestrator.worker import run_registered_worker_loop
    from orchestrator.worker_dispatcher import WorkerRuntime
    from orchestrator.worker_fleet import SQLiteWorkerFleet

    def runtime_factory(worker_id):
        queue = SQLiteTaskQueue(db_path)
        store = SQLiteRunStore(db_path)
        approvals = SQLiteApprovalLedger(db_path)
        fleet = SQLiteWorkerFleet(db_path, stale_after_seconds=30)

        def close():
            fleet.close()
            approvals.close()
            store.close()
            queue.close()

        return WorkerRuntime(
            NeverCalledGateway(), queue, store, approvals, fleet, close
        )

    def crash_iteration(worker_id, gateway, queue, store, approvals, **kwargs):
        claim = queue.claim_next_fenced(
            worker_id,
            lease_seconds=60,
            worker_registration=kwargs["worker_registration"],
            worker_stale_after_seconds=kwargs["worker_stale_after_seconds"],
        )
        if claim is None:
            os._exit(25)
        stamp = datetime.now(timezone.utc).isoformat()
        with open(marker_path, "w", encoding="ascii") as marker:
            marker.write(
                f"{claim.task_id} {claim.worker_id} {claim.lease_generation} "
                f"{claim.lease_until} {stamp}"
            )
            marker.flush()
            os.fsync(marker.fileno())
        os._exit(26)

    def crash_registered_loop(*args, **kwargs):
        kwargs["iteration_runner"] = crash_iteration
        return run_registered_worker_loop(*args, **kwargs)

    dispatcher.run_registered_worker_loop = crash_registered_loop
    dispatcher.run_worker_fleet_dispatch(
        ["worker-dispatcher-crash"], runtime_factory,
        max_iterations_per_worker=1,
        max_parallel_workers=1,
        heartbeat_interval_seconds=1,
    )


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

    def test_dispatcher_process_crash_restarts_with_durable_queue_and_fenced_reclaim(self):
        queue = SQLiteTaskQueue(self.db)
        task_data = {
            "task": "Implement a bounded feature",
            "project": "AI Developer",
            "allowed_paths": ["orchestrator/feature.py", "tests/test_feature.py"],
        }
        queue.enqueue("dispatcher-crash-task", task_data)
        queue.close()

        marker = str(Path(self.temp.name) / "dispatcher-crash.txt")
        context = multiprocessing.get_context("spawn")
        process = context.Process(
            target=_crash_dispatcher_after_claim,
            args=(self.db, marker),
        )
        process.start()
        process.join(timeout=20)
        self.assertFalse(process.is_alive(), "crashed dispatcher subprocess did not exit")
        self.assertEqual(process.exitcode, 26)

        with open(marker, encoding="ascii") as source:
            task_id, worker_id, generation_text, lease_until, crashed_at_text = source.read().split()
        crashed_at = datetime.fromisoformat(crashed_at_text)
        old_claim = LeaseClaim(task_id, worker_id, int(generation_text), lease_until)
        self.assertEqual((task_id, worker_id, old_claim.lease_generation),
                         ("dispatcher-crash-task", "worker-dispatcher-crash", 1))

        fleet = SQLiteWorkerFleet(self.db, stale_after_seconds=30)
        queue = SQLiteTaskQueue(self.db)
        try:
            # Advance the durable clocks deterministically rather than sleeping.
            replacement = fleet.register(
                worker_id, now=crashed_at + timedelta(seconds=31),
            )
            # Worker presence expires first (30s), but the original task lease
            # remains live for 60s. A replacement registration alone cannot reclaim it.
            early_claim = queue.claim_next_fenced(
                worker_id, lease_seconds=30,
                now=crashed_at + timedelta(seconds=31),
                worker_registration=replacement,
                worker_stale_after_seconds=30,
            )
            self.assertIsNone(early_claim)
            self.assertEqual(queue.get(task_id).lease_generation, 1)
            self.assertEqual(queue.get(task_id).attempts, 1)

            # Keep the replacement process registration live while the separate
            # task-lease clock reaches its expiry.
            fleet.heartbeat(replacement, now=crashed_at + timedelta(seconds=60))
            reclaimed = queue.claim_next_fenced(
                worker_id, lease_seconds=30,
                now=crashed_at + timedelta(seconds=61),
                worker_registration=replacement,
                worker_stale_after_seconds=30,
            )
            self.assertIsNotNone(reclaimed)
            self.assertEqual(reclaimed.task_id, task_id)
            self.assertEqual(reclaimed.lease_generation, 2)
            self.assertEqual(queue.get(task_id).attempts, 2)
            with self.assertRaises(QueueError):
                queue.finish_claim(old_claim, now=crashed_at + timedelta(seconds=62))
            self.assertEqual(
                [event.event_type for event in queue.events_for(task_id)],
                ["enqueued", "claimed", "reclaimed"],
            )
            fleet.stop(replacement, now=crashed_at + timedelta(seconds=62))
        finally:
            queue.close()
            fleet.close()

        # The real dispatcher can now restart under the same ID. The reclaimed
        # lease is still live, so it must not execute the task a second time.
        report = run_worker_fleet_dispatch(
            [worker_id], self.factory,
            max_iterations_per_worker=1, max_parallel_workers=1,
            heartbeat_interval_seconds=1,
            idle_sleep_seconds=0.01, max_idle_sleep_seconds=0.02,
        )
        self.assertEqual(report.workers_started, 1)
        self.assertEqual(report.workers_succeeded, 1)
        self.assertEqual(report.workers_failed, 0)
        self.assertEqual(report.iterations, 1)
        self.assertEqual(report.idle, 1)
        self.assertTrue(all(closed for _, closed in self.created))
        with SQLiteTaskQueue(self.db) as reopened:
            self.assertEqual(reopened.get(task_id).lease_generation, 2)
            self.assertEqual(reopened.get(task_id).attempts, 2)
            self.assertEqual(
                [event.event_type for event in reopened.events_for(task_id)],
                ["enqueued", "claimed", "reclaimed"],
            )
        reopened_fleet = SQLiteWorkerFleet(self.db, stale_after_seconds=30)
        try:
            presence = reopened_fleet.list_workers()
        finally:
            reopened_fleet.close()
        self.assertEqual(len(presence), 1)
        self.assertEqual(presence[0].generation, 3)
        self.assertEqual(presence[0].state, "stopped")


if __name__ == "__main__":
    unittest.main()
