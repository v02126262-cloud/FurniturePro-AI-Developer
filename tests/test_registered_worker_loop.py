import tempfile
import unittest
from pathlib import Path

from orchestrator.approvals import SQLiteApprovalLedger
from orchestrator.storage import SQLiteRunStore
from orchestrator.task_queue import SQLiteTaskQueue
from orchestrator.worker import WorkerError, WorkerIteration, run_registered_worker_loop
from orchestrator.worker_fleet import SQLiteWorkerFleet


class NeverCalledGateway:
    def generate(self, request):
        raise AssertionError("Provider must not be called in idle-loop tests.")


class RegisteredWorkerLoopTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.db = str(Path(self.temp.name) / "registered-worker.sqlite3")
        self.queue = SQLiteTaskQueue(self.db)
        self.store = SQLiteRunStore(self.db)
        self.approvals = SQLiteApprovalLedger(self.db)
        self.fleet = SQLiteWorkerFleet(self.db, stale_after_seconds=30)

    def tearDown(self):
        self.fleet.close()
        self.approvals.close()
        self.store.close()
        self.queue.close()
        self.temp.cleanup()

    @staticmethod
    def idle_runner(worker_id, gateway, queue, store, approvals, **kwargs):
        return WorkerIteration(None, worker_id, "IDLE")

    def test_registered_worker_loop_records_stopped_presence(self):
        report = run_registered_worker_loop(
            "worker-loop", NeverCalledGateway(), self.queue, self.store,
            self.approvals, self.fleet, max_iterations=1,
            heartbeat_interval_seconds=1, sleeper=lambda _: None,
            iteration_runner=self.idle_runner,
        )
        self.assertEqual(report.iterations, 1)
        self.assertEqual(self.fleet.list_workers()[0].state, "stopped")

    def test_registered_loop_respects_global_capacity(self):
        self.fleet.register("other-worker")
        with self.assertRaises(WorkerError):
            run_registered_worker_loop(
                "worker-limited", NeverCalledGateway(), self.queue,
                self.store, self.approvals, self.fleet, max_iterations=1,
                max_active_workers=1,
            )



    def test_registered_loop_requires_shared_fleet_and_queue_database(self):
        other_db = str(Path(self.temp.name) / "separate-fleet.sqlite3")
        other_fleet = SQLiteWorkerFleet(other_db, stale_after_seconds=30)
        try:
            with self.assertRaisesRegex(WorkerError, "must share one SQLite database"):
                run_registered_worker_loop(
                    "worker-separate-db", NeverCalledGateway(), self.queue,
                    self.store, self.approvals, other_fleet, max_iterations=1,
                )
            self.assertEqual(other_fleet.list_workers(), ())
        finally:
            other_fleet.close()

    def test_registered_loop_rejects_non_durable_sqlite_paths_before_registration(self):
        for database_path in (":memory:", ""):
            with self.subTest(database_path=database_path):
                queue = SQLiteTaskQueue(database_path)
                store = SQLiteRunStore(database_path)
                approvals = SQLiteApprovalLedger(database_path)
                fleet = SQLiteWorkerFleet(database_path, stale_after_seconds=30)
                try:
                    with self.assertRaisesRegex(WorkerError, "durable file-backed SQLite database"):
                        run_registered_worker_loop(
                            "worker-nondurable-db", NeverCalledGateway(),
                            queue, store, approvals, fleet, max_iterations=1,
                        )
                    self.assertEqual(fleet.list_workers(), ())
                finally:
                    fleet.close()
                    approvals.close()
                    store.close()
                    queue.close()

    def test_registered_loop_rejects_separate_run_store_before_registration(self):
        other_db = str(Path(self.temp.name) / "separate-store.sqlite3")
        other_store = SQLiteRunStore(other_db)
        try:
            with self.assertRaisesRegex(WorkerError, "run store"):
                run_registered_worker_loop(
                    "worker-separate-store", NeverCalledGateway(), self.queue,
                    other_store, self.approvals, self.fleet, max_iterations=1,
                )
            self.assertEqual(self.fleet.list_workers(), ())
        finally:
            other_store.close()

    def test_registered_loop_rejects_separate_approval_ledger_before_registration(self):
        other_db = str(Path(self.temp.name) / "separate-approvals.sqlite3")
        other_approvals = SQLiteApprovalLedger(other_db)
        try:
            with self.assertRaisesRegex(WorkerError, "approval ledger"):
                run_registered_worker_loop(
                    "worker-separate-approvals", NeverCalledGateway(), self.queue,
                    self.store, other_approvals, self.fleet, max_iterations=1,
                )
            self.assertEqual(self.fleet.list_workers(), ())
        finally:
            other_approvals.close()

    def test_registered_loop_passes_generation_guard_into_active_iteration(self):
        from orchestrator.worker import run_one_iteration
        observed = []

        self.queue.enqueue("generation-guard-task", {
            "task": "Do not claim after process registration is superseded.",
            "project": "AI Developer",
            "allowed_paths": ["orchestrator/worker.py"],
        })

        def stale_runner(worker_id, gateway, queue, store, approvals, **kwargs):
            guard = kwargs.get("worker_presence_guard")
            self.assertTrue(callable(guard))
            with self.fleet._connection:
                self.fleet._connection.execute(
                    "UPDATE worker_presence SET last_seen_at=? WHERE worker_id=?",
                    ("2000-01-01T00:00:00+00:00", worker_id),
                )
            replacement = self.fleet.register(worker_id)
            observed.append(replacement.generation)
            # Simulate takeover in the narrow interval after the last in-process
            # presence check but before the queue claim transaction begins.
            kwargs["worker_presence_guard"] = lambda: None
            with self.assertRaises(WorkerError):
                run_one_iteration(
                    worker_id, gateway, queue, store, approvals, **kwargs
                )
            self.assertEqual(queue.get("generation-guard-task").status.value, "pending")
            self.fleet.stop(replacement)
            raise WorkerError("stale worker fenced")

        with self.assertRaisesRegex(WorkerError, "stale worker fenced"):
            run_registered_worker_loop(
                "worker-generation-guard", NeverCalledGateway(),
                self.queue, self.store, self.approvals, self.fleet,
                max_iterations=1, heartbeat_interval_seconds=1,
                sleeper=lambda _: None, iteration_runner=stale_runner,
            )

        self.assertEqual(observed, [2])
        self.assertEqual(
            self.queue.get("generation-guard-task").status.value,
            "pending",
        )
        presence = self.fleet.list_workers()
        self.assertEqual(len(presence), 1)
        self.assertEqual(presence[0].generation, 2)
        self.assertEqual(presence[0].state, "stopped")

    def test_registered_loop_rejects_duplicate_live_worker_id(self):
        self.fleet.register("worker-duplicate")
        with self.assertRaises(WorkerError):
            run_registered_worker_loop(
                "worker-duplicate", NeverCalledGateway(), self.queue,
                self.store, self.approvals, self.fleet, max_iterations=1,
            )


if __name__ == "__main__":
    unittest.main()
