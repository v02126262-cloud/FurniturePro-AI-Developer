import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

from orchestrator.worker_fleet import (
    SQLiteWorkerFleet, WorkerFleetError,
)


class WorkerFleetTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.db = str(Path(self.temp.name) / "fleet.sqlite3")
        self.fleet = SQLiteWorkerFleet(self.db, stale_after_seconds=30)
        self.now = datetime(2026, 12, 19, 12, 0, tzinfo=timezone.utc)

    def tearDown(self):
        self.fleet.close()
        self.temp.cleanup()

    def test_register_heartbeat_and_stop(self):
        registration = self.fleet.register("worker-a", now=self.now)
        presence = self.fleet.heartbeat(
            registration, now=self.now + timedelta(seconds=10)
        )
        self.assertEqual(presence.state, "active")
        self.fleet.stop(registration, now=self.now + timedelta(seconds=11))
        self.assertEqual(self.fleet.list_workers(
            now=self.now + timedelta(seconds=12)
        )[0].state, "stopped")

    def test_fresh_duplicate_registration_is_rejected(self):
        self.fleet.register("worker-a", now=self.now)
        with self.assertRaises(WorkerFleetError):
            self.fleet.register("worker-a", now=self.now + timedelta(seconds=5))

    def test_stale_worker_can_be_replaced_and_old_generation_is_fenced(self):
        old = self.fleet.register("worker-a", now=self.now)
        new = self.fleet.register("worker-a", now=self.now + timedelta(seconds=31))
        self.assertEqual(new.generation, old.generation + 1)
        with self.assertRaises(WorkerFleetError):
            self.fleet.heartbeat(old, now=self.now + timedelta(seconds=32))
        self.assertEqual(self.fleet.heartbeat(
            new, now=self.now + timedelta(seconds=32)
        ).generation, new.generation)

    def test_stale_detection_does_not_need_to_mutate_registry(self):
        registration = self.fleet.register("worker-a", now=self.now)
        listed = self.fleet.list_workers(now=self.now + timedelta(seconds=31))
        self.assertEqual(listed[0].state, "stale")
        self.assertEqual(self.fleet.mark_stale(
            now=self.now + timedelta(seconds=31)
        ), 1)
        with self.assertRaises(WorkerFleetError):
            self.fleet.heartbeat(registration, now=self.now + timedelta(seconds=32))

    def test_each_registry_instance_uses_its_own_connection(self):
        second = SQLiteWorkerFleet(self.db, stale_after_seconds=30)
        try:
            registration = self.fleet.register("worker-a", now=self.now)
            self.assertEqual(second.list_workers(now=self.now)[0].worker_id, "worker-a")
            second.heartbeat(registration, now=self.now + timedelta(seconds=1))
        finally:
            second.close()


if __name__ == "__main__":
    unittest.main()


    def test_registered_worker_loop_records_stopped_presence(self):
        from orchestrator.worker import run_registered_worker_loop
        from orchestrator.worker import WorkerIteration

        def idle_runner(worker_id, gateway, queue, store, approvals, **kwargs):
            return WorkerIteration(None, worker_id, "IDLE")

        report = run_registered_worker_loop(
            "worker-loop", NeverCalledGateway(), self.queue, self.store,
            self.approvals, self.fleet, max_iterations=1,
            heartbeat_interval_seconds=1, sleeper=lambda _: None,
            iteration_runner=idle_runner,
        )
        self.assertEqual(report.iterations, 1)
        self.assertEqual(self.fleet.list_workers()[0].state, "stopped")

    def test_registered_loop_rejects_duplicate_live_worker_id(self):
        from orchestrator.worker import run_registered_worker_loop
        from orchestrator.worker import WorkerError

        self.fleet.register("worker-duplicate")
        with self.assertRaises(WorkerError):
            run_registered_worker_loop(
                "worker-duplicate", NeverCalledGateway(), self.queue,
                self.store, self.approvals, self.fleet, max_iterations=1,
            )
