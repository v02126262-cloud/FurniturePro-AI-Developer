import multiprocessing
import sqlite3
import tempfile
import threading
import unittest
from unittest.mock import Mock, patch
from datetime import datetime, timedelta, timezone
from pathlib import Path

from orchestrator.worker_fleet import (
    SQLiteWorkerFleet, WorkerFleetError, WorkerRegistration, _FleetHeartbeatThread,
)



def _race_register_process(db_path, start_event, results):
    fleet = SQLiteWorkerFleet(db_path, stale_after_seconds=30)
    try:
        if not start_event.wait(10):
            results.put(("timeout", None))
            return
        try:
            registration = fleet.register("worker-process-race")
            results.put(("registered", registration.generation))
        except WorkerFleetError:
            results.put(("rejected", None))
    finally:
        fleet.close()


def _race_capacity_process(db_path, worker_id, start_event, results):
    fleet = SQLiteWorkerFleet(db_path, stale_after_seconds=30)
    try:
        if not start_event.wait(10):
            results.put(("timeout", worker_id))
            return
        try:
            registration = fleet.register(
                worker_id, max_active_workers=1,
            )
            results.put(("registered", registration.worker_id))
        except WorkerFleetError:
            results.put(("rejected", worker_id))
    finally:
        fleet.close()


def _race_old_stop_process(db_path, registration, now, start_event, results):
    fleet = SQLiteWorkerFleet(db_path, stale_after_seconds=30)
    try:
        if not start_event.wait(10):
            results.put(("timeout", None))
            return
        try:
            fleet.stop(registration, now=now)
            results.put(("stopped", registration.generation))
        except WorkerFleetError:
            results.put(("fenced", registration.generation))
    finally:
        fleet.close()


def _race_reclaim_process(db_path, worker_id, now, start_event, results):
    fleet = SQLiteWorkerFleet(db_path, stale_after_seconds=30)
    try:
        if not start_event.wait(10):
            results.put(("timeout", None))
            return
        try:
            registration = fleet.register(worker_id, now=now)
            results.put(("registered", registration.generation))
        except WorkerFleetError:
            results.put(("rejected", None))
    finally:
        fleet.close()


def _race_old_heartbeat_process(db_path, registration, start_event, results):
    fleet = SQLiteWorkerFleet(db_path, stale_after_seconds=30)
    try:
        if not start_event.wait(10):
            results.put(("timeout", None))
            return
        try:
            fleet.heartbeat(registration)
            results.put(("heartbeat", registration.generation))
        except WorkerFleetError:
            results.put(("fenced", None))
    finally:
        fleet.close()


def _crash_after_worker_registration(db_path, marker_path):
    """Persist a registration, then terminate without registry cleanup."""
    import os
    fleet = SQLiteWorkerFleet(db_path, stale_after_seconds=30)
    registration = fleet.register("worker-crash-restart")
    stamp = datetime.now(timezone.utc).isoformat()
    with open(marker_path, "w", encoding="ascii") as marker:
        marker.write(f"{registration.generation} {stamp}")
        marker.flush()
        os.fsync(marker.fileno())
    os._exit(23)


class WorkerFleetTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.db = str(Path(self.temp.name) / "fleet.sqlite3")
        self.fleet = SQLiteWorkerFleet(self.db, stale_after_seconds=30)
        self.now = datetime(2026, 12, 19, 12, 0, tzinfo=timezone.utc)

    def tearDown(self):
        self.fleet.close()
        self.temp.cleanup()

    def test_initialization_failure_closes_opened_connection(self):
        connection = Mock()
        connection.execute.side_effect = sqlite3.OperationalError("schema setup failed")
        with patch("orchestrator.worker_fleet.sqlite3.connect", return_value=connection):
            with self.assertRaises(WorkerFleetError):
                SQLiteWorkerFleet(self.db, stale_after_seconds=30)
        connection.close.assert_called_once_with()

    def test_register_rejects_malformed_persisted_generation(self):
        for index, generation in enumerate(("corrupt", 1.5)):
            worker_id = f"worker-corrupt-generation-{index}"
            self.fleet._connection.execute(
                """INSERT INTO worker_presence(
                       worker_id,generation,state,started_at,last_seen_at
                   ) VALUES(?,?,'stopped',?,?)""",
                (worker_id, generation, self.now.isoformat(), self.now.isoformat()),
            )
        self.fleet._connection.commit()

        for worker_id in ("worker-corrupt-generation-0", "worker-corrupt-generation-1"):
            with self.subTest(worker_id=worker_id), self.assertRaises(WorkerFleetError):
                self.fleet.register(worker_id, now=self.now + timedelta(seconds=1))

    def test_list_workers_rejects_malformed_persisted_generation(self):
        self.fleet._connection.execute(
            """INSERT INTO worker_presence(
                   worker_id,generation,state,started_at,last_seen_at
               ) VALUES(?,?,'stopped',?,?)""",
            ("worker-corrupt-generation-list", "not-an-integer",
             self.now.isoformat(), self.now.isoformat()),
        )
        self.fleet._connection.commit()
        with self.assertRaises(WorkerFleetError):
            self.fleet.list_workers(now=self.now)

    def test_list_workers_rejects_malformed_persisted_state_and_timestamps(self):
        self.fleet._connection.execute("PRAGMA ignore_check_constraints=ON")
        rows = (
            ("worker-corrupt-state", 1, "unknown", self.now.isoformat(), self.now.isoformat()),
            ("worker-corrupt-started-at", 1, "stopped", "not-a-timestamp", self.now.isoformat()),
            ("worker-corrupt-last-seen", 1, "stopped", self.now.isoformat(), "not-a-timestamp"),
            ("worker-naive-timestamp", 1, "stopped", "2026-12-19T12:00:00", self.now.isoformat()),
        )
        self.fleet._connection.executemany(
            """INSERT INTO worker_presence(
                   worker_id,generation,state,started_at,last_seen_at
               ) VALUES(?,?,?,?,?)""",
            rows,
        )
        self.fleet._connection.commit()
        for worker_id, *_ in rows:
            with self.subTest(worker_id=worker_id), self.assertRaises(WorkerFleetError):
                self.fleet.list_workers(now=self.now)

    def test_heartbeat_rejects_malformed_persisted_timestamp(self):
        registration = self.fleet.register("worker-corrupt-heartbeat", now=self.now)
        self.fleet._connection.execute(
            "UPDATE worker_presence SET started_at='invalid' WHERE worker_id=?",
            (registration.worker_id,),
        )
        self.fleet._connection.commit()
        with self.assertRaises(WorkerFleetError):
            self.fleet.heartbeat(registration, now=self.now + timedelta(seconds=1))

    def test_active_corrupt_timestamp_cannot_bypass_global_capacity(self):
        self.fleet._connection.execute("PRAGMA ignore_check_constraints=ON")
        self.fleet._connection.execute(
            """INSERT INTO worker_presence(
                   worker_id,generation,state,started_at,last_seen_at
               ) VALUES(?,1,'active',?,?)""",
            ("worker-corrupt-capacity", self.now.isoformat(), "invalid"),
        )
        self.fleet._connection.commit()
        with self.assertRaises(WorkerFleetError):
            self.fleet.register(
                "worker-capacity-bypass", now=self.now,
                max_active_workers=1,
            )

    def test_mark_stale_fails_closed_on_corrupt_active_presence(self):
        self.fleet._connection.execute("PRAGMA ignore_check_constraints=ON")
        self.fleet._connection.execute(
            """INSERT INTO worker_presence(
                   worker_id,generation,state,started_at,last_seen_at
               ) VALUES(?,1,'active',?,?)""",
            ("worker-corrupt-stale", "invalid", self.now.isoformat()),
        )
        self.fleet._connection.commit()
        with self.assertRaises(WorkerFleetError):
            self.fleet.mark_stale(now=self.now + timedelta(seconds=31))
        state = self.fleet._connection.execute(
            "SELECT state FROM worker_presence WHERE worker_id=?",
            ("worker-corrupt-stale",),
        ).fetchone()[0]
        self.assertEqual(state, "active")

    def test_mark_stale_holds_write_reservation_while_scanning(self):
        registration = self.fleet.register("worker-stale-scan", now=self.now)
        second = SQLiteWorkerFleet(self.db, stale_after_seconds=30)
        try:
            # BEGIN IMMEDIATE in mark_stale must prevent a heartbeat writer from
            # refreshing this row between stale classification and UPDATE.
            self.fleet._connection.execute("BEGIN IMMEDIATE")
            self.fleet._connection.execute(
                "UPDATE worker_presence SET last_seen_at=? WHERE worker_id=?",
                ((self.now - timedelta(seconds=31)).isoformat(), registration.worker_id),
            )
            self.fleet._connection.commit()
            result = self.fleet.mark_stale(now=self.now)
            self.assertEqual(result, 1)
            with self.assertRaises(WorkerFleetError):
                second.heartbeat(registration, now=self.now + timedelta(seconds=1))
        finally:
            second.close()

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

    def test_global_active_worker_capacity_is_enforced_across_connections(self):
        second = SQLiteWorkerFleet(self.db, stale_after_seconds=30)
        try:
            self.fleet.register("worker-a", now=self.now, max_active_workers=1)
            with self.assertRaises(WorkerFleetError):
                second.register("worker-b", now=self.now + timedelta(seconds=1), max_active_workers=1)
            self.fleet.stop(WorkerRegistration("worker-a", 1), now=self.now + timedelta(seconds=2))
            registration = second.register("worker-b", now=self.now + timedelta(seconds=3), max_active_workers=1)
            self.assertEqual(registration.worker_id, "worker-b")
        finally:
            second.close()


    def test_two_processes_cannot_register_the_same_worker_incarnation(self):
        context = multiprocessing.get_context("spawn")
        start_event = context.Event()
        results = context.Queue()
        processes = [
            context.Process(target=_race_register_process, args=(self.db, start_event, results))
            for _ in range(2)
        ]
        for process in processes:
            process.start()
        start_event.set()
        outcomes = [results.get(timeout=15) for _ in processes]
        for process in processes:
            process.join(timeout=15)
            self.assertEqual(process.exitcode, 0)
        self.assertEqual(sorted(item[0] for item in outcomes), ["registered", "rejected"])
        self.assertEqual(self.fleet.list_workers()[0].generation, 1)

    def test_old_process_heartbeat_cannot_resurrect_during_replacement_race(self):
        old = self.fleet.register(
            "worker-process-race",
            now=datetime.now(timezone.utc) - timedelta(seconds=60),
        )
        context = multiprocessing.get_context("spawn")
        start_event = context.Event()
        results = context.Queue()
        heartbeat = context.Process(
            target=_race_old_heartbeat_process,
            args=(self.db, old, start_event, results),
        )
        replacement = context.Process(
            target=_race_register_process,
            args=(self.db, start_event, results),
        )
        heartbeat.start()
        replacement.start()
        start_event.set()
        outcomes = [results.get(timeout=15) for _ in range(2)]
        for process in (heartbeat, replacement):
            process.join(timeout=15)
            self.assertEqual(process.exitcode, 0)
        self.assertIn(("fenced", None), outcomes)
        self.assertIn(("registered", 2), outcomes)
        current = self.fleet.list_workers()[0]
        self.assertEqual((current.generation, current.state), (2, "active"))

    def test_reclaim_racing_old_registration_stop_keeps_new_generation_active(self):
        old = self.fleet.register(
            "worker-reclaim-stop-race",
            now=datetime.now(timezone.utc) - timedelta(seconds=60),
        )
        race_now = datetime.now(timezone.utc)
        context = multiprocessing.get_context("spawn")
        start_event = context.Event()
        results = context.Queue()
        old_stop = context.Process(
            target=_race_old_stop_process,
            args=(self.db, old, race_now, start_event, results),
        )
        reclaim = context.Process(
            target=_race_reclaim_process,
            args=(self.db, old.worker_id, race_now, start_event, results),
        )
        old_stop.start()
        reclaim.start()
        start_event.set()
        outcomes = [results.get(timeout=15) for _ in range(2)]
        for process in (old_stop, reclaim):
            process.join(timeout=15)
            self.assertFalse(process.is_alive(), "worker race subprocess did not exit")
            self.assertEqual(process.exitcode, 0)

        statuses = {status for status, _ in outcomes}
        self.assertEqual(len(outcomes), 2)
        self.assertTrue(statuses.intersection({"stopped", "fenced"}))
        self.assertIn(("registered", old.generation + 1), outcomes)
        current = self.fleet.list_workers(now=race_now + timedelta(seconds=1))
        self.assertEqual(len(current), 1)
        self.assertEqual(
            (current[0].generation, current[0].state),
            (old.generation + 1, "active"),
        )
        with self.assertRaises(WorkerFleetError):
            self.fleet.stop(old, now=race_now + timedelta(seconds=2))


    def test_abrupt_process_death_allows_same_worker_id_restart_after_stale_timeout(self):
        context = multiprocessing.get_context("spawn")
        marker = str(Path(self.temp.name) / "crashed-worker.txt")
        process = context.Process(
            target=_crash_after_worker_registration,
            args=(self.db, marker),
        )
        process.start()
        process.join(timeout=15)
        self.assertFalse(process.is_alive(), "crashed worker subprocess did not exit")
        self.assertEqual(process.exitcode, 23)
        with open(marker, encoding="ascii") as source:
            generation_text, timestamp_text = source.read().split()
        self.assertEqual(int(generation_text), 1)
        crashed_at = datetime.fromisoformat(timestamp_text)

        # No finally/stop cleanup ran in the child. The replacement relies only
        # on the durable heartbeat timeout and must receive a new generation.
        replacement = self.fleet.register(
            "worker-crash-restart", now=crashed_at + timedelta(seconds=31)
        )
        self.assertEqual(replacement.generation, 2)
        with self.assertRaises(WorkerFleetError):
            self.fleet.heartbeat(
                WorkerRegistration("worker-crash-restart", 1),
                now=crashed_at + timedelta(seconds=32),
            )
        current = self.fleet.list_workers(
            now=crashed_at + timedelta(seconds=32)
        )
        self.assertEqual(
            (current[0].generation, current[0].state), (2, "active")
        )

    def test_stopped_worker_can_restart_with_new_generation_and_old_handle_is_fenced(self):
        old = self.fleet.register("worker-restart", now=self.now)
        self.fleet.stop(old, now=self.now + timedelta(seconds=1))

        replacement = self.fleet.register(
            "worker-restart", now=self.now + timedelta(seconds=2)
        )
        self.assertEqual(replacement.generation, old.generation + 1)

        with self.assertRaises(WorkerFleetError):
            self.fleet.heartbeat(old, now=self.now + timedelta(seconds=3))
        with self.assertRaises(WorkerFleetError):
            self.fleet.stop(old, now=self.now + timedelta(seconds=3))

        presence = self.fleet.heartbeat(
            replacement, now=self.now + timedelta(seconds=4)
        )
        self.assertEqual(
            (presence.worker_id, presence.generation, presence.state),
            ("worker-restart", replacement.generation, "active"),
        )
        current = self.fleet.list_workers(now=self.now + timedelta(seconds=4))
        self.assertEqual(len(current), 1)
        self.assertEqual(current[0].generation, replacement.generation)
        self.assertEqual(current[0].state, "active")

    def test_global_active_worker_capacity_is_enforced_across_processes(self):
        context = multiprocessing.get_context("spawn")
        start_event = context.Event()
        results = context.Queue()
        workers = ("worker-capacity-race-a", "worker-capacity-race-b")
        processes = [
            context.Process(
                target=_race_capacity_process,
                args=(self.db, worker_id, start_event, results),
            )
            for worker_id in workers
        ]
        for process in processes:
            process.start()
        start_event.set()
        outcomes = [results.get(timeout=15) for _ in processes]
        for process in processes:
            process.join(timeout=15)
            self.assertEqual(process.exitcode, 0)
        self.assertEqual(
            sorted(outcome[0] for outcome in outcomes),
            ["registered", "rejected"],
        )
        active = [
            worker for worker in self.fleet.list_workers()
            if worker.state == "active"
        ]
        self.assertEqual(len(active), 1)
        self.assertEqual(active[0].worker_id, next(
            worker_id for status, worker_id in outcomes
            if status == "registered"
        ))


    def test_sqlite_busy_failure_rolls_back_and_registry_recovers(self):
        blocker = sqlite3.connect(self.db, timeout=1)
        try:
            blocker.execute("BEGIN EXCLUSIVE")
            self.fleet._connection.execute("PRAGMA busy_timeout=10")
            with self.assertRaises(WorkerFleetError):
                self.fleet.register("worker-busy", now=self.now)
            blocker.rollback()

            registration = self.fleet.register("worker-busy", now=self.now)
            self.assertEqual(registration.generation, 1)
            current = self.fleet.list_workers(now=self.now)
            self.assertEqual(
                [(worker.worker_id, worker.generation, worker.state) for worker in current],
                [("worker-busy", 1, "active")],
            )
        finally:
            blocker.close()

    def test_heartbeat_startup_failure_joins_thread_before_raising(self):
        heartbeat = _FleetHeartbeatThread(
            self.db, WorkerRegistration("worker-startup-failure", 1),
            stale_after_seconds=30, interval_seconds=0.01,
        )
        with patch(
            "orchestrator.worker_fleet.SQLiteWorkerFleet",
            side_effect=sqlite3.OperationalError("database unavailable"),
        ):
            with self.assertRaises(WorkerFleetError):
                heartbeat.start()

        self.assertFalse(heartbeat._thread.is_alive())
        self.assertTrue(heartbeat._ready.is_set())

    def test_heartbeat_shutdown_waits_for_inflight_heartbeat_and_closes_registry(self):
        heartbeat_entered = threading.Event()
        release_heartbeat = threading.Event()
        registry_closed = threading.Event()

        class BlockingRegistry:
            def __init__(self, db_path, *, stale_after_seconds):
                self.db_path = db_path
                self.stale_after_seconds = stale_after_seconds

            def heartbeat(self, registration):
                heartbeat_entered.set()
                if not release_heartbeat.wait(timeout=5):
                    raise AssertionError("test did not release in-flight heartbeat")

            def close(self):
                registry_closed.set()

        heartbeat = _FleetHeartbeatThread(
            self.db, WorkerRegistration("worker-shutdown", 1),
            stale_after_seconds=30, interval_seconds=0.01,
        )
        stop_started = threading.Event()
        stop_errors = []

        def stop_heartbeat():
            stop_started.set()
            try:
                heartbeat.stop()
            except Exception as exc:
                stop_errors.append(exc)

        with patch("orchestrator.worker_fleet.SQLiteWorkerFleet", BlockingRegistry):
            heartbeat.start()
            self.assertTrue(heartbeat_entered.wait(timeout=2))
            stopper = threading.Thread(target=stop_heartbeat)
            stopper.start()
            self.assertTrue(stop_started.wait(timeout=2))
            release_heartbeat.set()
            stopper.join(timeout=5)

        self.assertFalse(stopper.is_alive())
        self.assertEqual(stop_errors, [])
        self.assertTrue(registry_closed.is_set())
        self.assertFalse(heartbeat._thread.is_alive())

    def test_heartbeat_registry_close_failure_is_reported_on_stop(self):
        registry_closed = threading.Event()

        class CloseFailingRegistry:
            def __init__(self, db_path, *, stale_after_seconds):
                pass

            def close(self):
                registry_closed.set()
                raise sqlite3.OperationalError("close failed")

        heartbeat = _FleetHeartbeatThread(
            self.db, WorkerRegistration("worker-close-failure", 1),
            stale_after_seconds=30, interval_seconds=0.01,
        )
        with patch(
            "orchestrator.worker_fleet.SQLiteWorkerFleet",
            CloseFailingRegistry,
        ):
            heartbeat.start()
            with self.assertRaisesRegex(WorkerFleetError, "heartbeat was lost"):
                heartbeat.stop()

        self.assertTrue(registry_closed.is_set())
        self.assertFalse(heartbeat._thread.is_alive())
        self.assertIsInstance(heartbeat._cleanup_error, sqlite3.OperationalError)

    def test_heartbeat_rejects_malformed_registration_handles_before_database_access(self):
        valid = self.fleet.register("worker-a", now=self.now)
        malformed = (
            WorkerRegistration("worker-a", True),
            WorkerRegistration("worker-a", False),
            WorkerRegistration("worker-a", 0),
            WorkerRegistration("worker-a", -1),
            WorkerRegistration("bad worker", 1),
            WorkerRegistration("", 1),
        )
        for registration in malformed:
            with self.subTest(registration=registration), self.assertRaises(WorkerFleetError):
                self.fleet.heartbeat(registration, now=self.now + timedelta(seconds=1))
        self.assertEqual(self.fleet.heartbeat(valid, now=self.now + timedelta(seconds=2)).generation, 1)

    def test_stop_rejects_corrupt_persisted_timestamp_without_mutating_row(self):
        registration = self.fleet.register("worker-corrupt-stop", now=self.now)
        self.fleet._connection.execute(
            "UPDATE worker_presence SET last_seen_at='invalid' WHERE worker_id=?",
            (registration.worker_id,),
        )
        self.fleet._connection.commit()
        with self.assertRaises(WorkerFleetError):
            self.fleet.stop(registration, now=self.now + timedelta(seconds=1))
        row = self.fleet._connection.execute(
            "SELECT state,last_seen_at FROM worker_presence WHERE worker_id=?",
            (registration.worker_id,),
        ).fetchone()
        self.assertEqual((row["state"], row["last_seen_at"]), ("active", "invalid"))

    def test_stop_rejects_boolean_generation_without_stopping_live_registration(self):
        valid = self.fleet.register("worker-a", now=self.now)
        with self.assertRaises(WorkerFleetError):
            self.fleet.stop(WorkerRegistration("worker-a", True), now=self.now + timedelta(seconds=1))
        self.assertEqual(self.fleet.list_workers(now=self.now + timedelta(seconds=1))[0].state, "active")
        self.fleet.stop(valid, now=self.now + timedelta(seconds=2))

    def test_heartbeat_thread_rejects_malformed_registration_at_construction(self):
        with self.assertRaises(WorkerFleetError):
            _FleetHeartbeatThread(
                self.db, WorkerRegistration("worker-a", True),
                stale_after_seconds=30, interval_seconds=1,
            )

    def test_invalid_global_capacity_is_rejected(self):
        with self.assertRaises(WorkerFleetError):
            self.fleet.register("worker-a", max_active_workers=True)


if __name__ == "__main__":
    unittest.main()
