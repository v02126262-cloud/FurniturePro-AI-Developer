"""Deterministic concurrency regression for Worker Fleet stale scans."""

import tempfile
import threading
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import patch

from orchestrator import worker_fleet
from orchestrator.worker_fleet import SQLiteWorkerFleet, WorkerFleetError


class WorkerFleetStaleScanConcurrencyTests(unittest.TestCase):
    def test_heartbeat_cannot_commit_between_stale_scan_and_transition(self):
        with tempfile.TemporaryDirectory() as directory:
            database = str(Path(directory) / "fleet.sqlite3")
            now = datetime(2026, 12, 31, 12, 0, tzinfo=timezone.utc)

            setup = SQLiteWorkerFleet(database, stale_after_seconds=30)
            registration = setup.register("worker-race", now=now)
            setup._connection.execute(
                "UPDATE worker_presence SET last_seen_at=? WHERE worker_id=?",
                ((now - timedelta(seconds=31)).isoformat(), registration.worker_id),
            )
            setup._connection.commit()
            setup.close()

            scan_paused = threading.Event()
            allow_scan_to_finish = threading.Event()
            heartbeat_started = threading.Event()
            heartbeat_finished = threading.Event()
            outcomes = {}
            original_active_presences = worker_fleet._active_presences

            def pause_after_scan(connection):
                # mark_stale calls this only after BEGIN IMMEDIATE has returned,
                # so the write reservation is already held when the test pauses.
                rows = original_active_presences(connection)
                scan_paused.set()
                if not allow_scan_to_finish.wait(10):
                    raise AssertionError("test did not release paused stale scan")
                return rows

            def run_stale_scan():
                scanner = None
                try:
                    # SQLite connections are thread-affine by default.
                    scanner = SQLiteWorkerFleet(database, stale_after_seconds=30)
                    outcomes["stale_count"] = scanner.mark_stale(now=now)
                except Exception as exc:
                    outcomes["stale_error"] = exc
                finally:
                    if scanner is not None:
                        scanner.close()

            def run_heartbeat():
                heartbeater = None
                try:
                    heartbeater = SQLiteWorkerFleet(database, stale_after_seconds=30)
                    heartbeat_started.set()
                    heartbeater.heartbeat(
                        registration, now=now + timedelta(seconds=1)
                    )
                    outcomes["heartbeat"] = "committed"
                except WorkerFleetError:
                    outcomes["heartbeat"] = "rejected"
                except Exception as exc:
                    outcomes["heartbeat_error"] = exc
                finally:
                    if heartbeater is not None:
                        heartbeater.close()
                    heartbeat_finished.set()

            stale_thread = threading.Thread(target=run_stale_scan)
            heartbeat_thread = None
            try:
                with patch.object(
                    worker_fleet, "_active_presences", side_effect=pause_after_scan
                ):
                    stale_thread.start()
                    self.assertTrue(
                        scan_paused.wait(5),
                        "stale scan did not pause after acquiring its write reservation",
                    )

                    heartbeat_thread = threading.Thread(target=run_heartbeat)
                    heartbeat_thread.start()
                    self.assertTrue(heartbeat_started.wait(5))
                    self.assertFalse(
                        heartbeat_finished.wait(0.15),
                        "heartbeat committed while stale scan held its write reservation",
                    )

                    allow_scan_to_finish.set()
                    stale_thread.join(10)
                    heartbeat_thread.join(10)

                self.assertFalse(stale_thread.is_alive(), "stale scan thread leaked")
                self.assertFalse(heartbeat_thread.is_alive(), "heartbeat thread leaked")
                self.assertNotIn("stale_error", outcomes)
                self.assertNotIn("heartbeat_error", outcomes)
                self.assertEqual(outcomes.get("stale_count"), 1)
                self.assertEqual(outcomes.get("heartbeat"), "rejected")

                verifier = SQLiteWorkerFleet(database, stale_after_seconds=30)
                try:
                    persisted = verifier.list_workers(now=now)[0]
                    self.assertEqual(persisted.state, "stale")
                finally:
                    verifier.close()
            finally:
                allow_scan_to_finish.set()
                stale_thread.join(10)
                if heartbeat_thread is not None:
                    heartbeat_thread.join(10)


if __name__ == "__main__":
    unittest.main()
