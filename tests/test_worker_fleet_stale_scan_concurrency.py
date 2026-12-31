"""Deterministic concurrency regression for Worker Fleet stale scans."""

import tempfile
import threading
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from orchestrator.worker_fleet import SQLiteWorkerFleet, WorkerFleetError


class WorkerFleetStaleScanConcurrencyTests(unittest.TestCase):
    def test_heartbeat_cannot_commit_between_stale_scan_and_transition(self):
        with tempfile.TemporaryDirectory() as directory:
            database = str(Path(directory) / "fleet.sqlite3")
            scanner = SQLiteWorkerFleet(database, stale_after_seconds=30)
            heartbeater = SQLiteWorkerFleet(database, stale_after_seconds=30)
            now = datetime(2026, 12, 31, 12, 0, tzinfo=timezone.utc)
            registration = scanner.register("worker-race", now=now)
            scanner._connection.execute(
                "UPDATE worker_presence SET last_seen_at=? WHERE worker_id=?",
                ((now - timedelta(seconds=31)).isoformat(), registration.worker_id),
            )
            scanner._connection.commit()

            scan_paused = threading.Event()
            allow_scan_to_finish = threading.Event()
            heartbeat_started = threading.Event()
            heartbeat_finished = threading.Event()
            outcomes = {}

            def pause_before_stale_scan(statement):
                # SQLite invokes the trace callback after BEGIN IMMEDIATE and
                # immediately before this SELECT executes. Pausing here proves
                # the write reservation is already held, without monkeypatching
                # the helper that the production method happens to call.
                if "SELECT * FROM worker_presence WHERE state='active'" in statement.replace("\n", " "):
                    scan_paused.set()
                    allow_scan_to_finish.wait(5)

            def run_stale_scan():
                try:
                    outcomes["stale_count"] = scanner.mark_stale(now=now)
                except Exception as exc:  # captured for assertion in the test thread
                    outcomes["stale_error"] = exc

            def run_heartbeat():
                heartbeat_started.set()
                try:
                    heartbeater.heartbeat(
                        registration, now=now + timedelta(seconds=1)
                    )
                    outcomes["heartbeat"] = "committed"
                except WorkerFleetError:
                    outcomes["heartbeat"] = "rejected"
                except Exception as exc:
                    outcomes["heartbeat_error"] = exc
                finally:
                    heartbeat_finished.set()

            try:
                scanner._connection.set_trace_callback(pause_before_stale_scan)
                stale_thread = threading.Thread(target=run_stale_scan)
                stale_thread.start()
                self.assertTrue(scan_paused.wait(5), "stale scan did not reach the protected read")

                heartbeat_thread = threading.Thread(target=run_heartbeat)
                heartbeat_thread.start()
                self.assertTrue(heartbeat_started.wait(5))
                self.assertFalse(
                    heartbeat_finished.wait(0.15),
                    "heartbeat committed while stale scan held its write reservation",
                )

                allow_scan_to_finish.set()
                stale_thread.join(5)
                heartbeat_thread.join(5)

                self.assertFalse(stale_thread.is_alive(), "stale scan thread leaked")
                self.assertFalse(heartbeat_thread.is_alive(), "heartbeat thread leaked")
                self.assertNotIn("stale_error", outcomes)
                self.assertNotIn("heartbeat_error", outcomes)
                self.assertEqual(outcomes.get("stale_count"), 1)
                self.assertEqual(outcomes.get("heartbeat"), "rejected")
                persisted = scanner.list_workers(now=now)[0]
                self.assertEqual(persisted.state, "stale")
            finally:
                allow_scan_to_finish.set()
                scanner._connection.set_trace_callback(None)
                scanner.close()
                heartbeater.close()


if __name__ == "__main__":
    unittest.main()
