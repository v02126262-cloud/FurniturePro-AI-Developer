from __future__ import annotations

import threading
import time
import tempfile
import unittest
from unittest.mock import patch
from pathlib import Path
from datetime import datetime, timedelta, timezone

from orchestrator.fenced_lease_heartbeat import FencedLeaseHeartbeat
from orchestrator.task_queue import LeaseClaim, QueueError, SQLiteTaskQueue


def _claim(generation: int = 7) -> LeaseClaim:
    return LeaseClaim(
        "heartbeat-task", "heartbeat-worker", generation,
        (datetime.now(timezone.utc) + timedelta(minutes=5)).isoformat(),
    )


class _RenewingQueue:
    def __init__(self):
        self.calls = 0
        self.renewed = threading.Event()

    def renew_claim(self, claim, *, lease_seconds=900):
        self.calls += 1
        self.renewed.set()
        return LeaseClaim(
            claim.task_id, claim.worker_id, claim.lease_generation,
            (datetime.now(timezone.utc) + timedelta(seconds=lease_seconds)).isoformat(),
        )


class _FailingQueue:
    def renew_claim(self, claim, *, lease_seconds=900):
        raise QueueError("claim was reclaimed")


class _ChangingIdentityQueue:
    def renew_claim(self, claim, *, lease_seconds=900):
        return LeaseClaim(
            claim.task_id, claim.worker_id, claim.lease_generation + 1,
            (datetime.now(timezone.utc) + timedelta(seconds=lease_seconds)).isoformat(),
        )


class FencedLeaseHeartbeatTests(unittest.TestCase):
    def test_sqlite_connection_close_failure_marks_lease_lost(self):
        with tempfile.TemporaryDirectory() as directory:
            db_path = Path(directory) / "queue.sqlite"
            with SQLiteTaskQueue(db_path) as queue:
                queue.enqueue("sqlite-close-failure-task", {
                    "task": "Surface heartbeat connection cleanup failure.",
                    "project": "Heartbeat integration",
                    "allowed_paths": ["orchestrator/worker.py"],
                })
                claim = queue.claim_next_fenced(
                    "heartbeat-close-worker", lease_seconds=30,
                )
                original_close = SQLiteTaskQueue.close

                def close_with_heartbeat_failure(instance):
                    original_close(instance)
                    if threading.current_thread().name == "fenced-lease-heartbeat":
                        raise OSError("injected heartbeat connection close failure")

                with patch.object(SQLiteTaskQueue, "close", close_with_heartbeat_failure):
                    heartbeat = FencedLeaseHeartbeat(
                        queue, claim, lease_seconds=30, interval_seconds=0.02,
                    ).start()
                    deadline = time.monotonic() + 2
                    while time.monotonic() < deadline:
                        if datetime.fromisoformat(
                            heartbeat.current_claim.lease_until
                        ) > datetime.fromisoformat(claim.lease_until):
                            break
                        time.sleep(0.005)
                    else:
                        self.fail("SQLite heartbeat did not renew before shutdown")
                    with self.assertRaises(QueueError):
                        heartbeat.stop()
                    self.assertTrue(heartbeat.cancel_event.is_set())

    def test_sqlite_heartbeat_renews_through_its_own_connection(self):
        with tempfile.TemporaryDirectory() as directory:
            db_path = Path(directory) / "queue.sqlite"
            with SQLiteTaskQueue(db_path) as queue:
                queue.enqueue("sqlite-heartbeat-task", {
                    "task": "Verify independent SQLite lease renewal.",
                    "project": "Heartbeat integration",
                    "allowed_paths": ["orchestrator/worker.py"],
                })
                claim = queue.claim_next_fenced("heartbeat-integration-worker", lease_seconds=30)
                self.assertIsNotNone(claim)
                original_until = datetime.fromisoformat(claim.lease_until)

                heartbeat = FencedLeaseHeartbeat(
                    queue, claim, lease_seconds=30, interval_seconds=0.02,
                ).start()
                try:
                    deadline = time.monotonic() + 2
                    while time.monotonic() < deadline:
                        current = heartbeat.current_claim
                        if datetime.fromisoformat(current.lease_until) > original_until:
                            break
                        time.sleep(0.005)
                    else:
                        self.fail("SQLite heartbeat did not renew the lease")
                    queue.assert_claim(heartbeat.current_claim)
                    self.assertEqual(
                        queue.get(claim.task_id).lease_generation,
                        claim.lease_generation,
                    )
                finally:
                    heartbeat.stop()

    def test_renews_exact_generation_independently(self):
        queue = _RenewingQueue()
        with FencedLeaseHeartbeat(
            queue, _claim(), lease_seconds=30, interval_seconds=0.02,
        ) as heartbeat:
            self.assertTrue(queue.renewed.wait(timeout=1))
            heartbeat.require_live()
            self.assertEqual(heartbeat.current_claim.lease_generation, 7)
            self.assertGreater(
                datetime.fromisoformat(heartbeat.current_claim.lease_until),
                datetime.now(timezone.utc),
            )
        self.assertGreaterEqual(queue.calls, 1)

    def test_stops_when_claim_is_lost(self):
        heartbeat = FencedLeaseHeartbeat(
            _FailingQueue(), _claim(), lease_seconds=30,
            interval_seconds=0.02,
        ).start()
        deadline = time.monotonic() + 1
        while time.monotonic() < deadline:
            try:
                heartbeat.require_live()
            except QueueError:
                break
            time.sleep(0.005)
        else:
            self.fail("heartbeat did not surface a lost claim")
        self.assertTrue(heartbeat.cancel_event.is_set())
        with self.assertRaises(QueueError):
            heartbeat.stop()

    def test_shutdown_failure_does_not_mask_primary_provider_error(self):
        with self.assertRaisesRegex(RuntimeError, "provider failed") as caught:
            with FencedLeaseHeartbeat(
                _FailingQueue(), _claim(), lease_seconds=30,
                interval_seconds=0.01,
            ):
                time.sleep(0.05)
                raise RuntimeError("provider failed")
        self.assertTrue(any("Lease heartbeat also failed" in note
                            for note in getattr(caught.exception, "__notes__", ())))

    def test_rejects_generation_change_during_renewal(self):
        heartbeat = FencedLeaseHeartbeat(
            _ChangingIdentityQueue(), _claim(), lease_seconds=30,
            interval_seconds=0.02,
        ).start()
        deadline = time.monotonic() + 1
        while time.monotonic() < deadline:
            try:
                heartbeat.require_live()
            except QueueError:
                break
            time.sleep(0.005)
        else:
            self.fail("heartbeat accepted a changed lease generation")
        with self.assertRaises(QueueError):
            heartbeat.stop()


if __name__ == "__main__":
    unittest.main()
