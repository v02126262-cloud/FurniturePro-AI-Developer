from __future__ import annotations

import threading
import time
import unittest
from datetime import datetime, timedelta, timezone

from orchestrator.fenced_lease_heartbeat import FencedLeaseHeartbeat
from orchestrator.task_queue import LeaseClaim, QueueError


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
    def test_renews_exact_generation_independently(self):
        queue = _RenewingQueue()
        with FencedLeaseHeartbeat(
            queue, _claim(), lease_seconds=30, interval_seconds=0.02,
        ) as heartbeat:
            self.assertTrue(queue.renewed.wait(timeout=1))
            heartbeat.require_live()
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
        with self.assertRaises(QueueError):
            heartbeat.stop()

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
