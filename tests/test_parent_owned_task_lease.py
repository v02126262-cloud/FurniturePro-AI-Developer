from __future__ import annotations

from datetime import datetime, timedelta, timezone
import tempfile
import time
import unittest
from pathlib import Path

from orchestrator.parent_owned_task_lease import (
    ParentOwnedLeaseError,
    ParentOwnedTaskLease,
)
from orchestrator.task_queue import LeaseClaim, QueueError, SQLiteTaskQueue


def _claim(generation: int = 3) -> LeaseClaim:
    return LeaseClaim(
        "parent-owned-task",
        "parent-worker",
        generation,
        (datetime.now(timezone.utc) + timedelta(minutes=5)).isoformat(),
    )


class _FakeHeartbeat:
    def __init__(self, queue, claim, *, lease_seconds, interval_seconds):
        self.queue = queue
        self.claim = claim
        self.stopped = False
        self.fail_stop = False
        self.fail_live = False
        self.fail_start = False

    @property
    def current_claim(self):
        return self.claim

    def start(self):
        self.queue.events.append("heartbeat_start")
        if self.fail_start:
            raise QueueError("injected startup failure")
        return self

    def require_live(self):
        if self.fail_live:
            raise QueueError("injected lease loss")

    def stop(self):
        self.queue.events.append("heartbeat_stop")
        if self.fail_stop:
            raise QueueError("injected shutdown failure")
        self.stopped = True


_MISSING = object()


class _FakeQueue:
    def __init__(self, claim=_MISSING):
        self.claim = _claim() if claim is _MISSING else claim
        self.events = []
        self.fail_renew = False
        self.fail_assert = False
        self.heartbeat = None

    def claim_next_fenced(self, worker_id, *, lease_seconds, capabilities=(), roles=()):
        self.events.append("claim")
        return self.claim

    def renew_claim(self, claim, *, lease_seconds):
        self.events.append("renew")
        if self.fail_renew:
            raise QueueError("injected renewal failure")
        return LeaseClaim(
            claim.task_id, claim.worker_id, claim.lease_generation,
            (datetime.now(timezone.utc) + timedelta(seconds=lease_seconds)).isoformat(),
        )

    def assert_claim(self, claim):
        self.events.append("assert")
        if self.fail_assert:
            raise QueueError("claim superseded")

    def complete_claim(self, claim):
        self.events.append(("complete", claim.lease_generation))
        return "completed"

    def block_claim(self, claim, *, reason):
        self.events.append(("block", claim.lease_generation, reason))
        return "blocked"


class ParentOwnedTaskLeaseTests(unittest.TestCase):
    def make_coordinator(self, queue):
        def factory(*args, **kwargs):
            heartbeat = _FakeHeartbeat(*args, **kwargs)
            queue.heartbeat = heartbeat
            return heartbeat

        return ParentOwnedTaskLease(
            queue, "parent-worker", lease_seconds=30,
            heartbeat_interval_seconds=0.02, heartbeat_factory=factory,
        )

    def test_initial_renewal_precedes_heartbeat_and_live_check(self):
        queue = _FakeQueue()
        lease = self.make_coordinator(queue)
        claim = lease.acquire()
        self.assertEqual(claim.lease_generation, queue.claim.lease_generation)
        self.assertEqual(
            queue.events,
            ["claim", "renew", "heartbeat_start", "assert"],
        )
        self.assertEqual(lease.current_claim, claim)
        lease.close()
        self.assertTrue(queue.heartbeat.stopped)

    def test_claim_owned_by_another_worker_is_rejected_before_renewal(self):
        foreign_claim = LeaseClaim(
            "parent-owned-task",
            "different-worker",
            3,
            (datetime.now(timezone.utc) + timedelta(minutes=5)).isoformat(),
        )
        queue = _FakeQueue(claim=foreign_claim)
        lease = self.make_coordinator(queue)
        with self.assertRaisesRegex(ParentOwnedLeaseError, "different worker"):
            lease.acquire()
        self.assertEqual(queue.events, ["claim"])
        self.assertIsNone(queue.heartbeat)
        self.assertFalse(lease.acquired)

    def test_failed_initial_renewal_prevents_heartbeat_and_child_eligibility(self):
        queue = _FakeQueue()
        queue.fail_renew = True
        lease = self.make_coordinator(queue)
        with self.assertRaises(ParentOwnedLeaseError):
            lease.acquire()
        self.assertEqual(queue.events, ["claim", "renew"])
        self.assertIsNone(queue.heartbeat)
        self.assertNotIn("complete", queue.events)

    def test_heartbeat_start_failure_attempts_shutdown_and_prevents_dispatch(self):
        queue = _FakeQueue()
        lease = self.make_coordinator(queue)
        original_factory = lease.heartbeat_factory

        def failing_factory(*args, **kwargs):
            heartbeat = original_factory(*args, **kwargs)
            heartbeat.fail_start = True
            queue.heartbeat = heartbeat
            return heartbeat

        lease.heartbeat_factory = failing_factory
        with self.assertRaises(ParentOwnedLeaseError):
            lease.acquire()
        self.assertEqual(
            queue.events,
            ["claim", "renew", "heartbeat_start", "heartbeat_stop"],
        )
        self.assertTrue(queue.heartbeat.stopped)
        self.assertNotIn("complete", queue.events)

    def test_no_available_task_does_not_start_heartbeat(self):
        queue = _FakeQueue(claim=None)
        lease = self.make_coordinator(queue)
        self.assertIsNone(lease.acquire())
        self.assertEqual(queue.events, ["claim"])
        self.assertFalse(lease.acquired)

    def test_final_live_check_precedes_fenced_completion(self):
        queue = _FakeQueue()
        lease = self.make_coordinator(queue)
        lease.acquire()
        result = lease.complete()
        self.assertEqual(result, "completed")
        self.assertEqual(
            queue.events,
            [
                "claim", "renew", "heartbeat_start", "assert",
                "heartbeat_stop", "assert", ("complete", 3),
            ],
        )

    def test_heartbeat_shutdown_failure_prevents_terminal_transition(self):
        queue = _FakeQueue()
        lease = self.make_coordinator(queue)
        lease.acquire()
        queue.heartbeat.fail_stop = True
        with self.assertRaises(ParentOwnedLeaseError):
            lease.complete()
        self.assertNotIn(("complete", 3), queue.events)
        self.assertEqual(queue.events[-1], "heartbeat_stop")

    def test_lost_lease_prevents_terminal_transition(self):
        queue = _FakeQueue()
        lease = self.make_coordinator(queue)
        lease.acquire()
        queue.fail_assert = True
        with self.assertRaises(ParentOwnedLeaseError):
            lease.complete()
        self.assertNotIn(("complete", 3), queue.events)

    def test_block_uses_latest_generation_and_requires_reason(self):
        queue = _FakeQueue()
        lease = self.make_coordinator(queue)
        lease.acquire()
        with self.assertRaises(ParentOwnedLeaseError):
            lease.block(reason=" ")
        self.assertEqual(lease.block(reason="manual review required"), "blocked")
        self.assertIn(("block", 3, "manual review required"), queue.events)

    def test_reclaimed_lease_during_child_work_prevents_parent_completion(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "queue.sqlite"
            with SQLiteTaskQueue(path) as queue:
                queue.enqueue("parent-owned-task", {
                    "task": "Do not complete after lease reclamation.",
                    "project": "Worker Fleet",
                    "allowed_paths": ["orchestrator/worker.py"],
                })
                # A deterministic no-thread heartbeat keeps the test focused
                # on the parent/queue fencing boundary rather than thread timing.
                class SilentHeartbeat:
                    def __init__(self, _queue, claim, **_kwargs):
                        self.current_claim = claim

                    def start(self):
                        return self

                    def require_live(self):
                        return None

                    def stop(self):
                        return None

                lease = ParentOwnedTaskLease(
                    queue, "parent-worker", lease_seconds=30,
                    heartbeat_factory=SilentHeartbeat,
                )
                original_claim = lease.acquire()
                self.assertIsNotNone(original_claim)

                # Model a child still running after its lease expires and a
                # replacement worker atomically reclaims the task.
                reclaimed_at = datetime.now(timezone.utc) + timedelta(seconds=31)
                replacement_claim = queue.claim_next_fenced(
                    "replacement-worker", lease_seconds=30, now=reclaimed_at,
                )
                self.assertIsNotNone(replacement_claim)
                self.assertGreater(
                    replacement_claim.lease_generation,
                    original_claim.lease_generation,
                )

                # The old parent must fail closed; it cannot complete the
                # replacement worker's generation.
                with self.assertRaises(ParentOwnedLeaseError):
                    lease.complete()

                current = queue.get("parent-owned-task")
                self.assertEqual(current.status.value, "claimed")
                self.assertEqual(current.worker_id, "replacement-worker")
                self.assertEqual(current.lease_generation, replacement_claim.lease_generation)

    def test_sqlite_parent_heartbeat_keeps_exact_claim_live_until_completion(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "queue.sqlite"
            with SQLiteTaskQueue(path) as queue:
                queue.enqueue("parent-owned-task", {
                    "task": "Verify parent-owned lease renewal.",
                    "project": "Worker Fleet",
                    "allowed_paths": ["orchestrator/worker.py"],
                })
                lease = ParentOwnedTaskLease(
                    queue, "parent-worker", lease_seconds=30,
                    heartbeat_interval_seconds=0.02,
                )
                claim = lease.acquire()
                self.assertIsNotNone(claim)
                time.sleep(0.08)
                current = lease.require_live()
                self.assertEqual(current.lease_generation, claim.lease_generation)
                completed = lease.complete()
                self.assertEqual(completed.status.value, "completed")
                self.assertEqual(queue.get("parent-owned-task").status.value, "completed")


if __name__ == "__main__":
    unittest.main()
