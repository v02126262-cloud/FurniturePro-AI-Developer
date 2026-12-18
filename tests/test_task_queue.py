import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

from orchestrator.task_queue import QueueError, QueueStatus, SQLiteTaskQueue


TASK = {
    "task": "Implement a bounded feature",
    "project": "AI Developer",
    "allowed_paths": ["orchestrator/feature.py", "tests/test_feature.py"],
}


class SQLiteTaskQueueTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.path = Path(self.temp.name) / "queue.sqlite"
        self.now = datetime(2026, 12, 18, 12, 0, tzinfo=timezone.utc)

    def tearDown(self):
        self.temp.cleanup()

    def test_enqueue_claim_complete_and_persist(self):
        with SQLiteTaskQueue(self.path) as queue:
            queued = queue.enqueue("task-001", TASK, now=self.now)
            self.assertEqual(queued.status, QueueStatus.PENDING)
            claimed = queue.claim_next("worker-a", now=self.now)
            self.assertEqual(claimed.status, QueueStatus.CLAIMED)
            self.assertEqual(claimed.attempts, 1)
            completed = queue.complete("task-001", "worker-a", now=self.now + timedelta(seconds=5))
            self.assertEqual(completed.status, QueueStatus.COMPLETED)
        with SQLiteTaskQueue(self.path) as reopened:
            self.assertEqual(reopened.get("task-001").status, QueueStatus.COMPLETED)

    def test_two_queue_instances_cannot_claim_same_live_task(self):
        first = SQLiteTaskQueue(self.path)
        second = SQLiteTaskQueue(self.path)
        try:
            first.enqueue("task-002", TASK, now=self.now)
            one = first.claim_next("worker-a", now=self.now)
            two = second.claim_next("worker-b", now=self.now)
            self.assertEqual(one.task_id, "task-002")
            self.assertIsNone(two)
        finally:
            first.close()
            second.close()

    def test_expired_lease_can_be_reclaimed_and_old_owner_rejected(self):
        with SQLiteTaskQueue(self.path) as queue:
            queue.enqueue("task-003", TASK, now=self.now)
            queue.claim_next("worker-a", lease_seconds=30, now=self.now)
            reclaimed = queue.claim_next("worker-b", now=self.now + timedelta(seconds=31))
            self.assertEqual(reclaimed.worker_id, "worker-b")
            self.assertEqual(reclaimed.attempts, 2)
            with self.assertRaises(QueueError):
                queue.complete("task-003", "worker-a", now=self.now + timedelta(seconds=32))
            self.assertEqual(
                queue.complete("task-003", "worker-b", now=self.now + timedelta(seconds=32)).status,
                QueueStatus.COMPLETED,
            )

    def test_expired_worker_cannot_finish_without_reclaim(self):
        with SQLiteTaskQueue(self.path) as queue:
            queue.enqueue("task-004", TASK, now=self.now)
            queue.claim_next("worker-a", lease_seconds=30, now=self.now)
            with self.assertRaises(QueueError):
                queue.complete("task-004", "worker-a", now=self.now + timedelta(seconds=31))

    def test_duplicate_id_and_invalid_contract_are_rejected(self):
        with SQLiteTaskQueue(self.path) as queue:
            queue.enqueue("task-005", TASK, now=self.now)
            with self.assertRaises(QueueError):
                queue.enqueue("task-005", TASK, now=self.now)
            with self.assertRaises(QueueError):
                queue.enqueue("task-006", {"task": "bad", "project": "Demo", "allowed_paths": ["../secret"]}, now=self.now)

    def test_worker_must_own_current_claim(self):
        with SQLiteTaskQueue(self.path) as queue:
            queue.enqueue("task-007", TASK, now=self.now)
            queue.claim_next("worker-a", now=self.now)
            with self.assertRaises(QueueError):
                queue.block("task-007", "worker-b", now=self.now + timedelta(seconds=1))

    def test_no_pending_task_returns_none(self):
        with SQLiteTaskQueue(self.path) as queue:
            self.assertIsNone(queue.claim_next("worker-a", now=self.now))


    def test_current_worker_can_renew_live_lease(self):
        with SQLiteTaskQueue(self.path) as queue:
            queue.enqueue("task-008", TASK, now=self.now)
            first = queue.claim_next("worker-a", lease_seconds=30, now=self.now)
            renewed = queue.renew_lease(
                "task-008", "worker-a", lease_seconds=120,
                now=self.now + timedelta(seconds=20),
            )
            self.assertEqual(renewed.worker_id, "worker-a")
            self.assertEqual(
                renewed.lease_until,
                (self.now + timedelta(seconds=140)).isoformat(),
            )
            self.assertIsNone(
                queue.claim_next("worker-b", now=self.now + timedelta(seconds=31))
            )

    def test_wrong_or_expired_worker_cannot_renew_lease(self):
        with SQLiteTaskQueue(self.path) as queue:
            queue.enqueue("task-009", TASK, now=self.now)
            queue.claim_next("worker-a", lease_seconds=30, now=self.now)
            with self.assertRaises(QueueError):
                queue.renew_lease("task-009", "worker-b", now=self.now + timedelta(seconds=1))
            with self.assertRaises(QueueError):
                queue.renew_lease("task-009", "worker-a", now=self.now + timedelta(seconds=31))


if __name__ == "__main__":
    unittest.main()
