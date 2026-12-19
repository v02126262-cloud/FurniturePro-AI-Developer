import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

from orchestrator.retry_policy import RetryPolicy
from orchestrator.task_queue import QueueStatus, SQLiteTaskQueue, QueueError


TASK = {
    "task": "Implement a bounded feature",
    "project": "AI Developer",
    "allowed_paths": ["orchestrator/feature.py", "tests/test_feature.py"],
}


class RetryQueueIntegrationTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.path = Path(self.temp.name) / "queue.sqlite"
        self.now = datetime(2026, 12, 19, 12, 0, tzinfo=timezone.utc)

    def tearDown(self):
        self.temp.cleanup()

    def test_retry_deadline_persists_and_task_is_not_claimable_early(self):
        with SQLiteTaskQueue(self.path) as queue:
            queue.enqueue("retry-persist", TASK, now=self.now)
            claim = queue.claim_next_fenced("worker-a", lease_seconds=300, now=self.now)
            decision = queue.schedule_retry(
                claim, failure_class="timeout", now=self.now,
                policy=RetryPolicy(initial_delay_seconds=30, jitter_fraction=0),
            )
            self.assertEqual(decision.action, "retry_recommended")
            task = queue.get("retry-persist")
            self.assertEqual(task.status, QueueStatus.PENDING)
            self.assertEqual(task.next_attempt_at, decision.next_attempt_at)
            self.assertIsNone(queue.claim_next("worker-b", now=self.now + timedelta(seconds=29)))
            events = queue.events_for("retry-persist")
            self.assertEqual(events[-1].event_type, "retry_scheduled")
            self.assertEqual(events[-1].new_status, "pending")
        with SQLiteTaskQueue(self.path) as reopened:
            self.assertEqual(reopened.get("retry-persist").next_attempt_at, decision.next_attempt_at)
            claimed = reopened.claim_next("worker-b", now=self.now + timedelta(seconds=30))
            self.assertEqual(claimed.task_id, "retry-persist")
            self.assertIsNone(claimed.next_attempt_at)
            self.assertEqual(claimed.lease_generation, claim.lease_generation + 1)

    def test_manual_review_failure_is_blocked_and_not_retried(self):
        with SQLiteTaskQueue(self.path) as queue:
            queue.enqueue("retry-manual", TASK, now=self.now)
            claim = queue.claim_next_fenced("worker-a", now=self.now)
            decision = queue.schedule_retry(claim, failure_class="security", now=self.now)
            self.assertEqual(decision.action, "manual_review")
            task = queue.get("retry-manual")
            self.assertEqual(task.status, QueueStatus.BLOCKED)
            self.assertIsNone(task.next_attempt_at)
            self.assertIsNone(queue.claim_next("worker-b", now=self.now + timedelta(days=1)))
            self.assertEqual(queue.events_for("retry-manual")[-1].event_type, "blocked")

    def test_attempt_limit_blocks_instead_of_creating_another_retry(self):
        with SQLiteTaskQueue(self.path) as queue:
            queue.enqueue("retry-limit", TASK, now=self.now)
            claim = queue.claim_next_fenced("worker-a", now=self.now)
            policy = RetryPolicy(max_attempts=1)
            decision = queue.schedule_retry(claim, failure_class="timeout", policy=policy, now=self.now)
            self.assertEqual(decision.action, "exhausted")
            self.assertEqual(queue.get("retry-limit").status, QueueStatus.BLOCKED)

    def test_stale_or_expired_claim_cannot_schedule_retry(self):
        with SQLiteTaskQueue(self.path) as queue:
            queue.enqueue("retry-stale", TASK, now=self.now)
            stale = queue.claim_next_fenced("worker-a", lease_seconds=30, now=self.now)
            queue.claim_next_fenced("worker-b", lease_seconds=30, now=self.now + timedelta(seconds=31))
            with self.assertRaises(QueueError):
                queue.schedule_retry(stale, failure_class="timeout", now=self.now + timedelta(seconds=32))
            current = queue.get("retry-stale")
            self.assertEqual(current.status, QueueStatus.CLAIMED)
            self.assertEqual(current.worker_id, "worker-b")

    def test_invalid_failure_class_rolls_back_without_mutation(self):
        with SQLiteTaskQueue(self.path) as queue:
            queue.enqueue("retry-invalid", TASK, now=self.now)
            claim = queue.claim_next_fenced("worker-a", now=self.now)
            with self.assertRaises(QueueError):
                queue.schedule_retry(claim, failure_class="not-classified", now=self.now)
            task = queue.get("retry-invalid")
            self.assertEqual(task.status, QueueStatus.CLAIMED)
            self.assertEqual(task.worker_id, "worker-a")
            self.assertIsNone(task.next_attempt_at)


if __name__ == "__main__":
    unittest.main()
