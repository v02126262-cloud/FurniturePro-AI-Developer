import sqlite3
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

from orchestrator.task_queue import SQLiteTaskQueue
from orchestrator.task_queue_recovery import inspect_task_queue_recovery


TASK = {
    "task": "Implement a bounded feature",
    "project": "AI Developer",
    "allowed_paths": ["orchestrator/feature.py", "tests/test_feature.py"],
}


class TaskQueueRecoveryTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.path = Path(self.temp.name) / "queue.sqlite"
        self.now = datetime(2026, 12, 19, 12, 0, tzinfo=timezone.utc)

    def tearDown(self):
        self.temp.cleanup()

    def test_classifies_pending_active_expired_and_terminal_tasks_read_only(self):
        with SQLiteTaskQueue(self.path) as queue:
            queue.enqueue("active", TASK, now=self.now)
            queue.claim_next("worker-a", now=self.now, lease_seconds=300)
            queue.enqueue("expired", TASK, now=self.now)
            queue.claim_next("worker-b", now=self.now, lease_seconds=30)
            queue.enqueue("terminal", TASK, now=self.now)
            claim = queue.claim_next("worker-c", now=self.now, lease_seconds=300)
            queue.complete(claim.task_id, "worker-c", now=self.now + timedelta(seconds=1))
            queue.enqueue("pending", TASK, now=self.now)
        report = inspect_task_queue_recovery(self.path, now=self.now + timedelta(seconds=60))
        self.assertTrue(report["ok"])
        self.assertTrue(report["read_only"])
        self.assertFalse(report["automatic_recovery"])
        by_id = {item["task_id"]: item for item in report["items"]}
        self.assertEqual(by_id["pending"]["classification"], "pending")
        self.assertEqual(by_id["active"]["classification"], "active_lease")
        self.assertEqual(by_id["expired"]["classification"], "expired_lease")
        self.assertEqual(by_id["terminal"]["classification"], "terminal")

    def test_corrupt_task_payload_fails_closed(self):
        with SQLiteTaskQueue(self.path) as queue:
            queue.enqueue("bad-task", TASK, now=self.now)
        with sqlite3.connect(self.path) as connection:
            connection.execute("UPDATE queued_tasks SET spec_json='not-json' WHERE task_id='bad-task'")
        report = inspect_task_queue_recovery(self.path, now=self.now)
        self.assertFalse(report["ok"])
        self.assertFalse(report["automatic_recovery"])
        self.assertEqual(report["items"], [])
        self.assertEqual(report["reason"], "queue_validation_failed")

    def test_row_and_result_limits_are_enforced(self):
        with SQLiteTaskQueue(self.path) as queue:
            for index in range(3):
                queue.enqueue(f"task-{index}", TASK, now=self.now)
        limited = inspect_task_queue_recovery(self.path, now=self.now, max_items=2)
        self.assertTrue(limited["ok"])
        self.assertEqual(limited["returned_count"], 2)
        self.assertTrue(limited["truncated"])
        refused = inspect_task_queue_recovery(self.path, now=self.now, max_rows=2)
        self.assertFalse(refused["ok"])
        self.assertEqual(refused["reason"], "row_limit_exceeded")

    def test_orphaned_queue_event_fails_closed(self):
        with SQLiteTaskQueue(self.path) as queue:
            queue.enqueue("known-task", TASK, now=self.now)
        with sqlite3.connect(self.path) as connection:
            connection.execute(
                "INSERT INTO queue_events(task_id,event_type,actor_id,occurred_at,"
                "previous_status,new_status,attempt,reason,lease_generation) "
                "VALUES('missing-task','enqueued','system',?,NULL,'pending',0,NULL,0)",
                (self.now.isoformat(),),
            )
        report = inspect_task_queue_recovery(self.path, now=self.now)
        self.assertFalse(report["ok"])
        self.assertIn("orphan_queue_event", {item["code"] for item in report["issues"]})

    def test_broken_event_transition_fails_closed(self):
        with SQLiteTaskQueue(self.path) as queue:
            queue.enqueue("broken-chain", TASK, now=self.now)
            queue.claim_next("worker-a", now=self.now, lease_seconds=300)
        with sqlite3.connect(self.path) as connection:
            # Deliberately disable the append-only guard only in this corruption fixture.
            connection.execute("DROP TRIGGER queue_events_no_update")
            connection.execute(
                "UPDATE queue_events SET previous_status='blocked' "
                "WHERE task_id='broken-chain' AND event_type='claimed'"
            )
        report = inspect_task_queue_recovery(self.path, now=self.now)
        self.assertFalse(report["ok"])
        self.assertIn(
            "event_chain_status",
            {item["code"] for item in report["issues"]},
        )

    def test_corrupt_attempt_counter_in_journal_fails_closed(self):
        with SQLiteTaskQueue(self.path) as queue:
            queue.enqueue("counter-chain", TASK, now=self.now)
            queue.claim_next("worker-a", now=self.now, lease_seconds=300)
        with sqlite3.connect(self.path) as connection:
            # Deliberately disable the append-only guard only in this corruption fixture.
            connection.execute("DROP TRIGGER queue_events_no_update")
            connection.execute(
                "UPDATE queue_events SET attempt=99 "
                "WHERE task_id='counter-chain' AND event_type='claimed'"
            )
        report = inspect_task_queue_recovery(self.path, now=self.now)
        self.assertFalse(report["ok"])
        self.assertIn(
            "event_chain_attempt",
            {item["code"] for item in report["issues"]},
        )

    def test_malformed_journal_counter_fails_closed_without_crashing(self):
        with SQLiteTaskQueue(self.path) as queue:
            queue.enqueue("malformed-counter", TASK, now=self.now)
        with sqlite3.connect(self.path) as connection:
            # Deliberately disable the append-only guard only in this corruption fixture.
            connection.execute("DROP TRIGGER queue_events_no_update")
            connection.execute(
                "UPDATE queue_events SET attempt='not-an-integer' "
                "WHERE task_id='malformed-counter'"
            )
        report = inspect_task_queue_recovery(self.path, now=self.now)
        self.assertFalse(report["ok"])
        self.assertIn(
            "invalid_event_counters",
            {item["code"] for item in report["issues"]},
        )

    def test_task_state_without_matching_journal_fails_closed(self):
        with SQLiteTaskQueue(self.path) as queue:
            queue.enqueue("state-mismatch", TASK, now=self.now)
        with sqlite3.connect(self.path) as connection:
            connection.execute(
                "UPDATE queued_tasks SET status='completed' WHERE task_id='state-mismatch'"
            )
        report = inspect_task_queue_recovery(self.path, now=self.now)
        self.assertFalse(report["ok"])
        self.assertIn(
            "event_chain_state_mismatch",
            {item["code"] for item in report["issues"]},
        )

    def test_task_created_at_must_match_first_journal_event(self):
        with SQLiteTaskQueue(self.path) as queue:
            queue.enqueue("created-time-mismatch", TASK, now=self.now)
        with sqlite3.connect(self.path) as connection:
            connection.execute(
                "UPDATE queued_tasks SET created_at=? WHERE task_id=?",
                ((self.now + timedelta(seconds=1)).isoformat(), "created-time-mismatch"),
            )
        report = inspect_task_queue_recovery(self.path, now=self.now)
        self.assertFalse(report["ok"])
        self.assertIn(
            "event_chain_created_at_mismatch",
            {item["code"] for item in report["issues"]},
        )

    def test_task_updated_at_must_match_latest_journal_event(self):
        with SQLiteTaskQueue(self.path) as queue:
            queue.enqueue("updated-time-mismatch", TASK, now=self.now)
            claim = queue.claim_next_fenced("worker-a", now=self.now)
            queue.complete_claim(claim, now=self.now + timedelta(seconds=2))
        with sqlite3.connect(self.path) as connection:
            connection.execute(
                "UPDATE queued_tasks SET updated_at=? WHERE task_id=?",
                ((self.now + timedelta(seconds=3)).isoformat(), "updated-time-mismatch"),
            )
        report = inspect_task_queue_recovery(self.path, now=self.now)
        self.assertFalse(report["ok"])
        self.assertIn(
            "event_chain_updated_at_mismatch",
            {item["code"] for item in report["issues"]},
        )

    def test_counts_cover_full_queue_when_items_are_truncated(self):
        with SQLiteTaskQueue(self.path) as queue:
            for index in range(3):
                queue.enqueue(f"count-task-{index}", TASK, now=self.now)
        report = inspect_task_queue_recovery(self.path, now=self.now, max_items=1)
        self.assertTrue(report["ok"])
        self.assertEqual(report["returned_count"], 1)
        self.assertTrue(report["truncated"])
        self.assertEqual(report["counts"]["pending"], 3)
        self.assertEqual(sum(report["counts"].values()), 3)

    def test_event_timestamps_must_be_monotonic(self):
        with SQLiteTaskQueue(self.path) as queue:
            queue.enqueue("time-order", TASK, now=self.now)
            queue.claim_next("worker-a", now=self.now - timedelta(seconds=1))
        report = inspect_task_queue_recovery(self.path, now=self.now)
        self.assertFalse(report["ok"])
        self.assertIn(
            "event_chain_timestamp_order",
            {item["code"] for item in report["issues"]},
        )

    def test_invalid_event_actor_fails_closed(self):
        with SQLiteTaskQueue(self.path) as queue:
            queue.enqueue("bad-actor", TASK, now=self.now)
        with sqlite3.connect(self.path) as connection:
            connection.execute("DROP TRIGGER queue_events_no_update")
            connection.execute(
                "UPDATE queue_events SET actor_id='' WHERE task_id='bad-actor'"
            )
        report = inspect_task_queue_recovery(self.path, now=self.now)
        self.assertFalse(report["ok"])
        self.assertIn(
            "invalid_event_actor",
            {item["code"] for item in report["issues"]},
        )

    def test_invalid_time_and_limits_are_rejected(self):
        with SQLiteTaskQueue(self.path):
            pass
        for kwargs in (
            {"now": datetime(2026, 12, 19)},
            {"now": self.now, "max_rows": 0},
            {"now": self.now, "max_items": 0},
        ):
            with self.assertRaises(ValueError):
                inspect_task_queue_recovery(self.path, **kwargs)


if __name__ == "__main__":
    unittest.main()
