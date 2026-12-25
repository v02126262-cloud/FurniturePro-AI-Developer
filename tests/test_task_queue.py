import sqlite3
import threading
from concurrent.futures import ThreadPoolExecutor
import tempfile
import time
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

    def test_claim_next_returns_transaction_snapshot_without_post_commit_read(self):
        with SQLiteTaskQueue(self.path) as queue:
            queue.enqueue("claim-readback", TASK, now=self.now)

            def fail_post_commit_read(_task_id):
                raise sqlite3.OperationalError("simulated post-commit read failure")

            queue.get = fail_post_commit_read
            claimed = queue.claim_next("worker-a", now=self.now)
            self.assertEqual(claimed.task_id, "claim-readback")
            self.assertEqual(claimed.status, QueueStatus.CLAIMED)
            self.assertEqual(claimed.worker_id, "worker-a")
            self.assertEqual(claimed.attempts, 1)

            queue.get = SQLiteTaskQueue.get.__get__(queue, SQLiteTaskQueue)
            persisted = queue.get("claim-readback")
            self.assertEqual(persisted.status, QueueStatus.CLAIMED)
            self.assertEqual(persisted.worker_id, "worker-a")
            self.assertEqual(
                [event.event_type for event in queue.events_for("claim-readback")],
                ["enqueued", "claimed"],
            )

    def test_claim_prefers_higher_priority_then_fifo_and_keeps_legacy_default(self):
        with SQLiteTaskQueue(self.path) as queue:
            queue.enqueue("low-old", {**TASK, "priority": -5}, now=self.now)
            queue.enqueue("normal-old", TASK, now=self.now + timedelta(seconds=1))
            queue.enqueue("high-new", {**TASK, "priority": 50}, now=self.now + timedelta(seconds=2))
            queue.enqueue("normal-new", TASK, now=self.now + timedelta(seconds=3))
            first = queue.claim_next("worker-a", now=self.now + timedelta(seconds=4))
            second = queue.claim_next("worker-b", now=self.now + timedelta(seconds=4))
            third = queue.claim_next("worker-c", now=self.now + timedelta(seconds=4))
            fourth = queue.claim_next("worker-d", now=self.now + timedelta(seconds=4))
        self.assertEqual(
            [first.task_id, second.task_id, third.task_id, fourth.task_id],
            ["high-new", "normal-old", "normal-new", "low-old"],
        )
        self.assertEqual(first.spec.priority, 50)
        self.assertEqual(second.spec.priority, 0)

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

    def test_concurrent_claimers_cannot_both_acquire_one_task(self):
        with SQLiteTaskQueue(self.path) as queue:
            queue.enqueue("race-one", TASK, now=self.now)
        barrier = threading.Barrier(2)

        def claim(worker_id):
            with SQLiteTaskQueue(self.path) as queue:
                barrier.wait(timeout=5)
                return queue.claim_next_fenced(worker_id, now=self.now)

        with ThreadPoolExecutor(max_workers=2) as pool:
            results = list(pool.map(claim, ("race-a", "race-b")))
        winners = [item for item in results if item is not None]
        self.assertEqual(len(winners), 1)
        self.assertEqual(winners[0].lease_generation, 1)
        with SQLiteTaskQueue(self.path) as queue:
            self.assertEqual(
                [event.event_type for event in queue.events_for("race-one")],
                ["enqueued", "claimed"],
            )

    def test_concurrent_heartbeat_and_finish_preserve_one_valid_terminal_state(self):
        with SQLiteTaskQueue(self.path) as queue:
            queue.enqueue("heartbeat-finish-race", TASK, now=self.now)
            claim = queue.claim_next_fenced(
                "race-worker", lease_seconds=300, now=self.now,
            )
        barrier = threading.Barrier(2)

        def renew():
            with SQLiteTaskQueue(self.path) as queue:
                barrier.wait(timeout=5)
                try:
                    return ("renewed", queue.renew_claim(
                        claim, lease_seconds=300, now=self.now + timedelta(seconds=1),
                    ))
                except QueueError:
                    return ("rejected", None)

        def finish():
            with SQLiteTaskQueue(self.path) as queue:
                barrier.wait(timeout=5)
                return queue.finish_claim(claim, now=self.now + timedelta(seconds=2))

        with ThreadPoolExecutor(max_workers=2) as pool:
            renew_future = pool.submit(renew)
            finish_future = pool.submit(finish)
            renewal = renew_future.result(timeout=10)
            completed = finish_future.result(timeout=10)

        self.assertEqual(completed.status, QueueStatus.COMPLETED)
        self.assertIn(renewal[0], ("renewed", "rejected"))
        with SQLiteTaskQueue(self.path) as queue:
            self.assertEqual(queue.get("heartbeat-finish-race").status, QueueStatus.COMPLETED)
            event_types = [event.event_type for event in queue.events_for("heartbeat-finish-race")]
            self.assertIn(event_types, (
                ["enqueued", "claimed", "completed"],
                ["enqueued", "claimed", "lease_renewed", "completed"],
            ))
            self.assertEqual(event_types.count("completed"), 1)

    def test_claim_is_reclaimed_at_exact_lease_expiry_boundary(self):
        with SQLiteTaskQueue(self.path) as queue:
            queue.enqueue("expiry-boundary", TASK, now=self.now)
            first = queue.claim_next_fenced("worker-a", lease_seconds=30, now=self.now)
            second = queue.claim_next_fenced(
                "worker-b", now=self.now + timedelta(seconds=30)
            )
            self.assertEqual(second.lease_generation, first.lease_generation + 1)
            with self.assertRaises(QueueError):
                queue.assert_claim(first, now=self.now + timedelta(seconds=30))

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

    def test_lease_generation_increments_on_claim_and_reclaim_and_is_journaled(self):
        with SQLiteTaskQueue(self.path) as queue:
            queue.enqueue("task-generation", TASK, now=self.now)
            first = queue.claim_next("worker-a", lease_seconds=30, now=self.now)
            self.assertEqual(first.lease_generation, 1)
            reclaimed = queue.claim_next("worker-b", now=self.now + timedelta(seconds=31))
            self.assertEqual(reclaimed.lease_generation, 2)
            self.assertEqual([e.lease_generation for e in queue.events_for("task-generation")], [0, 1, 2])

    def test_lease_generation_survives_requeue_and_increments_on_next_claim(self):
        with SQLiteTaskQueue(self.path) as queue:
            queue.enqueue("task-generation-requeue", TASK, now=self.now)
            first = queue.claim_next("worker-a", now=self.now)
            queue.block("task-generation-requeue", "worker-a", now=self.now + timedelta(seconds=1))
            pending = queue.requeue("task-generation-requeue", "operator", now=self.now + timedelta(seconds=2))
            self.assertEqual(pending.lease_generation, first.lease_generation)
            second = queue.claim_next("worker-b", now=self.now + timedelta(seconds=3))
            self.assertEqual(second.lease_generation, first.lease_generation + 1)

    def test_existing_queue_schema_migrates_generation_without_losing_tasks(self):
        import json
        with sqlite3.connect(self.path) as connection:
            connection.execute("""
                CREATE TABLE queued_tasks (
                    task_id TEXT PRIMARY KEY, spec_json TEXT NOT NULL, status TEXT NOT NULL,
                    created_at TEXT NOT NULL, updated_at TEXT NOT NULL, worker_id TEXT,
                    lease_until TEXT, attempts INTEGER NOT NULL DEFAULT 0
                )
            """)
            connection.execute(
                "INSERT INTO queued_tasks VALUES(?,?,?,?,?,?,?,?)",
                ("legacy-generation", json.dumps(TASK), "pending", self.now.isoformat(),
                 self.now.isoformat(), None, None, 0),
            )
        with SQLiteTaskQueue(self.path) as queue:
            self.assertEqual(queue.get("legacy-generation").lease_generation, 0)
            columns = {row["name"] for row in queue._connection.execute("PRAGMA table_info(queued_tasks)")}
            self.assertIn("lease_generation", columns)

    def test_fenced_claim_rejects_stale_generation_even_when_worker_id_is_reused(self):
        with SQLiteTaskQueue(self.path) as queue:
            queue.enqueue("same-worker", TASK, now=self.now)
            stale = queue.claim_next_fenced("worker", lease_seconds=30, now=self.now)
            queue.claim_next("other", lease_seconds=30, now=self.now + timedelta(seconds=31))
            current = queue.claim_next_fenced("worker", now=self.now + timedelta(seconds=62))
            self.assertEqual(current.lease_generation, stale.lease_generation + 2)
            with self.assertRaises(QueueError):
                queue.renew_claim(stale, now=self.now + timedelta(seconds=33))
            with self.assertRaises(QueueError):
                queue.finish_claim(stale, now=self.now + timedelta(seconds=33))
            self.assertEqual(queue.assert_claim(current, now=self.now + timedelta(seconds=63)).worker_id, "worker")
            self.assertEqual(
                queue.complete_claim(current, now=self.now + timedelta(seconds=64)).status,
                QueueStatus.COMPLETED,
            )

    def test_lease_generation_overflow_fails_closed_without_wrapping(self):
        with SQLiteTaskQueue(self.path) as queue:
            queue.enqueue("generation-overflow", TASK, now=self.now)
            queue._connection.execute(
                "UPDATE queued_tasks SET lease_generation=9223372036854775807 WHERE task_id=?",
                ("generation-overflow",),
            )
            queue._connection.commit()
            with self.assertRaises(QueueError):
                queue.claim_next("worker-a", now=self.now)
            task = queue.get("generation-overflow")
            self.assertEqual(task.lease_generation, 9223372036854775807)
            self.assertEqual(task.status, QueueStatus.PENDING)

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

    def test_claimed_task_with_missing_lease_can_be_reclaimed(self):
        with SQLiteTaskQueue(self.path) as queue:
            queue.enqueue("task-missing-lease", TASK, now=self.now)
            queue.claim_next("worker-a", lease_seconds=30, now=self.now)
            queue._connection.execute(
                "UPDATE queued_tasks SET lease_until=NULL WHERE task_id=?",
                ("task-missing-lease",),
            )
            queue._connection.commit()
            reclaimed = queue.claim_next(
                "worker-b", now=self.now + timedelta(seconds=1)
            )
            self.assertEqual(reclaimed.worker_id, "worker-b")
            self.assertEqual(reclaimed.attempts, 2)
            events = queue.events_for("task-missing-lease")
            self.assertEqual(
                [event.event_type for event in events],
                ["enqueued", "claimed", "reclaimed"],
            )

    def test_claimed_task_with_malformed_lease_can_be_reclaimed(self):
        with SQLiteTaskQueue(self.path) as queue:
            queue.enqueue("task-bad-lease", TASK, now=self.now)
            queue.claim_next("worker-a", lease_seconds=30, now=self.now)
            queue._connection.execute(
                "UPDATE queued_tasks SET lease_until='not-a-date' WHERE task_id=?",
                ("task-bad-lease",),
            )
            queue._connection.commit()
            reclaimed = queue.claim_next(
                "worker-b", now=self.now + timedelta(seconds=1)
            )
            self.assertEqual(reclaimed.worker_id, "worker-b")
            self.assertEqual(reclaimed.attempts, 2)
            self.assertEqual(
                [event.event_type for event in queue.events_for("task-bad-lease")],
                ["enqueued", "claimed", "reclaimed"],
            )


    def test_offset_lease_expiry_is_compared_as_an_instant_when_claiming(self):
        with SQLiteTaskQueue(self.path) as queue:
            queue.enqueue("offset-lease", TASK, now=self.now - timedelta(seconds=30))
            queue.claim_next("worker-a", lease_seconds=60, now=self.now - timedelta(seconds=30))
            queue._connection.execute(
                "UPDATE queued_tasks SET lease_until=? WHERE task_id=?",
                ("2026-12-18T07:01:00-05:00", "offset-lease"),
            )
            queue._connection.commit()
            self.assertIsNone(queue.claim_next("worker-b", now=self.now))

    def test_fenced_claim_accepts_offset_timestamp_that_is_still_in_the_future(self):
        with SQLiteTaskQueue(self.path) as queue:
            queue.enqueue("offset-fenced", TASK, now=self.now - timedelta(seconds=30))
            claim = queue.claim_next_fenced(
                "worker-a", lease_seconds=60, now=self.now - timedelta(seconds=30),
            )
            self.assertIsNotNone(claim)
            queue._connection.execute(
                "UPDATE queued_tasks SET lease_until=? WHERE task_id=?",
                ("2026-12-18T07:01:00-05:00", claim.task_id),
            )
            queue._connection.commit()
            self.assertEqual(queue.assert_claim(claim, now=self.now).worker_id, "worker-a")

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

    def test_assert_lease_rejects_expired_or_reclaimed_worker(self):
        with SQLiteTaskQueue(self.path) as queue:
            queue.enqueue("task-lease-check", TASK, now=self.now)
            queue.claim_next("worker-a", lease_seconds=30, now=self.now)
            self.assertEqual(
                queue.assert_lease("task-lease-check", "worker-a", now=self.now).worker_id,
                "worker-a",
            )
            with self.assertRaises(QueueError):
                queue.assert_lease(
                    "task-lease-check", "worker-a", now=self.now + timedelta(seconds=31)
                )
            queue.claim_next("worker-b", now=self.now + timedelta(seconds=31))
            with self.assertRaises(QueueError):
                queue.assert_lease(
                    "task-lease-check", "worker-a", now=self.now + timedelta(seconds=32)
                )

    def test_background_heartbeat_renews_claim_using_separate_connection(self):
        with SQLiteTaskQueue(self.path) as queue:
            queue.enqueue("task-heartbeat", TASK, now=self.now)
            live_now = datetime.now(timezone.utc)
            claimed = queue.claim_next("worker-a", lease_seconds=30, now=live_now)
            initial_lease = claimed.lease_until
            with queue.heartbeat(
                "task-heartbeat", "worker-a", lease_seconds=30, interval_seconds=0.01
            ):
                deadline = time.monotonic() + 2
                while time.monotonic() < deadline:
                    current = queue.get("task-heartbeat")
                    if current.lease_until != initial_lease:
                        break
                    time.sleep(0.01)
                self.assertNotEqual(queue.get("task-heartbeat").lease_until, initial_lease)
            self.assertIn(
                "lease_renewed",
                [event.event_type for event in queue.events_for("task-heartbeat")],
            )

    def test_wrong_or_expired_worker_cannot_renew_lease(self):
        with SQLiteTaskQueue(self.path) as queue:
            queue.enqueue("task-009", TASK, now=self.now)
            queue.claim_next("worker-a", lease_seconds=30, now=self.now)
            with self.assertRaises(QueueError):
                queue.renew_lease("task-009", "worker-b", now=self.now + timedelta(seconds=1))
            with self.assertRaises(QueueError):
                queue.renew_lease("task-009", "worker-a", now=self.now + timedelta(seconds=31))

    def test_lifecycle_journal_records_claim_renew_reclaim_and_completion(self):
        with SQLiteTaskQueue(self.path) as queue:
            queue.enqueue("task-journal", TASK, now=self.now)
            queue.claim_next("worker-a", lease_seconds=30, now=self.now)
            queue.renew_lease(
                "task-journal", "worker-a", lease_seconds=60,
                now=self.now + timedelta(seconds=10),
            )
            queue.claim_next("worker-b", now=self.now + timedelta(seconds=71))
            queue.complete("task-journal", "worker-b", now=self.now + timedelta(seconds=72))
            events = queue.events_for("task-journal")

        self.assertEqual(
            [event.event_type for event in events],
            ["enqueued", "claimed", "lease_renewed", "reclaimed", "completed"],
        )
        self.assertEqual(
            [event.actor_id for event in events],
            ["system", "worker-a", "worker-a", "worker-b", "worker-b"],
        )
        self.assertEqual([event.attempt for event in events], [0, 1, 1, 2, 2])
        self.assertEqual(events[0].previous_status, None)
        self.assertEqual(events[-1].new_status, "completed")
        self.assertEqual(sorted(event.event_id for event in events), [e.event_id for e in events])

    def test_journal_is_persistent_and_task_scoped(self):
        with SQLiteTaskQueue(self.path) as queue:
            queue.enqueue("task-a", TASK, now=self.now)
            queue.enqueue("task-b", TASK, now=self.now)
            queue.claim_next("worker-a", now=self.now)
        with SQLiteTaskQueue(self.path) as reopened:
            task_a_events = reopened.events_for("task-a")
            self.assertEqual([event.task_id for event in task_a_events], ["task-a", "task-a"])
            self.assertEqual([event.event_type for event in task_a_events], ["enqueued", "claimed"])
            self.assertEqual(len(reopened.events_for("task-b")), 1)
            self.assertEqual(reopened.events_for("missing"), ())

    def test_sqlite_triggers_prevent_journal_update_and_delete(self):
        with SQLiteTaskQueue(self.path) as queue:
            queue.enqueue("task-immutable", TASK, now=self.now)
        with sqlite3.connect(self.path) as connection:
            with self.assertRaises(sqlite3.IntegrityError):
                connection.execute(
                    "UPDATE queue_events SET actor_id='tampered' WHERE task_id='task-immutable'"
                )
            with self.assertRaises(sqlite3.IntegrityError):
                connection.execute(
                    "DELETE FROM queue_events WHERE task_id='task-immutable'"
                )
        with SQLiteTaskQueue(self.path) as reopened:
            self.assertEqual(reopened.events_for("task-immutable")[0].actor_id, "system")

    def test_task_insert_and_journal_append_are_one_transaction(self):
        with SQLiteTaskQueue(self.path) as queue:
            queue._connection.execute(
                """
                CREATE TRIGGER reject_test_event BEFORE INSERT ON queue_events
                BEGIN
                    SELECT RAISE(ABORT, 'forced journal failure');
                END
                """
            )
            with self.assertRaises(QueueError):
                queue.enqueue("task-atomic", TASK, now=self.now)
            self.assertIsNone(queue.get("task-atomic"))
            self.assertEqual(queue.events_for("task-atomic"), ())

    def test_blocked_task_can_be_requeued_by_an_audited_actor(self):
        with SQLiteTaskQueue(self.path) as queue:
            queue.enqueue("task-requeue", TASK, now=self.now)
            queue.claim_next("worker-a", now=self.now)
            queue.block(
                "task-requeue", "worker-a", now=self.now + timedelta(seconds=1),
                reason="QA evidence is incomplete",
            )
            pending = queue.requeue(
                "task-requeue", "human-operator", now=self.now + timedelta(seconds=2),
                reason="Updated task evidence is ready for another review",
            )
            self.assertEqual(pending.status, QueueStatus.PENDING)
            claimed = queue.claim_next("worker-b", now=self.now + timedelta(seconds=3))
            self.assertEqual(claimed.worker_id, "worker-b")
            self.assertEqual(
                [event.event_type for event in queue.events_for("task-requeue")],
                ["enqueued", "claimed", "blocked", "requeued", "claimed"],
            )
            self.assertEqual(queue.events_for("task-requeue")[2].reason, "QA evidence is incomplete")
            self.assertEqual(queue.events_for("task-requeue")[3].actor_id, "human-operator")
            self.assertEqual(
                queue.events_for("task-requeue")[3].reason,
                "Updated task evidence is ready for another review",
            )

    def test_only_blocked_tasks_can_be_requeued(self):
        with SQLiteTaskQueue(self.path) as queue:
            queue.enqueue("task-not-blocked", TASK, now=self.now)
            with self.assertRaises(QueueError):
                queue.requeue("task-not-blocked", "operator", now=self.now)

    def test_legacy_queue_event_schema_migrates_without_losing_history(self):
        with sqlite3.connect(self.path) as connection:
            connection.execute(
                """
                CREATE TABLE queue_events (
                    event_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    task_id TEXT NOT NULL,
                    event_type TEXT NOT NULL CHECK(event_type IN
                        ('enqueued','claimed','reclaimed','lease_renewed','completed','blocked')),
                    actor_id TEXT NOT NULL,
                    occurred_at TEXT NOT NULL,
                    previous_status TEXT,
                    new_status TEXT NOT NULL,
                    attempt INTEGER NOT NULL CHECK(attempt >= 0)
                )
                """
            )
            connection.execute(
                "INSERT INTO queue_events(task_id,event_type,actor_id,occurred_at,previous_status,new_status,attempt) "
                "VALUES('legacy-task','enqueued','system',? ,NULL,'pending',0)",
                (self.now.isoformat(),),
            )
        with SQLiteTaskQueue(self.path) as queue:
            events = queue.events_for("legacy-task")
            self.assertEqual(len(events), 1)
            self.assertEqual(events[0].event_type, "enqueued")
            queue._connection.execute(
                "INSERT INTO queue_events(task_id,event_type,actor_id,occurred_at,previous_status,new_status,attempt) "
                "VALUES('legacy-task','requeued','operator',?,'blocked','pending',0)",
                ((self.now + timedelta(seconds=1)).isoformat(),),
            )
            self.assertEqual(queue.events_for("legacy-task")[-1].event_type, "requeued")

    def test_event_journal_adds_reason_column_without_rebuilding_current_schema(self):
        with sqlite3.connect(self.path) as connection:
            connection.execute(
                """
                CREATE TABLE queue_events (
                    event_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    task_id TEXT NOT NULL,
                    event_type TEXT NOT NULL CHECK(event_type IN
                        ('enqueued','claimed','reclaimed','lease_renewed','completed','blocked','requeued')),
                    actor_id TEXT NOT NULL,
                    occurred_at TEXT NOT NULL,
                    previous_status TEXT,
                    new_status TEXT NOT NULL,
                    attempt INTEGER NOT NULL CHECK(attempt >= 0)
                )
                """
            )
            connection.execute(
                "INSERT INTO queue_events(task_id,event_type,actor_id,occurred_at,previous_status,new_status,attempt) "
                "VALUES('reason-task','enqueued','system',?,NULL,'pending',0)",
                (self.now.isoformat(),),
            )
        with SQLiteTaskQueue(self.path) as queue:
            self.assertIsNone(queue.events_for("reason-task")[0].reason)
            columns = {
                row["name"] for row in queue._connection.execute("PRAGMA table_info(queue_events)")
            }
            self.assertIn("reason", columns)


    def test_finish_claim_returns_transaction_snapshot_without_post_commit_read(self):
        with SQLiteTaskQueue(self.path) as queue:
            queue.enqueue("terminal-readback", TASK, now=self.now)
            claim = queue.claim_next_fenced("worker-a", now=self.now)

            def fail_post_commit_read(_task_id):
                raise sqlite3.OperationalError("simulated post-commit read failure")

            # A terminal transition must return its transaction-local row and
            # must not depend on a second read after the durable commit.
            queue.get = fail_post_commit_read
            completed = queue.finish_claim(claim, now=self.now + timedelta(seconds=1))
            self.assertEqual(completed.status, QueueStatus.COMPLETED)
            self.assertIsNone(completed.worker_id)

            queue.get = SQLiteTaskQueue.get.__get__(queue, SQLiteTaskQueue)
            persisted = queue.get("terminal-readback")
            self.assertEqual(persisted.status, QueueStatus.COMPLETED)
            self.assertEqual(
                [event.event_type for event in queue.events_for("terminal-readback")],
                ["enqueued", "claimed", "completed"],
            )

    def test_enqueue_returns_transaction_snapshot_without_post_commit_read(self):
        with SQLiteTaskQueue(self.path) as queue:
            def fail(_task_id): raise sqlite3.OperationalError("simulated post-commit read failure")
            queue.get = fail
            result = queue.enqueue("enqueue-readback", TASK, now=self.now)
            self.assertEqual(result.status, QueueStatus.PENDING)
            queue.get = SQLiteTaskQueue.get.__get__(queue, SQLiteTaskQueue)
            self.assertEqual(queue.get("enqueue-readback").status, QueueStatus.PENDING)
            self.assertEqual([e.event_type for e in queue.events_for("enqueue-readback")], ["enqueued"])

    def test_legacy_renew_lease_returns_transaction_snapshot_without_post_commit_read(self):
        with SQLiteTaskQueue(self.path) as queue:
            queue.enqueue("renew-readback", TASK, now=self.now)
            queue.claim_next("worker-a", now=self.now)
            def fail(_task_id): raise sqlite3.OperationalError("simulated post-commit read failure")
            queue.get = fail
            result = queue.renew_lease("renew-readback", "worker-a", now=self.now + timedelta(seconds=1))
            self.assertEqual(result.status, QueueStatus.CLAIMED)
            queue.get = SQLiteTaskQueue.get.__get__(queue, SQLiteTaskQueue)
            self.assertEqual(queue.get("renew-readback").status, QueueStatus.CLAIMED)
            self.assertEqual(queue.events_for("renew-readback")[-1].event_type, "lease_renewed")

    def test_legacy_finish_returns_transaction_snapshot_without_post_commit_read(self):
        with SQLiteTaskQueue(self.path) as queue:
            queue.enqueue("finish-readback", TASK, now=self.now)
            queue.claim_next("worker-a", now=self.now)
            def fail(_task_id): raise sqlite3.OperationalError("simulated post-commit read failure")
            queue.get = fail
            result = queue.complete("finish-readback", "worker-a", now=self.now + timedelta(seconds=1))
            self.assertEqual(result.status, QueueStatus.COMPLETED)
            queue.get = SQLiteTaskQueue.get.__get__(queue, SQLiteTaskQueue)
            self.assertEqual(queue.get("finish-readback").status, QueueStatus.COMPLETED)
            self.assertEqual(queue.events_for("finish-readback")[-1].event_type, "completed")

    def test_requeue_returns_transaction_snapshot_without_post_commit_read(self):
        with SQLiteTaskQueue(self.path) as queue:
            queue.enqueue("requeue-readback", TASK, now=self.now)
            queue.claim_next("worker-a", now=self.now)
            queue.block("requeue-readback", "worker-a", now=self.now + timedelta(seconds=1))
            def fail(_task_id): raise sqlite3.OperationalError("simulated post-commit read failure")
            queue.get = fail
            result = queue.requeue("requeue-readback", "operator", now=self.now + timedelta(seconds=2))
            self.assertEqual(result.status, QueueStatus.PENDING)
            self.assertIsNone(result.worker_id)
            queue.get = SQLiteTaskQueue.get.__get__(queue, SQLiteTaskQueue)
            self.assertEqual(queue.get("requeue-readback").status, QueueStatus.PENDING)
            self.assertEqual(queue.events_for("requeue-readback")[-1].event_type, "requeued")
    def test_shared_fenced_queue_behavior_contract(self):
        from storage_contracts import assert_fenced_queue_contract
        with SQLiteTaskQueue(self.path) as queue:
            assert_fenced_queue_contract(self, queue, now=self.now)


if __name__ == "__main__":
    unittest.main()
