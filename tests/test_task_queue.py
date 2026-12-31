import multiprocessing
import sqlite3
import threading
from concurrent.futures import ThreadPoolExecutor
import subprocess
import sys
import tempfile
import textwrap
import time
import unittest
from unittest.mock import patch
from datetime import datetime, timedelta, timezone
from pathlib import Path

from orchestrator.providers import ProviderFailure
from orchestrator.task_queue import LeaseHeartbeat, QueueError, QueueStatus, SQLiteTaskQueue


TASK = {
    "task": "Implement a bounded feature",
    "project": "AI Developer",
    "allowed_paths": ["orchestrator/feature.py", "tests/test_feature.py"],
}



def _claim_old_generation_process(db_path, registration, start_event, results):
    from orchestrator.worker_fleet import WorkerRegistration
    queue = SQLiteTaskQueue(db_path)
    try:
        if not start_event.wait(10):
            results.put(("timeout", None))
            return
        try:
            claim = queue.claim_next_fenced(
                registration.worker_id,
                worker_registration=registration,
                worker_stale_after_seconds=30,
            )
            results.put(("claimed" if claim else "empty", claim.lease_generation if claim else None))
        except QueueError:
            results.put(("fenced", None))
    finally:
        queue.close()


def _replace_worker_process(db_path, start_event, results):
    from orchestrator.worker_fleet import SQLiteWorkerFleet
    fleet = SQLiteWorkerFleet(db_path, stale_after_seconds=30)
    try:
        if not start_event.wait(10):
            results.put(("timeout", None))
            return
        registration = fleet.register("worker-queue-race")
        results.put(("registered", registration.generation))
    finally:
        fleet.close()


class SQLiteTaskQueueTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.path = Path(self.temp.name) / "queue.sqlite"
        self.now = datetime(2026, 12, 18, 12, 0, tzinfo=timezone.utc)

    def tearDown(self):
        self.temp.cleanup()

    def test_abrupt_process_exit_rolls_back_claim_and_queue_event(self):
        with SQLiteTaskQueue(self.path) as queue:
            queue.enqueue("crash-claim", TASK, now=self.now)

        script = textwrap.dedent(
            """
            import os
            import sys
            from datetime import datetime, timezone

            from orchestrator.task_queue import SQLiteTaskQueue

            queue = SQLiteTaskQueue(sys.argv[1])
            def crash_before_event(*args, **kwargs):
                os._exit(24)
            queue._append_event = crash_before_event
            queue.claim_next(
                "worker-crash",
                now=datetime(2026, 12, 18, 12, 1, tzinfo=timezone.utc),
            )
            """
        )
        completed = subprocess.run(
            [sys.executable, "-c", script, str(self.path)],
            cwd=Path(__file__).resolve().parents[1],
            capture_output=True,
            text=True,
            timeout=15,
        )

        self.assertEqual(completed.returncode, 24, completed.stderr)
        with SQLiteTaskQueue(self.path) as reopened:
            task = reopened.get("crash-claim")
            self.assertEqual(task.status, QueueStatus.PENDING)
            self.assertIsNone(task.worker_id)
            self.assertIsNone(task.lease_until)
            self.assertEqual(task.attempts, 0)
            self.assertEqual(task.lease_generation, 0)
            self.assertEqual(
                [event.event_type for event in reopened.events_for("crash-claim")],
                ["enqueued"],
            )
            self.assertEqual(
                reopened._connection.execute("PRAGMA integrity_check").fetchone()[0],
                "ok",
            )


    def test_worker_process_death_before_dispatch_allows_fenced_lease_reclaim(self):
        from orchestrator.worker_fleet import SQLiteWorkerFleet

        worker_id = "worker-pre-dispatch-crash"
        task_id = "lease-reclaim-before-dispatch"
        with SQLiteTaskQueue(self.path) as queue:
            queue.enqueue(task_id, TASK, now=self.now)

        script = textwrap.dedent(
            """
            import os
            import sys
            from datetime import datetime, timezone
            from orchestrator.task_queue import SQLiteTaskQueue
            from orchestrator.worker_fleet import SQLiteWorkerFleet

            db_path, worker_id, task_id = sys.argv[1:]
            now = datetime.now(timezone.utc)
            fleet = SQLiteWorkerFleet(db_path, stale_after_seconds=30)
            queue = SQLiteTaskQueue(db_path)
            registration = fleet.register(worker_id, now=now)
            claim = queue.claim_next_fenced(
                worker_id,
                lease_seconds=30,
                now=now,
                worker_registration=registration,
                worker_stale_after_seconds=30,
            )
            assert claim is not None and claim.task_id == task_id
            # Simulate abrupt process death after claim but before provider dispatch.
            os._exit(26)
            """
        )
        completed = subprocess.run(
            [sys.executable, "-c", script, str(self.path), worker_id, task_id],
            cwd=Path(__file__).resolve().parents[1],
            capture_output=True,
            text=True,
            timeout=15,
        )
        self.assertEqual(completed.returncode, 26, completed.stderr)

        future = datetime.now(timezone.utc) + timedelta(days=1)
        fleet = SQLiteWorkerFleet(self.path, stale_after_seconds=30)
        queue = SQLiteTaskQueue(self.path)
        try:
            self.assertEqual(fleet.mark_stale(now=future), 1)
            replacement = fleet.register(worker_id, now=future)
            reclaimed = queue.claim_next_fenced(
                worker_id,
                lease_seconds=30,
                now=future,
                worker_registration=replacement,
                worker_stale_after_seconds=30,
            )
            self.assertIsNotNone(reclaimed)
            self.assertEqual(reclaimed.task_id, task_id)
            self.assertEqual(reclaimed.worker_id, worker_id)
            self.assertEqual(reclaimed.lease_generation, 2)
            self.assertEqual(queue.get(task_id).attempts, 2)
            self.assertEqual(
                [event.event_type for event in queue.events_for(task_id)],
                ["enqueued", "claimed", "reclaimed"],
            )
            self.assertEqual(queue.assert_claim(reclaimed, now=future).lease_generation, 2)
        finally:
            queue.close()
            fleet.close()


    def test_old_generation_cannot_claim_during_cross_process_registration_race(self):
        from orchestrator.worker_fleet import SQLiteWorkerFleet, WorkerRegistration

        stale_time = datetime.now(timezone.utc) - timedelta(seconds=60)
        with SQLiteTaskQueue(self.path) as queue:
            queue.enqueue("process-generation-race", TASK)
        fleet = SQLiteWorkerFleet(self.path, stale_after_seconds=30)
        try:
            old = fleet.register("worker-queue-race", now=stale_time)
        finally:
            fleet.close()

        context = multiprocessing.get_context("spawn")
        start_event = context.Event()
        results = context.Queue()
        old_claim = context.Process(
            target=_claim_old_generation_process,
            args=(str(self.path), old, start_event, results),
        )
        replacement = context.Process(
            target=_replace_worker_process,
            args=(str(self.path), start_event, results),
        )
        old_claim.start()
        replacement.start()
        start_event.set()
        outcomes = [results.get(timeout=15) for _ in range(2)]
        for process in (old_claim, replacement):
            process.join(timeout=15)
            self.assertEqual(process.exitcode, 0)
        self.assertIn(("fenced", None), outcomes)
        self.assertIn(("registered", 2), outcomes)
        with SQLiteTaskQueue(self.path) as queue:
            task = queue.get("process-generation-race")
            self.assertEqual(task.status, QueueStatus.PENDING)
            self.assertEqual(task.lease_generation, 0)
            self.assertEqual(
                [event.event_type for event in queue.events_for("process-generation-race")],
                ["enqueued"],
            )


    def test_stale_worker_generation_cannot_renew_or_complete_same_lease(self):
        from orchestrator.worker_fleet import SQLiteWorkerFleet

        fleet = SQLiteWorkerFleet(self.path, stale_after_seconds=30)
        queue = SQLiteTaskQueue(self.path)
        try:
            old = fleet.register("same-worker")
            queue.enqueue("same-worker-task", TASK)
            claim = queue.claim_next_fenced(
                "same-worker", worker_registration=old,
                worker_stale_after_seconds=30,
            )
            stale_stamp = (datetime.now(timezone.utc) - timedelta(seconds=60)).isoformat()
            fleet._connection.execute(
                "UPDATE worker_presence SET last_seen_at=? WHERE worker_id=?",
                (stale_stamp, "same-worker"),
            )
            fleet._connection.commit()
            replacement = fleet.register("same-worker")
            self.assertEqual(replacement.generation, old.generation + 1)

            with self.assertRaisesRegex(QueueError, "superseded or stale"):
                queue.renew_claim(
                    claim, worker_registration=old,
                    worker_stale_after_seconds=30,
                )
            with self.assertRaisesRegex(QueueError, "superseded or stale"):
                queue.complete_claim(
                    claim, worker_registration=old,
                    worker_stale_after_seconds=30,
                )
            self.assertEqual(queue.get("same-worker-task").status, QueueStatus.CLAIMED)
            self.assertNotIn(
                "completed",
                [event.event_type for event in queue.events_for("same-worker-task")],
            )
        finally:
            queue.close()
            fleet.close()

    def test_background_lease_heartbeat_stops_after_worker_generation_takeover(self):
        from orchestrator.worker_fleet import SQLiteWorkerFleet

        fleet = SQLiteWorkerFleet(self.path, stale_after_seconds=30)
        queue = SQLiteTaskQueue(self.path)
        heartbeat = None
        try:
            old = fleet.register("heartbeat-worker")
            queue.enqueue("heartbeat-generation-task", TASK)
            claim = queue.claim_next_fenced(
                "heartbeat-worker", worker_registration=old,
                worker_stale_after_seconds=30,
            )
            heartbeat = LeaseHeartbeat(
                str(self.path), claim, lease_seconds=60, interval_seconds=0.05,
                worker_registration=old, worker_stale_after_seconds=30,
            ).start()
            deadline = time.monotonic() + 5.0
            before_takeover = 0
            while time.monotonic() < deadline:
                before_takeover = len([
                    event for event in queue.events_for("heartbeat-generation-task")
                    if event.event_type == "lease_renewed"
                ])
                if before_takeover >= 1:
                    break
                time.sleep(0.01)
            self.assertGreaterEqual(before_takeover, 1)

            stale_stamp = (datetime.now(timezone.utc) - timedelta(seconds=60)).isoformat()
            fleet._connection.execute(
                "UPDATE worker_presence SET last_seen_at=? WHERE worker_id=?",
                (stale_stamp, "heartbeat-worker"),
            )
            fleet._connection.commit()
            replacement = fleet.register("heartbeat-worker")
            self.assertEqual(replacement.generation, old.generation + 1)
            deadline = time.monotonic() + 5.0
            while time.monotonic() < deadline:
                try:
                    heartbeat.require_live()
                except QueueError:
                    break
                time.sleep(0.01)
            else:
                self.fail("old-generation lease heartbeat did not stop after takeover")
            after_takeover = len([
                event for event in queue.events_for("heartbeat-generation-task")
                if event.event_type == "lease_renewed"
            ])
            self.assertEqual(after_takeover, before_takeover)
        finally:
            if heartbeat is not None:
                try:
                    heartbeat.stop()
                except QueueError:
                    pass
            queue.close()
            fleet.close()

    def test_lease_heartbeat_queue_close_failure_is_reported_on_stop(self):
        closed = threading.Event()

        class CloseFailingQueue:
            def __init__(self, db_path):
                pass

            def close(self):
                closed.set()
                raise sqlite3.OperationalError("close failed")

        heartbeat = LeaseHeartbeat(
            str(self.path), "cleanup-task", "worker-cleanup",
            lease_seconds=30, interval_seconds=0.01,
        )
        with patch("orchestrator.task_queue.SQLiteTaskQueue", CloseFailingQueue):
            heartbeat.start()
            self.assertTrue(heartbeat._ready.is_set())
            with self.assertRaisesRegex(QueueError, "heartbeat failed"):
                heartbeat.stop()

        self.assertTrue(closed.is_set())
        self.assertFalse(heartbeat._thread.is_alive())
        self.assertTrue(heartbeat._lost.is_set())
        self.assertIn("cleanup failed", str(heartbeat._error))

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

    def test_expired_claim_cannot_race_reclaim_with_heartbeat_renewal(self):
        with SQLiteTaskQueue(self.path) as queue:
            queue.enqueue("expiry-renew-race", TASK, now=self.now)
            original = queue.claim_next_fenced(
                "worker-a", lease_seconds=30, now=self.now
            )

        barrier = threading.Barrier(2)
        renewal_errors = []

        def renew_expired_claim():
            with SQLiteTaskQueue(self.path) as queue:
                barrier.wait(timeout=5)
                try:
                    queue.renew_claim(
                        original, lease_seconds=30,
                        now=self.now + timedelta(seconds=30),
                    )
                except QueueError as exc:
                    renewal_errors.append(exc)

        def reclaim_expired_claim():
            with SQLiteTaskQueue(self.path) as queue:
                barrier.wait(timeout=5)
                return queue.claim_next_fenced(
                    "worker-b", lease_seconds=30,
                    now=self.now + timedelta(seconds=30),
                )

        with ThreadPoolExecutor(max_workers=2) as pool:
            renewal = pool.submit(renew_expired_claim)
            reclaimed = pool.submit(reclaim_expired_claim).result(timeout=10)
            renewal.result(timeout=10)

        self.assertEqual(len(renewal_errors), 1)
        self.assertIsNotNone(reclaimed)
        self.assertEqual(reclaimed.worker_id, "worker-b")
        self.assertEqual(reclaimed.lease_generation, original.lease_generation + 1)
        with SQLiteTaskQueue(self.path) as queue:
            self.assertEqual(
                queue.assert_claim(reclaimed, now=self.now + timedelta(seconds=30)).worker_id,
                "worker-b",
            )
            with self.assertRaises(QueueError):
                queue.renew_claim(original)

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

    def test_heartbeat_shutdown_does_not_mask_active_exception(self):
        with SQLiteTaskQueue(self.path) as queue:
            queue.enqueue("task-heartbeat-error", TASK, now=datetime.now(timezone.utc))
            heartbeat = queue.heartbeat(
                "task-heartbeat-error", "worker-a", lease_seconds=30,
                interval_seconds=10,
            )
            with self.assertRaisesRegex(RuntimeError, "provider failure"):
                with heartbeat:
                    heartbeat._lost.set()
                    raise RuntimeError("provider failure")

    def test_heartbeat_shutdown_failure_is_reported_without_body_error(self):
        with SQLiteTaskQueue(self.path) as queue:
            queue.enqueue("task-heartbeat-stop", TASK, now=datetime.now(timezone.utc))
            heartbeat = queue.heartbeat(
                "task-heartbeat-stop", "worker-a", lease_seconds=30,
                interval_seconds=10,
            )
            with self.assertRaises(QueueError):
                with heartbeat:
                    heartbeat._lost.set()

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

    def test_claim_waits_for_inflight_lease_renewal_before_reclaiming(self):
        with SQLiteTaskQueue(self.path) as queue:
            queue.enqueue("task-lock-renewal", TASK, now=self.now)
            first = queue.claim_next("worker-a", lease_seconds=30, now=self.now)

        # Hold SQLite's writer lock while a separate connection commits a renewal.
        # The contender's clock is beyond the old expiry but before the new expiry.
        lock_connection = sqlite3.connect(self.path, timeout=5, isolation_level=None)
        started = threading.Event()
        completed = threading.Event()
        result = {}

        try:
            lock_connection.execute("BEGIN IMMEDIATE")
            renewed_until = (self.now + timedelta(seconds=120)).isoformat()
            lock_connection.execute(
                "UPDATE queued_tasks SET lease_until=?,updated_at=? WHERE task_id=?",
                (renewed_until, (self.now + timedelta(seconds=90)).isoformat(), first.task_id),
            )

            def reclaim():
                try:
                    with SQLiteTaskQueue(self.path) as contender:
                        started.set()
                        result["claim"] = contender.claim_next(
                            "worker-b", lease_seconds=30,
                            now=self.now + timedelta(seconds=31),
                        )
                except Exception as exc:
                    result["error"] = exc
                finally:
                    completed.set()

            thread = threading.Thread(target=reclaim, daemon=True)
            thread.start()
            self.assertTrue(started.wait(2), "reclaim contender did not start")
            self.assertFalse(
                completed.wait(0.1),
                "reclaim bypassed the active SQLite writer transaction",
            )
            lock_connection.commit()
            self.assertTrue(completed.wait(5), "reclaim did not resume after writer commit")
            thread.join(timeout=1)
            self.assertFalse(thread.is_alive())
            self.assertNotIn("error", result)
            self.assertIsNone(result.get("claim"))

            with SQLiteTaskQueue(self.path) as verify:
                current = verify.get(first.task_id)
                self.assertEqual(current.worker_id, "worker-a")
                self.assertEqual(current.lease_generation, 1)
                self.assertEqual(current.lease_until, renewed_until)
                self.assertEqual(
                    [event.event_type for event in verify.events_for(first.task_id)],
                    ["enqueued", "claimed"],
                )
        finally:
            if lock_connection.in_transaction:
                lock_connection.rollback()
            lock_connection.close()

    def test_busy_timeout_failure_rolls_back_claim_without_partial_journal(self):
        with SQLiteTaskQueue(self.path) as queue:
            queue.enqueue("task-lock-timeout", TASK, now=self.now)
            queue._connection.execute("PRAGMA busy_timeout=25")
            blocker = sqlite3.connect(self.path, timeout=5, isolation_level=None)
            try:
                blocker.execute("BEGIN IMMEDIATE")
                with self.assertRaises(QueueError):
                    queue.claim_next("worker-a", lease_seconds=30, now=self.now)
                current = queue.get("task-lock-timeout")
                self.assertEqual(current.status, QueueStatus.PENDING)
                self.assertIsNone(current.worker_id)
                self.assertEqual(current.attempts, 0)
                self.assertEqual(current.lease_generation, 0)
                self.assertEqual(
                    [event.event_type for event in queue.events_for("task-lock-timeout")],
                    ["enqueued"],
                )
            finally:
                if blocker.in_transaction:
                    blocker.rollback()
                blocker.close()


    def test_stale_worker_cannot_block_or_complete_reclaimed_generation(self):
        with SQLiteTaskQueue(self.path) as queue:
            queue.enqueue("stale-finish-race", TASK, now=self.now)
            original = queue.claim_next_fenced(
                "worker-old", lease_seconds=30, now=self.now
            )
            replacement = queue.claim_next_fenced(
                "worker-new", lease_seconds=30,
                now=self.now + timedelta(seconds=31),
            )

            self.assertEqual(replacement.lease_generation, original.lease_generation + 1)
            with self.assertRaisesRegex(QueueError, "superseded"):
                queue.block_claim(
                    original, reason="late stale-worker failure",
                    now=self.now + timedelta(seconds=32),
                )
            with self.assertRaisesRegex(QueueError, "superseded"):
                queue.complete_claim(
                    original, now=self.now + timedelta(seconds=32)
                )

            current = queue.assert_claim(
                replacement, now=self.now + timedelta(seconds=32)
            )
            self.assertEqual(current.worker_id, "worker-new")
            self.assertEqual(current.status, QueueStatus.CLAIMED)
            self.assertEqual(current.lease_generation, replacement.lease_generation)
            events = queue.events_for("stale-finish-race")
            self.assertEqual(
                [event.event_type for event in events],
                ["enqueued", "claimed", "reclaimed"],
            )
            self.assertEqual(events[-1].actor_id, "worker-new")


    def test_stale_worker_cannot_schedule_retry_for_reclaimed_generation(self):
        with SQLiteTaskQueue(self.path) as queue:
            queue.enqueue("stale-retry-race", TASK, now=self.now)
            original = queue.claim_next_fenced(
                "worker-old", lease_seconds=30, now=self.now
            )
            replacement = queue.claim_next_fenced(
                "worker-new", lease_seconds=30,
                now=self.now + timedelta(seconds=31),
            )

            with self.assertRaisesRegex(QueueError, "superseded"):
                queue.schedule_retry(
                    original, failure_class="unknown",
                    now=self.now + timedelta(seconds=32),
                )

            current = queue.assert_claim(
                replacement, now=self.now + timedelta(seconds=32)
            )
            self.assertEqual(current.worker_id, "worker-new")
            self.assertEqual(current.status, QueueStatus.CLAIMED)
            self.assertEqual(current.lease_generation, replacement.lease_generation)
            self.assertEqual(
                [event.event_type for event in queue.events_for("stale-retry-race")],
                ["enqueued", "claimed", "reclaimed"],
            )


    def test_stale_worker_provider_failure_cannot_schedule_retry_after_reclaim(self):
        failure = ProviderFailure(
            "rate limited", failure_class="rate_limited",
            request_outcome="rejected", safe_to_retry=True,
            retry_after_seconds=45,
        )
        with SQLiteTaskQueue(self.path) as queue:
            queue.enqueue("stale-provider-failure-race", TASK, now=self.now)
            original = queue.claim_next_fenced(
                "worker-old", lease_seconds=30, now=self.now
            )
            replacement = queue.claim_next_fenced(
                "worker-new", lease_seconds=30,
                now=self.now + timedelta(seconds=31),
            )

            with self.assertRaisesRegex(QueueError, "superseded"):
                queue.schedule_provider_failure(
                    original, failure,
                    now=self.now + timedelta(seconds=32),
                )

            current = queue.assert_claim(
                replacement, now=self.now + timedelta(seconds=32)
            )
            self.assertEqual(current.worker_id, "worker-new")
            self.assertEqual(current.status, QueueStatus.CLAIMED)
            self.assertEqual(current.lease_generation, replacement.lease_generation)
            self.assertIsNone(current.next_attempt_at)
            self.assertEqual(
                [event.event_type for event in queue.events_for("stale-provider-failure-race")],
                ["enqueued", "claimed", "reclaimed"],
            )


    def test_stale_worker_heartbeat_cannot_renew_reclaimed_lease(self):
        with SQLiteTaskQueue(self.path) as queue:
            queue.enqueue("stale-heartbeat-reclaim", TASK, now=self.now)
            original = queue.claim_next_fenced(
                "worker-old", lease_seconds=30, now=self.now
            )
            replacement = queue.claim_next_fenced(
                "worker-new", lease_seconds=60,
                now=self.now + timedelta(seconds=31),
            )

            with self.assertRaisesRegex(QueueError, "superseded"):
                queue.renew_claim(
                    original, lease_seconds=120,
                    now=self.now + timedelta(seconds=32),
                )

            current = queue.assert_claim(
                replacement, now=self.now + timedelta(seconds=32)
            )
            self.assertEqual(current.worker_id, "worker-new")
            self.assertEqual(current.status, QueueStatus.CLAIMED)
            self.assertEqual(current.lease_generation, replacement.lease_generation)
            self.assertEqual(current.lease_until, replacement.lease_until)
            self.assertEqual(
                [event.event_type for event in queue.events_for("stale-heartbeat-reclaim")],
                ["enqueued", "claimed", "reclaimed"],
            )


    def test_concurrent_reclaim_commits_before_stale_heartbeat_renewal(self):
        with SQLiteTaskQueue(self.path) as queue:
            queue.enqueue("concurrent-heartbeat-reclaim", TASK, now=self.now)
            original = queue.claim_next_fenced(
                "worker-old", lease_seconds=30, now=self.now
            )

        reclaim_updated = threading.Event()
        allow_reclaim_commit = threading.Event()
        heartbeat_started = threading.Event()
        heartbeat_finished = threading.Event()
        results = {}

        def reclaim():
            try:
                with SQLiteTaskQueue(self.path) as contender:
                    append_event = contender._append_event

                    def pause_after_reclaim(*args, **kwargs):
                        append_event(*args, **kwargs)
                        if args[1] == "reclaimed":
                            reclaim_updated.set()
                            if not allow_reclaim_commit.wait(5):
                                raise RuntimeError("reclaim commit gate timed out")

                    contender._append_event = pause_after_reclaim
                    results["replacement"] = contender.claim_next_fenced(
                        "worker-new", lease_seconds=60,
                        now=self.now + timedelta(seconds=31),
                    )
            except Exception as exc:
                results["reclaim_error"] = exc

        def renew_stale_claim():
            try:
                with SQLiteTaskQueue(self.path) as heartbeat_queue:
                    heartbeat_started.set()
                    results["renewal"] = heartbeat_queue.renew_claim(
                        original, lease_seconds=120,
                        now=self.now + timedelta(seconds=32),
                    )
            except Exception as exc:
                results["renewal_error"] = exc
            finally:
                heartbeat_finished.set()

        reclaim_thread = threading.Thread(target=reclaim, daemon=True)
        heartbeat_thread = threading.Thread(target=renew_stale_claim, daemon=True)
        reclaim_thread.start()
        self.assertTrue(
            reclaim_updated.wait(5),
            "reclaim did not reach its in-transaction update",
        )
        heartbeat_thread.start()
        self.assertTrue(heartbeat_started.wait(2), "heartbeat contender did not start")
        self.assertFalse(
            heartbeat_finished.wait(0.1),
            "stale heartbeat bypassed the reclaim transaction's writer lock",
        )

        allow_reclaim_commit.set()
        reclaim_thread.join(timeout=5)
        heartbeat_thread.join(timeout=5)
        self.assertFalse(reclaim_thread.is_alive(), "reclaim thread did not finish")
        self.assertFalse(heartbeat_thread.is_alive(), "heartbeat thread did not finish")
        self.assertNotIn("reclaim_error", results)
        self.assertIsInstance(results.get("renewal_error"), QueueError)
        self.assertRegex(str(results["renewal_error"]), "superseded")

        replacement = results["replacement"]
        with SQLiteTaskQueue(self.path) as verify:
            current = verify.assert_claim(
                replacement, now=self.now + timedelta(seconds=32)
            )
            self.assertEqual(current.worker_id, "worker-new")
            self.assertEqual(current.status, QueueStatus.CLAIMED)
            self.assertEqual(current.lease_generation, original.lease_generation + 1)
            self.assertEqual(current.lease_until, replacement.lease_until)
            self.assertEqual(
                [event.event_type for event in verify.events_for("concurrent-heartbeat-reclaim")],
                ["enqueued", "claimed", "reclaimed"],
            )


    def test_inflight_fenced_heartbeat_renewal_prevents_stale_expiry_reclaim(self):
        with SQLiteTaskQueue(self.path) as queue:
            queue.enqueue("renewal-wins-reclaim-race", TASK, now=self.now)
            original = queue.claim_next_fenced(
                "worker-old", lease_seconds=30, now=self.now
            )

        renewal_updated = threading.Event()
        allow_renewal_commit = threading.Event()
        reclaim_started = threading.Event()
        reclaim_finished = threading.Event()
        results = {}

        def renew_live_claim():
            try:
                with SQLiteTaskQueue(self.path) as heartbeat_queue:
                    append_event = heartbeat_queue._append_event

                    def pause_after_renewal(*args, **kwargs):
                        append_event(*args, **kwargs)
                        if args[1] == "lease_renewed":
                            renewal_updated.set()
                            if not allow_renewal_commit.wait(5):
                                raise RuntimeError("renewal commit gate timed out")

                    heartbeat_queue._append_event = pause_after_renewal
                    results["renewed"] = heartbeat_queue.renew_claim(
                        original, lease_seconds=120,
                        now=self.now + timedelta(seconds=20),
                    )
            except Exception as exc:
                results["renewal_error"] = exc

        def reclaim_expired_snapshot():
            try:
                with SQLiteTaskQueue(self.path) as contender:
                    reclaim_started.set()
                    results["reclaimed"] = contender.claim_next_fenced(
                        "worker-new", lease_seconds=60,
                        now=self.now + timedelta(seconds=31),
                    )
            except Exception as exc:
                results["reclaim_error"] = exc
            finally:
                reclaim_finished.set()

        renewal_thread = threading.Thread(target=renew_live_claim, daemon=True)
        reclaim_thread = threading.Thread(target=reclaim_expired_snapshot, daemon=True)
        renewal_thread.start()
        self.assertTrue(
            renewal_updated.wait(5),
            "heartbeat did not reach its in-transaction renewal",
        )
        reclaim_thread.start()
        self.assertTrue(reclaim_started.wait(2), "reclaim contender did not start")
        self.assertFalse(
            reclaim_finished.wait(0.1),
            "reclaim bypassed the in-flight heartbeat writer transaction",
        )

        allow_renewal_commit.set()
        renewal_thread.join(timeout=5)
        reclaim_thread.join(timeout=5)
        self.assertFalse(renewal_thread.is_alive(), "heartbeat thread did not finish")
        self.assertFalse(reclaim_thread.is_alive(), "reclaim thread did not finish")
        self.assertNotIn("renewal_error", results)
        self.assertNotIn("reclaim_error", results)
        self.assertIsInstance(results.get("renewed"), type(original))
        self.assertIsNone(results.get("reclaimed"))

        with SQLiteTaskQueue(self.path) as verify:
            current = verify.assert_claim(
                results["renewed"], now=self.now + timedelta(seconds=31)
            )
            self.assertEqual(current.worker_id, "worker-old")
            self.assertEqual(current.status, QueueStatus.CLAIMED)
            self.assertEqual(current.lease_generation, original.lease_generation)
            self.assertEqual(
                current.lease_until,
                (self.now + timedelta(seconds=140)).isoformat(),
            )
            self.assertEqual(
                [event.event_type for event in verify.events_for("renewal-wins-reclaim-race")],
                ["enqueued", "claimed", "lease_renewed"],
            )


    def test_provider_retry_commit_prevents_reclaim_during_retry_delay(self):
        failure = ProviderFailure(
            "rate limited", failure_class="rate_limited",
            request_outcome="rejected", safe_to_retry=True,
            retry_after_seconds=45,
        )
        with SQLiteTaskQueue(self.path) as queue:
            queue.enqueue("provider-retry-reclaim-race", TASK, now=self.now)
            claim = queue.claim_next_fenced(
                "worker-old", lease_seconds=30, now=self.now
            )

        retry_updated = threading.Event()
        allow_retry_commit = threading.Event()
        reclaim_started = threading.Event()
        reclaim_finished = threading.Event()
        results = {}

        def schedule_retry():
            try:
                with SQLiteTaskQueue(self.path) as provider_queue:
                    append_event = provider_queue._append_event

                    def pause_after_retry(*args, **kwargs):
                        append_event(*args, **kwargs)
                        if args[1] == "retry_scheduled":
                            retry_updated.set()
                            if not allow_retry_commit.wait(5):
                                raise RuntimeError("retry commit gate timed out")

                    provider_queue._append_event = pause_after_retry
                    results["decision"] = provider_queue.schedule_provider_failure(
                        claim, failure, now=self.now + timedelta(seconds=20)
                    )
            except Exception as exc:
                results["retry_error"] = exc

        def reclaim_during_retry_delay():
            try:
                with SQLiteTaskQueue(self.path) as contender:
                    reclaim_started.set()
                    results["reclaimed"] = contender.claim_next_fenced(
                        "worker-new", lease_seconds=60,
                        now=self.now + timedelta(seconds=32),
                    )
            except Exception as exc:
                results["reclaim_error"] = exc
            finally:
                reclaim_finished.set()

        retry_thread = threading.Thread(target=schedule_retry, daemon=True)
        reclaim_thread = threading.Thread(target=reclaim_during_retry_delay, daemon=True)
        retry_thread.start()
        self.assertTrue(
            retry_updated.wait(5),
            "provider retry did not reach its in-transaction update",
        )
        reclaim_thread.start()
        self.assertTrue(reclaim_started.wait(2), "reclaim contender did not start")
        self.assertFalse(
            reclaim_finished.wait(0.1),
            "reclaim bypassed the provider retry writer transaction",
        )

        allow_retry_commit.set()
        retry_thread.join(timeout=5)
        reclaim_thread.join(timeout=5)
        self.assertFalse(retry_thread.is_alive(), "provider retry thread did not finish")
        self.assertFalse(reclaim_thread.is_alive(), "reclaim thread did not finish")
        self.assertNotIn("retry_error", results)
        self.assertNotIn("reclaim_error", results)
        self.assertEqual(results["decision"].action, "retry_recommended")
        self.assertIsNone(results.get("reclaimed"))

        with SQLiteTaskQueue(self.path) as verify:
            current = verify.get("provider-retry-reclaim-race")
            self.assertEqual(current.status, QueueStatus.PENDING)
            self.assertIsNone(current.worker_id)
            self.assertIsNone(current.lease_until)
            self.assertEqual(
                current.next_attempt_at,
                (self.now + timedelta(seconds=65)).isoformat(),
            )
            self.assertEqual(
                [event.event_type for event in verify.events_for("provider-retry-reclaim-race")],
                ["enqueued", "claimed", "retry_scheduled"],
            )


    def test_concurrent_reclaim_fences_stale_provider_failure(self):
        failure = ProviderFailure(
            "rate limited", failure_class="rate_limited",
            request_outcome="rejected", safe_to_retry=True,
            retry_after_seconds=45,
        )
        with SQLiteTaskQueue(self.path) as queue:
            queue.enqueue("concurrent-stale-provider-failure", TASK, now=self.now)
            original = queue.claim_next_fenced(
                "worker-old", lease_seconds=30, now=self.now
            )

        reclaim_updated = threading.Event()
        allow_reclaim_commit = threading.Event()
        failure_started = threading.Event()
        failure_finished = threading.Event()
        results = {}

        def reclaim_task():
            try:
                with SQLiteTaskQueue(self.path) as contender:
                    append_event = contender._append_event

                    def pause_after_reclaim(*args, **kwargs):
                        append_event(*args, **kwargs)
                        if args[1] == "reclaimed":
                            reclaim_updated.set()
                            if not allow_reclaim_commit.wait(5):
                                raise RuntimeError("reclaim commit gate timed out")

                    contender._append_event = pause_after_reclaim
                    results["replacement"] = contender.claim_next_fenced(
                        "worker-new", lease_seconds=60,
                        now=self.now + timedelta(seconds=31),
                    )
            except Exception as exc:
                results["reclaim_error"] = exc

        def apply_late_provider_failure():
            try:
                with SQLiteTaskQueue(self.path) as provider_queue:
                    failure_started.set()
                    results["decision"] = provider_queue.schedule_provider_failure(
                        original, failure, now=self.now + timedelta(seconds=32)
                    )
            except Exception as exc:
                results["failure_error"] = exc
            finally:
                failure_finished.set()

        reclaim_thread = threading.Thread(target=reclaim_task, daemon=True)
        failure_thread = threading.Thread(target=apply_late_provider_failure, daemon=True)
        reclaim_thread.start()
        self.assertTrue(
            reclaim_updated.wait(5),
            "reclaim did not reach its in-transaction update",
        )
        failure_thread.start()
        self.assertTrue(failure_started.wait(2), "provider failure contender did not start")
        self.assertFalse(
            failure_finished.wait(0.1),
            "stale provider failure bypassed the reclaim writer transaction",
        )

        allow_reclaim_commit.set()
        reclaim_thread.join(timeout=5)
        failure_thread.join(timeout=5)
        self.assertFalse(reclaim_thread.is_alive(), "reclaim thread did not finish")
        self.assertFalse(failure_thread.is_alive(), "provider failure thread did not finish")
        self.assertNotIn("reclaim_error", results)
        self.assertIsInstance(results.get("failure_error"), QueueError)
        self.assertRegex(str(results["failure_error"]), "superseded")

        replacement = results["replacement"]
        with SQLiteTaskQueue(self.path) as verify:
            current = verify.assert_claim(
                replacement, now=self.now + timedelta(seconds=32)
            )
            self.assertEqual(current.worker_id, "worker-new")
            self.assertEqual(current.status, QueueStatus.CLAIMED)
            self.assertEqual(current.lease_generation, original.lease_generation + 1)
            self.assertIsNone(current.next_attempt_at)
            self.assertEqual(
                [event.event_type for event in verify.events_for("concurrent-stale-provider-failure")],
                ["enqueued", "claimed", "reclaimed"],
            )


    def test_inflight_fenced_completion_prevents_expired_lease_reclaim(self):
        with SQLiteTaskQueue(self.path) as queue:
            queue.enqueue("finish-reclaim-race", TASK, now=self.now)
            claim = queue.claim_next_fenced(
                "worker-old", lease_seconds=30, now=self.now
            )

        completion_updated = threading.Event()
        allow_completion_commit = threading.Event()
        reclaim_started = threading.Event()
        reclaim_finished = threading.Event()
        results = {}

        def finish_task():
            try:
                with SQLiteTaskQueue(self.path) as finisher:
                    append_event = finisher._append_event

                    def pause_after_completion(*args, **kwargs):
                        append_event(*args, **kwargs)
                        if args[1] == "completed":
                            completion_updated.set()
                            if not allow_completion_commit.wait(5):
                                raise RuntimeError("completion commit gate timed out")

                    finisher._append_event = pause_after_completion
                    results["finished"] = finisher.finish_claim(
                        claim, now=self.now + timedelta(seconds=20)
                    )
            except Exception as exc:
                results["finish_error"] = exc

        def reclaim_completed_task():
            try:
                with SQLiteTaskQueue(self.path) as contender:
                    reclaim_started.set()
                    results["reclaimed"] = contender.claim_next_fenced(
                        "worker-new", lease_seconds=60,
                        now=self.now + timedelta(seconds=31),
                    )
            except Exception as exc:
                results["reclaim_error"] = exc
            finally:
                reclaim_finished.set()

        finish_thread = threading.Thread(target=finish_task, daemon=True)
        reclaim_thread = threading.Thread(target=reclaim_completed_task, daemon=True)
        finish_thread.start()
        self.assertTrue(
            completion_updated.wait(5),
            "completion did not reach its in-transaction update",
        )
        reclaim_thread.start()
        self.assertTrue(reclaim_started.wait(2), "reclaim contender did not start")
        self.assertFalse(
            reclaim_finished.wait(0.1),
            "reclaim bypassed the in-flight completion writer transaction",
        )

        allow_completion_commit.set()
        finish_thread.join(timeout=5)
        reclaim_thread.join(timeout=5)
        self.assertFalse(finish_thread.is_alive(), "completion thread did not finish")
        self.assertFalse(reclaim_thread.is_alive(), "reclaim thread did not finish")
        self.assertNotIn("finish_error", results)
        self.assertNotIn("reclaim_error", results)
        self.assertEqual(results["finished"].status, QueueStatus.COMPLETED)
        self.assertIsNone(results.get("reclaimed"))

        with SQLiteTaskQueue(self.path) as verify:
            current = verify.get("finish-reclaim-race")
            self.assertEqual(current.status, QueueStatus.COMPLETED)
            self.assertIsNone(current.worker_id)
            self.assertIsNone(current.lease_until)
            self.assertEqual(current.lease_generation, claim.lease_generation)
            self.assertEqual(
                [event.event_type for event in verify.events_for("finish-reclaim-race")],
                ["enqueued", "claimed", "completed"],
            )


    def test_provider_failure_cannot_schedule_retry_after_lease_expiry(self):
        failure = ProviderFailure(
            "rate limited", failure_class="rate_limited",
            request_outcome="rejected", safe_to_retry=True,
            retry_after_seconds=45,
        )
        with SQLiteTaskQueue(self.path) as queue:
            queue.enqueue("expired-provider-failure", TASK, now=self.now)
            expired = queue.claim_next_fenced(
                "worker-expired", lease_seconds=30, now=self.now
            )

            with self.assertRaisesRegex(QueueError, "expired"):
                queue.schedule_provider_failure(
                    expired, failure,
                    now=self.now + timedelta(seconds=31),
                )

            current = queue.get("expired-provider-failure")
            self.assertEqual(current.status, QueueStatus.CLAIMED)
            self.assertEqual(current.worker_id, "worker-expired")
            self.assertEqual(current.lease_generation, expired.lease_generation)
            self.assertIsNone(current.next_attempt_at)
            self.assertEqual(
                [event.event_type for event in queue.events_for("expired-provider-failure")],
                ["enqueued", "claimed"],
            )


if __name__ == "__main__":
    unittest.main()
