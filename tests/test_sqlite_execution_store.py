import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

from orchestrator.dispatcher import advance_run, create_run, record_role_outputs
from orchestrator.agents import Phase, Role
from orchestrator.storage_interfaces import FencedExecutionStore
from orchestrator.sqlite_execution_store import (
    SQLiteExecutionStoreError,
    SQLiteFencedExecutionStore,
)
from orchestrator.task_contract import TaskSpec
from orchestrator.task_queue import QueueError


def make_run():
    spec = TaskSpec("Fenced persistence", "Adapter contract", ("src/store.py",))
    run = create_run(spec, "fenced-store-001")
    run = record_role_outputs(run, Role.COORDINATOR, {
        "task_record": "accepted", "status_report": "ready",
    })
    run = advance_run(run, Phase.PLANNING)
    return record_role_outputs(run, Role.TECHNICAL_LEAD, {
        "technical_plan": "single transaction", "acceptance_criteria": "stale claims rejected",
    })


class SQLiteFencedExecutionStoreTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.path = Path(self.temp.name) / "execution.sqlite3"

    def tearDown(self):
        self.temp.cleanup()

    def test_backend_implements_portable_fenced_execution_contract(self):
        with SQLiteFencedExecutionStore(self.path) as store:
            self.assertIsInstance(store, FencedExecutionStore)

    def test_enqueue_claim_persist_and_reload_share_one_backend(self):
        run = make_run()
        now = datetime.now(timezone.utc)
        with SQLiteFencedExecutionStore(self.path) as store:
            store.enqueue(run.task_id, {
                "task": run.spec.task,
                "project": run.spec.project,
                "allowed_paths": list(run.spec.allowed_paths),
            }, now=now)
            claim = store.claim_next_fenced("worker-a", lease_seconds=60, now=now)
            self.assertIsNotNone(claim)
            store.persist_run(run, claim, now=now + timedelta(seconds=1))
            self.assertEqual(store.load_run(run.task_id), run)
            self.assertEqual(store.assert_claim(claim, now=now + timedelta(seconds=2)).worker_id, "worker-a")

    def test_stale_generation_cannot_persist_even_when_worker_id_is_reused(self):
        run = make_run()
        now = datetime.now(timezone.utc)
        with SQLiteFencedExecutionStore(self.path) as store:
            store.enqueue(run.task_id, {
                "task": run.spec.task,
                "project": run.spec.project,
                "allowed_paths": list(run.spec.allowed_paths),
            }, now=now)
            stale = store.claim_next_fenced("reused-worker", lease_seconds=30, now=now)
            store.claim_next_fenced("other-worker", lease_seconds=30, now=now + timedelta(seconds=31))
            current = store.claim_next_fenced("reused-worker", lease_seconds=60, now=now + timedelta(seconds=62))
            self.assertGreater(current.lease_generation, stale.lease_generation)
            store.persist_run(run, current, now=now + timedelta(seconds=63))
            with self.assertRaises(SQLiteExecutionStoreError):
                store.persist_run(run, stale, now=now + timedelta(seconds=63))
            self.assertEqual(store.load_run(run.task_id), run)

    def test_concurrent_renewal_and_reclaim_have_one_serialized_winner(self):
        import threading
        from concurrent.futures import ThreadPoolExecutor

        run = make_run()
        now = datetime.now(timezone.utc)
        with SQLiteFencedExecutionStore(self.path) as setup:
            setup.enqueue(run.task_id, {
                "task": run.spec.task,
                "project": run.spec.project,
                "allowed_paths": list(run.spec.allowed_paths),
            }, now=now)
            original = setup.claim_next_fenced(
                "worker-a", lease_seconds=30, now=now,
            )

        barrier = threading.Barrier(2)

        def renew():
            with SQLiteFencedExecutionStore(self.path) as store:
                barrier.wait(timeout=5)
                try:
                    renewed = store.renew_claim(
                        original, lease_seconds=120, now=now + timedelta(seconds=20),
                    )
                    return ("renewed", renewed.lease_generation)
                except QueueError:
                    return ("lost", None)

        def reclaim():
            with SQLiteFencedExecutionStore(self.path) as store:
                barrier.wait(timeout=5)
                reclaimed = store.claim_next_fenced(
                    "worker-b", now=now + timedelta(seconds=31),
                )
                return ("reclaimed", reclaimed.lease_generation) if reclaimed else ("not_reclaimed", None)

        with ThreadPoolExecutor(max_workers=2) as pool:
            renewal_result = pool.submit(renew)
            reclaim_result = pool.submit(reclaim)
            renewal = renewal_result.result(timeout=10)
            reclaim = reclaim_result.result(timeout=10)

        with SQLiteFencedExecutionStore(self.path) as verify:
            current = verify.get(run.task_id)
            events = verify.queue.events_for(run.task_id)

        if renewal[0] == "renewed":
            self.assertEqual(renewal[1], original.lease_generation)
            self.assertEqual(reclaim, ("not_reclaimed", None))
            self.assertEqual(current.worker_id, "worker-a")
            self.assertEqual(current.lease_generation, original.lease_generation)
            self.assertEqual(
                [event.event_type for event in events],
                ["enqueued", "claimed", "lease_renewed"],
            )
        else:
            self.assertEqual(renewal, ("lost", None))
            self.assertEqual(reclaim[0], "reclaimed")
            self.assertEqual(reclaim[1], original.lease_generation + 1)
            self.assertEqual(current.worker_id, "worker-b")
            self.assertEqual(current.lease_generation, original.lease_generation + 1)
            self.assertEqual(
                [event.event_type for event in events],
                ["enqueued", "claimed", "reclaimed"],
            )

    def test_concurrent_persist_and_reclaim_never_accepts_stale_generation(self):
        import threading
        from concurrent.futures import ThreadPoolExecutor

        run = make_run()
        now = datetime.now(timezone.utc)
        with SQLiteFencedExecutionStore(self.path) as setup:
            setup.enqueue(run.task_id, {
                "task": run.spec.task,
                "project": run.spec.project,
                "allowed_paths": list(run.spec.allowed_paths),
            }, now=now)
            original = setup.claim_next_fenced(
                "worker-a", lease_seconds=30, now=now,
            )

        barrier = threading.Barrier(2)

        def persist():
            with SQLiteFencedExecutionStore(self.path) as store:
                barrier.wait(timeout=5)
                try:
                    store.persist_run(run, original, now=now + timedelta(seconds=29))
                    return "persisted"
                except SQLiteExecutionStoreError:
                    return "rejected"

        def reclaim():
            with SQLiteFencedExecutionStore(self.path) as store:
                barrier.wait(timeout=5)
                claim = store.claim_next_fenced(
                    "worker-b", now=now + timedelta(seconds=31),
                )
                return claim

        with ThreadPoolExecutor(max_workers=2) as pool:
            persist_result = pool.submit(persist)
            reclaim_result = pool.submit(reclaim)
            persisted = persist_result.result(timeout=10)
            reclaimed = reclaim_result.result(timeout=10)

        self.assertEqual(reclaimed.worker_id, "worker-b")
        self.assertEqual(reclaimed.lease_generation, original.lease_generation + 1)
        with SQLiteFencedExecutionStore(self.path) as verify:
            self.assertEqual(verify.get(run.task_id).worker_id, "worker-b")
            saved = verify.load_run(run.task_id)
            events = verify.queue.events_for(run.task_id)
        self.assertIn(persisted, {"persisted", "rejected"})
        self.assertIn(saved, (None, run))
        self.assertEqual(
            [event.event_type for event in events],
            ["enqueued", "claimed", "reclaimed"],
        )
        with SQLiteFencedExecutionStore(self.path) as verify:
            with self.assertRaises(SQLiteExecutionStoreError):
                verify.persist_run(run, original, now=now + timedelta(seconds=32))

    def test_heartbeat_cannot_extend_reclaimed_generation_with_reused_worker_id(self):
        import time

        run = make_run()
        now = datetime.now(timezone.utc)
        with SQLiteFencedExecutionStore(self.path) as store:
            store.enqueue(run.task_id, {
                "task": run.spec.task,
                "project": run.spec.project,
                "allowed_paths": list(run.spec.allowed_paths),
            }, now=now)
            stale = store.claim_next_fenced(
                "reused-worker", lease_seconds=30, now=now,
            )
            store.claim_next_fenced(
                "other-worker", lease_seconds=30, now=now + timedelta(seconds=31),
            )
            current = store.claim_next_fenced(
                "reused-worker", lease_seconds=120, now=now + timedelta(seconds=62),
            )
            self.assertGreater(current.lease_generation, stale.lease_generation)

            heartbeat = store.heartbeat(
                stale, lease_seconds=120, interval_seconds=0.01,
            )
            self.assertEqual(heartbeat.claim, stale)
            heartbeat.start()
            try:
                time.sleep(0.05)
                with self.assertRaises(QueueError):
                    heartbeat.require_live()
                current_after = store.get(run.task_id)
                self.assertEqual(current_after.lease_generation, current.lease_generation)
                self.assertEqual(current_after.worker_id, "reused-worker")
                self.assertEqual(current_after.lease_until, current.lease_until)
            finally:
                try:
                    heartbeat.stop()
                except QueueError:
                    pass

    def test_backend_exposes_all_fenced_terminal_and_retry_operations(self):
        run = make_run()
        now = datetime.now(timezone.utc)
        with SQLiteFencedExecutionStore(self.path) as store:
            self.assertTrue(callable(store.heartbeat))
            self.assertTrue(callable(store.persist_run))
            self.assertTrue(callable(store.complete_claim))
            self.assertTrue(callable(store.block_claim))
            self.assertTrue(callable(store.schedule_retry))
            self.assertTrue(callable(store.schedule_provider_failure))
            store.enqueue(run.task_id, {
                "task": run.spec.task,
                "project": run.spec.project,
                "allowed_paths": list(run.spec.allowed_paths),
            }, now=now)
            claim = store.claim_next_fenced("worker-terminal", lease_seconds=60, now=now)
            blocked = store.block_claim(claim, reason="contract test", now=now + timedelta(seconds=1))
            self.assertEqual(blocked.status.value, "blocked")

    def test_memory_database_is_rejected_because_connections_must_share_state(self):
        with self.assertRaisesRegex(SQLiteExecutionStoreError, "durable file"):
            SQLiteFencedExecutionStore(":memory:")

    def test_closed_backend_rejects_operations(self):
        store = SQLiteFencedExecutionStore(self.path)
        store.close()
        with self.assertRaisesRegex(SQLiteExecutionStoreError, "closed"):
            store.get("missing")


if __name__ == "__main__":
    unittest.main()
