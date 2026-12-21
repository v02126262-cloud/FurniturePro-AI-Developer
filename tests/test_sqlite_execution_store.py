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

    def test_heartbeat_cannot_renew_a_reclaimed_generation_for_reused_worker(self):
        run = make_run()
        now = datetime.now(timezone.utc)
        with SQLiteFencedExecutionStore(self.path) as store:
            store.enqueue(run.task_id, {
                "task": run.spec.task,
                "project": run.spec.project,
                "allowed_paths": list(run.spec.allowed_paths),
            }, now=now)
            stale = store.claim_next_fenced("same-worker", lease_seconds=30, now=now)
            store.queue._connection.execute(
                "UPDATE queued_tasks SET lease_until=? WHERE task_id=?",
                ((now - timedelta(seconds=1)).isoformat(), run.task_id),
            )
            store.queue._connection.commit()
            current = store.claim_next_fenced("same-worker", lease_seconds=60, now=now)
            self.assertGreater(current.lease_generation, stale.lease_generation)

            heartbeat = store.heartbeat(
                stale, lease_seconds=30, interval_seconds=0.01,
            )
            heartbeat.start()
            try:
                self.assertTrue(heartbeat._lost.wait(timeout=1.0))
                with self.assertRaises(QueueError):
                    heartbeat.require_live()
            finally:
                heartbeat._stop.set()
                if heartbeat._thread is not None:
                    heartbeat._thread.join(timeout=1.0)


if __name__ == "__main__":
    unittest.main()
