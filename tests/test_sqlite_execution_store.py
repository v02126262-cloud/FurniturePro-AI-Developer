import tempfile
import unittest
from contextlib import closing
from datetime import datetime, timedelta, timezone
from pathlib import Path

from orchestrator.dispatcher import advance_run, create_run, record_role_outputs
from orchestrator.agents import Phase, Role
from orchestrator.storage_interfaces import FencedExecutionStore
from orchestrator.sqlite_execution_store import (
    SQLiteExecutionStoreError,
    SQLiteFencedExecutionStore,
)
from orchestrator.worker_fleet import SQLiteWorkerFleet
from orchestrator.task_contract import TaskSpec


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

    def test_exposes_read_only_task_and_worker_ownership_snapshot(self):
        run = make_run()
        now = datetime.now(timezone.utc)
        with closing(SQLiteWorkerFleet(self.path)) as fleet, SQLiteFencedExecutionStore(self.path) as store:
            registration = fleet.register("worker-snapshot", now=now)
            store.enqueue(run.task_id, {
                "task": run.spec.task,
                "project": run.spec.project,
                "allowed_paths": list(run.spec.allowed_paths),
            }, now=now)
            claim = store.claim_next_fenced("worker-snapshot", lease_seconds=60, now=now)
            snapshot = store.inspect_execution_ownership(run.task_id, "worker-snapshot")
            self.assertTrue(snapshot.task_exists)
            self.assertEqual(snapshot.task_status, "claimed")
            self.assertEqual(snapshot.task_worker_id, claim.worker_id)
            self.assertEqual(snapshot.task_lease_generation, claim.lease_generation)
            self.assertTrue(snapshot.worker_exists)
            self.assertEqual(snapshot.worker_generation, registration.generation)
            self.assertEqual(snapshot.worker_state, "active")

            fleet.stop(registration, now=now + timedelta(seconds=1))
            stopped = store.inspect_execution_ownership(run.task_id, "worker-snapshot")
            self.assertEqual(stopped.worker_state, "stopped")
            # The snapshot is evidence only; it does not authorize or mutate a claim.

    def test_snapshot_detects_worker_registration_replacement_after_claim(self):
        run = make_run()
        now = datetime.now(timezone.utc)
        with closing(SQLiteWorkerFleet(self.path)) as fleet, SQLiteFencedExecutionStore(self.path) as store:
            original = fleet.register("worker-replaced", now=now)
            store.enqueue(run.task_id, {
                "task": run.spec.task,
                "project": run.spec.project,
                "allowed_paths": list(run.spec.allowed_paths),
            }, now=now)
            claim = store.claim_next_fenced("worker-replaced", lease_seconds=120, now=now)
            fleet.stop(original, now=now + timedelta(seconds=1))
            replacement = fleet.register("worker-replaced", now=now + timedelta(seconds=2))
            self.assertGreater(replacement.generation, original.generation)

            snapshot = store.inspect_execution_ownership(run.task_id, "worker-replaced")
            self.assertEqual(snapshot.task_status, "claimed")
            self.assertEqual(snapshot.task_worker_id, claim.worker_id)
            self.assertEqual(snapshot.task_lease_generation, claim.lease_generation)
            self.assertEqual(snapshot.worker_generation, replacement.generation)
            self.assertNotEqual(snapshot.worker_generation, original.generation)
            self.assertEqual(snapshot.worker_state, "active")
            # A matching worker_id is insufficient when its registration generation changed.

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
