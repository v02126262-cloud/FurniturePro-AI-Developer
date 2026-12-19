import tempfile
import unittest
from pathlib import Path

from orchestrator.approvals import SQLiteApprovalLedger
from orchestrator.providers import ProviderGateway
from orchestrator.storage import SQLiteRunStore
from orchestrator.task_queue import QueueStatus, SQLiteTaskQueue
from orchestrator.worker import run_one_iteration


class NeverCalledGateway:
    def generate(self, request):
        raise AssertionError("Provider must not be called for a missing saved run.")


class WorkerIterationTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.db = str(Path(self.temp.name) / "worker.sqlite3")
        self.queue = SQLiteTaskQueue(self.db)
        self.store = SQLiteRunStore(self.db)
        self.approvals = SQLiteApprovalLedger(self.db)

    def tearDown(self):
        self.approvals.close()
        self.store.close()
        self.queue.close()
        self.temp.cleanup()

    def test_idle_worker_does_not_call_provider(self):
        result = run_one_iteration(
            "worker-a", NeverCalledGateway(), self.queue, self.store, self.approvals
        )
        self.assertEqual(result.outcome, "IDLE")
        self.assertIsNone(result.task_id)

    def test_missing_persisted_run_is_blocked_without_provider_call(self):
        self.queue.enqueue("worker-task", {
            "task": "Implement bounded worker.",
            "project": "AI Developer",
            "allowed_paths": ["orchestrator/worker.py"],
        })
        result = run_one_iteration(
            "worker-a", NeverCalledGateway(), self.queue, self.store, self.approvals
        )
        self.assertEqual(result.outcome, "BLOCKED")
        self.assertEqual(result.reason_code, "ControllerError")
        queued = self.queue.get("worker-task")
        self.assertEqual(queued.status, QueueStatus.BLOCKED)
        events = self.queue.events_for("worker-task")
        self.assertEqual(events[-1].event_type, "blocked")
        self.assertIn("ControllerError", events[-1].reason)


if __name__ == "__main__":
    unittest.main()
