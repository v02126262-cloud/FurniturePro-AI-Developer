import tempfile
import unittest
from pathlib import Path
from orchestrator.task_queue import SQLiteTaskQueue, QueueError

BASE = {"task":"Implement feature", "project":"AI Developer", "allowed_paths":["orchestrator/feature.py"]}

class CapabilityQueueTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.path = str(Path(self.temp.name) / "queue.sqlite")
    def tearDown(self): self.temp.cleanup()
    def test_only_compatible_worker_claims_specialized_task(self):
        with SQLiteTaskQueue(self.path) as queue:
            queue.enqueue("task-qa", {**BASE, "required_capabilities":["python","testing"], "required_roles":["qa"]})
            queue.enqueue("task-general", BASE)
            claim = queue.claim_next_fenced("worker-dev", capabilities={"python","kotlin"}, roles={"engineer"})
            self.assertEqual(claim.task_id, "task-general")
            other = SQLiteTaskQueue(self.path)
            try:
                qa = other.claim_next_fenced("worker-qa", capabilities={"python","testing"}, roles={"qa"})
                self.assertEqual(qa.task_id, "task-qa")
            finally: other.close()
    def test_incompatible_worker_leaves_task_pending(self):
        with SQLiteTaskQueue(self.path) as queue:
            queue.enqueue("task-qa", {**BASE, "required_capabilities":["python"], "required_roles":["qa"]})
            self.assertIsNone(queue.claim_next_fenced("worker-dev", capabilities={"python"}, roles={"engineer"}))
            self.assertEqual(queue.get("task-qa").status.value, "pending")
    def test_requirements_round_trip(self):
        with SQLiteTaskQueue(self.path) as queue:
            queue.enqueue("task-qa", {**BASE, "required_capabilities":["python"], "required_roles":["qa"]})
            self.assertEqual(queue.get("task-qa").spec.required_capabilities, ("python",))
            self.assertEqual(queue.get("task-qa").spec.required_roles, ("qa",))
    def test_invalid_requirement_label_rejected(self):
        with SQLiteTaskQueue(self.path) as queue:
            with self.assertRaises(QueueError): queue.enqueue("bad-label", {**BASE, "required_roles":["QA"]})

if __name__ == "__main__": unittest.main()
