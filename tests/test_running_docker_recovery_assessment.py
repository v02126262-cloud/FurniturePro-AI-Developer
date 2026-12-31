import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path

from orchestrator.docker_execution_reconciliation import (
    inspect_running_docker_execution_recovery,
)
from orchestrator.docker_orphan_reconciliation import ContainerInventoryItem
from orchestrator.task_queue import SQLiteTaskQueue
from orchestrator.worker_fleet import SQLiteWorkerFleet


TASK = {
    "task": "Run a bounded live-container test",
    "project": "AI Developer",
    "allowed_paths": ["orchestrator/feature.py"],
}


class RunningDockerRecoveryAssessmentTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.path = Path(self.temp.name) / "shared.sqlite"
        self.queue = SQLiteTaskQueue(self.path)
        self.fleet = SQLiteWorkerFleet(self.path, stale_after_seconds=90)
        self.now = datetime.now(timezone.utc)
        self.worker_id = "worker-live-review"
        self.registration = self.fleet.register(self.worker_id, now=self.now)
        self.task_id = "task-live-review"
        self.queue.enqueue(self.task_id, TASK, now=self.now)
        self.claim = self.queue.claim_next_fenced(
            self.worker_id, now=self.now, worker_registration=self.registration,
            worker_stale_after_seconds=90,
        )
        self.container_id = "d" * 64

    def tearDown(self):
        self.queue.close()
        self.fleet.close()
        self.temp.cleanup()

    def labels(self, *, lease_generation=None, worker_generation=None, complete=True):
        labels = {
            "com.furniturepro.ai-developer.managed": "true",
            "com.furniturepro.ai-developer.namespace": "worker-sandbox-v1",
            "com.furniturepro.ai-developer.execution-id": self.task_id,
        }
        if complete:
            labels.update({
                "com.furniturepro.ai-developer.task-id": self.task_id,
                "com.furniturepro.ai-developer.worker-id": self.worker_id,
                "com.furniturepro.ai-developer.lease-generation": str(
                    self.claim.lease_generation if lease_generation is None else lease_generation
                ),
                "com.furniturepro.ai-developer.worker-registration-generation": str(
                    self.registration.generation if worker_generation is None else worker_generation
                ),
            })
        return labels

    def inventory(self, *, state="running", labels=None):
        return (ContainerInventoryItem(
            container_id=self.container_id, labels=labels or self.labels(),
            state=state, created_at=int(self.now.timestamp()) - 300,
            daemon_id="daemon-live",
        ),)

    def inspect(self, inventory=None):
        return inspect_running_docker_execution_recovery(
            inventory or self.inventory(), self.queue,
            expected_daemon_id="daemon-live", now=self.now,
            worker_stale_after_seconds=90,
        )

    def test_exact_live_task_and_worker_generations_are_classified_active(self):
        result = self.inspect()
        self.assertEqual(len(result.active), 1)
        self.assertEqual(result.approval_required, ())
        self.assertEqual(result.rejected, ())
        self.assertEqual(result.active[0].reason, "exact_task_and_worker_generations_are_live")
        self.assertTrue(result.requires_explicit_approval)
        self.assertEqual(result.actions, ())

    def test_expired_task_lease_requires_separate_explicit_approval(self):
        expired = self.now.replace(year=self.now.year - 1).isoformat()
        self.queue._connection.execute(
            "UPDATE queued_tasks SET lease_until=? WHERE task_id=?",
            (expired, self.task_id),
        )
        self.queue._connection.commit()
        result = self.inspect(state_inventory := self.inventory(state="paused"))
        self.assertEqual(result.active, ())
        self.assertEqual(len(result.approval_required), 1)
        self.assertEqual(result.approval_required[0].state, "paused")
        self.assertEqual(result.approval_required[0].reason, "task_or_worker_fence_is_expired_or_superseded")
        self.assertEqual(result.actions, ())

    def test_superseded_task_generation_requires_approval(self):
        self.queue.block_claim(
            self.claim, now=self.now, worker_registration=self.registration,
            worker_stale_after_seconds=90,
        )
        self.queue.requeue(self.task_id, "operator", now=self.now)
        replacement = self.queue.claim_next_fenced(
            self.worker_id, now=self.now, worker_registration=self.registration,
            worker_stale_after_seconds=90,
        )
        self.assertEqual(replacement.lease_generation, self.claim.lease_generation + 1)
        result = self.inspect()
        self.assertEqual(result.active, ())
        self.assertEqual(len(result.approval_required), 1)
        self.assertEqual(result.approval_required[0].current_task_generation, replacement.lease_generation)

    def test_replaced_worker_generation_requires_approval(self):
        self.fleet.stop(self.registration, now=self.now)
        replacement = self.fleet.register(self.worker_id, now=self.now)
        self.assertEqual(replacement.generation, self.registration.generation + 1)
        result = self.inspect()
        self.assertEqual(result.active, ())
        self.assertEqual(len(result.approval_required), 1)
        self.assertEqual(result.approval_required[0].current_worker_generation, replacement.generation)

    def test_missing_labels_future_generations_and_unknown_rows_fail_closed(self):
        result = self.inspect(self.inventory(labels=self.labels(complete=False)))
        self.assertEqual(result.approval_required, ())
        self.assertIn("missing_or_invalid_task_id", result.rejected[0].reason)

        result = self.inspect(self.inventory(labels=self.labels(lease_generation=self.claim.lease_generation + 1)))
        self.assertEqual(result.rejected[0].reason, "container_lease_generation_is_ahead_of_queue")

        self.queue._connection.execute("DELETE FROM queued_tasks WHERE task_id=?", (self.task_id,))
        self.queue._connection.commit()
        result = self.inspect()
        self.assertEqual(result.rejected[0].reason, "authoritative_task_row_missing")

    def test_unhashable_container_state_is_rejected_without_raising(self):
        result = self.inspect(self.inventory(state=["running"]))
        self.assertEqual(result.active, ())
        self.assertEqual(result.approval_required, ())
        self.assertEqual(result.rejected[0].reason, "unknown_container_state")

    def test_non_live_containers_are_not_treated_as_running_recovery_targets(self):
        result = self.inspect(self.inventory(state="exited"))
        self.assertEqual(result.active, ())
        self.assertEqual(result.approval_required, ())
        self.assertEqual(result.rejected, ())

    def test_plan_is_deterministic_and_never_contains_actions(self):
        first = self.inspect()
        second = self.inspect()
        self.assertEqual(first.plan_fingerprint, second.plan_fingerprint)
        self.assertEqual(len(first.plan_fingerprint), 64)
        self.assertEqual(first.actions, ())
        self.assertEqual(second.actions, ())


if __name__ == "__main__":
    unittest.main()
