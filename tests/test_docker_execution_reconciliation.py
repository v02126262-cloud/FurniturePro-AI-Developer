import tempfile
import unittest
from dataclasses import replace
from unittest.mock import patch
from datetime import datetime, timezone
from pathlib import Path

from orchestrator.docker_execution_reconciliation import (
    plan_docker_execution_reconciliation,
)
from orchestrator.docker_orphan_reconciliation import (
    ContainerInventoryItem, DockerReconciliationPlan, ReconciliationCandidate,
)
from orchestrator.task_queue import SQLiteTaskQueue
from orchestrator.worker_fleet import SQLiteWorkerFleet


TASK = {
    "task": "Run a bounded sandbox test",
    "project": "AI Developer",
    "allowed_paths": ["orchestrator/feature.py"],
}


class DockerExecutionReconciliationTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.path = Path(self.temp.name) / "shared.sqlite"
        self.queue = SQLiteTaskQueue(self.path)
        self.fleet = SQLiteWorkerFleet(self.path, stale_after_seconds=90)
        self.now = datetime.now(timezone.utc)
        self.worker_id = "worker-reconcile"
        self.registration = self.fleet.register(self.worker_id, now=self.now)
        self.task_id = "task-reconcile"
        self.queue.enqueue(self.task_id, TASK, now=self.now)
        self.claim = self.queue.claim_next_fenced(
            self.worker_id, now=self.now, worker_registration=self.registration,
            worker_stale_after_seconds=90,
        )
        self.container_id = "a" * 64

    def tearDown(self):
        self.queue.close()
        self.fleet.close()
        self.temp.cleanup()

    def labels(self, *, task_id=None, worker_id=None, lease_generation=None,
               worker_generation=None, include_all=True):
        result = {
            "com.furniturepro.ai-developer.managed": "true",
            "com.furniturepro.ai-developer.namespace": "worker-sandbox-v1",
            "com.furniturepro.ai-developer.execution-id": task_id or self.task_id,
        }
        if include_all:
            result.update({
                "com.furniturepro.ai-developer.task-id": task_id or self.task_id,
                "com.furniturepro.ai-developer.worker-id": worker_id or self.worker_id,
                "com.furniturepro.ai-developer.lease-generation": str(
                    self.claim.lease_generation if lease_generation is None else lease_generation
                ),
                "com.furniturepro.ai-developer.worker-registration-generation": str(
                    self.registration.generation if worker_generation is None else worker_generation
                ),
            })
        return result

    def inventory(self, labels=None):
        return (ContainerInventoryItem(
            container_id=self.container_id, labels=labels or self.labels(),
            state="exited", created_at=int(self.now.timestamp()) - 7200,
            daemon_id="daemon-A",
        ),)

    def stopped_plan(self):
        return DockerReconciliationPlan(
            daemon_id="daemon-A", dry_run=True,
            candidates=(ReconciliationCandidate(
                self.container_id, self.task_id, 7200,
                "stale_owned_stopped_container",
            ),), rejected=(), actions=(),
        )

    def test_active_exact_task_lease_is_rejected(self):
        result = plan_docker_execution_reconciliation(
            self.inventory(), self.stopped_plan(), self.queue, now=self.now,
        )
        self.assertEqual(result.candidates, ())
        self.assertEqual(result.rejected[0].reason, "task_lease_still_active")
        self.assertEqual(result.actions, ())
        self.assertTrue(result.dry_run)

    def test_completed_task_with_matching_generations_becomes_dry_run_candidate(self):
        self.queue.complete_claim(
            self.claim, now=self.now, worker_registration=self.registration,
            worker_stale_after_seconds=90,
        )
        result = plan_docker_execution_reconciliation(
            self.inventory(), self.stopped_plan(), self.queue, now=self.now,
        )
        self.assertEqual(len(result.candidates), 1)
        candidate = result.candidates[0]
        self.assertEqual(candidate.task_id, self.task_id)
        self.assertEqual(candidate.worker_id, self.worker_id)
        self.assertEqual(candidate.lease_generation, self.claim.lease_generation)
        self.assertEqual(candidate.worker_registration_generation, self.registration.generation)
        self.assertEqual(candidate.current_task_generation, self.claim.lease_generation)
        self.assertEqual(candidate.current_worker_state, "active")
        self.assertTrue(candidate.worker_heartbeat_fresh)
        self.assertEqual(result.actions, ())
        self.assertEqual(len(result.plan_fingerprint), 64)

    def test_expired_exact_lease_can_only_become_stopped_dry_run_candidate(self):
        expired = (self.now.replace(year=self.now.year - 1)).isoformat()
        self.queue._connection.execute(
            "UPDATE queued_tasks SET lease_until=? WHERE task_id=?",
            (expired, self.task_id),
        )
        self.queue._connection.commit()
        result = plan_docker_execution_reconciliation(
            self.inventory(), self.stopped_plan(), self.queue, now=self.now,
        )
        self.assertEqual(len(result.candidates), 1)
        self.assertEqual(result.actions, ())

    def test_unhashable_container_state_is_rejected_without_raising(self):
        malformed = (ContainerInventoryItem(
            container_id=self.container_id, labels=self.labels(),
            state=["exited"], created_at=int(self.now.timestamp()) - 7200,
            daemon_id="daemon-A",
        ),)
        result = plan_docker_execution_reconciliation(
            malformed, self.stopped_plan(), self.queue, now=self.now,
        )
        self.assertEqual(result.candidates, ())
        self.assertEqual(result.rejected[0].reason, "container_not_stopped")

    def test_unhashable_inventory_container_id_is_rejected_without_raising(self):
        malformed = (ContainerInventoryItem(
            container_id=["a" * 64], labels=self.labels(),
            state="exited", created_at=int(self.now.timestamp()) - 7200,
            daemon_id="daemon-A",
        ),)
        with self.assertRaisesRegex(ValueError, "non-canonical container ID"):
            plan_docker_execution_reconciliation(
                malformed, self.stopped_plan(), self.queue, now=self.now,
            )

    def test_unhashable_stopped_candidate_id_is_rejected_without_raising(self):
        malformed_plan = DockerReconciliationPlan(
            daemon_id="daemon-A", dry_run=True,
            candidates=(ReconciliationCandidate(
                ["a" * 64], self.task_id, 7200,
                "stale_owned_stopped_container",
            ),), rejected=(), actions=(),
        )
        with self.assertRaisesRegex(ValueError, "non-canonical container ID"):
            plan_docker_execution_reconciliation(
                self.inventory(), malformed_plan, self.queue, now=self.now,
            )

    def test_unhashable_running_inventory_id_is_rejected_without_raising(self):
        malformed = (ContainerInventoryItem(
            container_id=["a" * 64], labels=self.labels(),
            state="running", created_at=int(self.now.timestamp()) - 10,
            daemon_id="daemon-A",
        ),)
        from orchestrator.docker_execution_reconciliation import inspect_running_docker_execution_recovery
        with self.assertRaisesRegex(ValueError, "non-canonical container ID"):
            inspect_running_docker_execution_recovery(
                malformed, self.queue, expected_daemon_id="daemon-A", now=self.now,
            )

    def test_malformed_creation_time_is_rejected_without_raising(self):
        malformed = (ContainerInventoryItem(
            container_id=self.container_id, labels=self.labels(),
            state="exited", created_at=["not-an-int"],
            daemon_id="daemon-A",
        ),)
        result = plan_docker_execution_reconciliation(
            malformed, self.stopped_plan(), self.queue, now=self.now,
        )
        self.assertEqual(result.candidates, ())
        self.assertEqual(result.rejected[0].reason, "container_age_evidence_invalid")

    def test_malformed_stopped_age_is_rejected_without_raising(self):
        malformed_plan = DockerReconciliationPlan(
            daemon_id="daemon-A", dry_run=True,
            candidates=(ReconciliationCandidate(
                self.container_id, self.task_id, ["7200"],
                "stale_owned_stopped_container",
            ),), rejected=(), actions=(),
        )
        result = plan_docker_execution_reconciliation(
            self.inventory(), malformed_plan, self.queue, now=self.now,
        )
        self.assertEqual(result.candidates, ())
        self.assertEqual(result.rejected[0].reason, "container_age_evidence_invalid")

    def test_missing_generation_labels_are_rejected(self):
        result = plan_docker_execution_reconciliation(
            self.inventory(self.labels(include_all=False)), self.stopped_plan(),
            self.queue, now=self.now,
        )
        self.assertEqual(result.candidates, ())
        self.assertIn("missing_or_invalid_task_id", result.rejected[0].reason)

    def test_future_lease_or_worker_generation_is_rejected(self):
        future_lease = self.labels(lease_generation=self.claim.lease_generation + 1)
        result = plan_docker_execution_reconciliation(
            self.inventory(future_lease), self.stopped_plan(), self.queue, now=self.now,
        )
        self.assertEqual(result.rejected[0].reason, "container_lease_generation_is_ahead_of_queue")

        future_worker = self.labels(worker_generation=self.registration.generation + 1)
        result = plan_docker_execution_reconciliation(
            self.inventory(future_worker), self.stopped_plan(), self.queue, now=self.now,
        )
        self.assertEqual(result.rejected[0].reason, "container_worker_generation_is_ahead_of_registry")

    def test_missing_authoritative_task_or_worker_rows_are_rejected(self):
        self.queue._connection.execute("DELETE FROM queued_tasks WHERE task_id=?", (self.task_id,))
        self.queue._connection.commit()
        result = plan_docker_execution_reconciliation(
            self.inventory(), self.stopped_plan(), self.queue, now=self.now,
        )
        self.assertEqual(result.rejected[0].reason, "authoritative_task_row_missing")

        self.queue.enqueue(self.task_id, TASK, now=self.now)
        self.fleet._connection.execute(
            "DELETE FROM worker_presence WHERE worker_id=?", (self.worker_id,),
        )
        self.fleet._connection.commit()
        result = plan_docker_execution_reconciliation(
            self.inventory(), self.stopped_plan(), self.queue, now=self.now,
        )
        self.assertEqual(result.rejected[0].reason, "authoritative_worker_row_missing")

    def test_task_identity_mismatch_and_naive_time_fail_closed(self):
        wrong = self.labels(task_id="different-task")
        result = plan_docker_execution_reconciliation(
            self.inventory(wrong), self.stopped_plan(), self.queue, now=self.now,
        )
        self.assertEqual(result.rejected[0].reason, "execution_id_task_id_mismatch")
        with self.assertRaises(ValueError):
            plan_docker_execution_reconciliation(
                self.inventory(), self.stopped_plan(), self.queue,
                now=datetime(2026, 12, 29, 12, 0),
            )

    def test_snapshot_inspection_is_read_only(self):
        before = self.queue._connection.execute(
            "SELECT COUNT(*) FROM queue_events"
        ).fetchone()[0]
        snapshot = self.queue.inspect_execution_ownership(self.task_id, self.worker_id)
        after = self.queue._connection.execute(
            "SELECT COUNT(*) FROM queue_events"
        ).fetchone()[0]
        self.assertTrue(snapshot.task_exists)
        self.assertTrue(snapshot.worker_exists)
        self.assertEqual(before, after)



    def test_malformed_queue_state_and_task_status_are_rejected_in_stopped_reconciliation(self):
        snapshot = self.queue.inspect_execution_ownership(self.task_id, self.worker_id)
        malformed_values = (
            replace(snapshot, worker_state=[]),
            replace(snapshot, task_status=[]),
        )
        for malformed in malformed_values:
            with self.subTest(snapshot=malformed):
                with patch.object(self.queue, "inspect_execution_ownership", return_value=malformed):
                    result = plan_docker_execution_reconciliation(
                        self.inventory(), self.stopped_plan(), self.queue, now=self.now,
                    )
                self.assertEqual(result.candidates, ())
                self.assertIn(result.rejected[0].reason, (
                    "invalid_worker_registry_state", "invalid_authoritative_task_status",
                ))

    def test_malformed_queue_state_and_task_status_are_rejected_in_running_reconciliation(self):
        from orchestrator.docker_execution_reconciliation import inspect_running_docker_execution_recovery

        snapshot = self.queue.inspect_execution_ownership(self.task_id, self.worker_id)
        running = (ContainerInventoryItem(
            container_id=self.container_id, labels=self.labels(),
            state="running", created_at=int(self.now.timestamp()) - 10,
            daemon_id="daemon-A",
        ),)
        malformed_values = (
            replace(snapshot, worker_state=[]),
            replace(snapshot, task_status=[]),
        )
        for malformed in malformed_values:
            with self.subTest(snapshot=malformed):
                with patch.object(self.queue, "inspect_execution_ownership", return_value=malformed):
                    result = inspect_running_docker_execution_recovery(
                        running, self.queue, expected_daemon_id="daemon-A", now=self.now,
                    )
                self.assertEqual(result.active, ())
                self.assertEqual(result.approval_required, ())
                self.assertIn(result.rejected[0].reason, (
                    "invalid_worker_registry_state", "invalid_authoritative_task_status",
                ))


    def test_created_container_with_live_lease_requires_recovery_review(self):
        from orchestrator.docker_execution_reconciliation import inspect_running_docker_execution_recovery

        created = (ContainerInventoryItem(
            container_id=self.container_id, labels=self.labels(),
            state="created", created_at=int(self.now.timestamp()) - 10,
            daemon_id="daemon-A",
        ),)
        result = inspect_running_docker_execution_recovery(
            created, self.queue, expected_daemon_id="daemon-A", now=self.now,
        )
        self.assertEqual(result.active, ())
        self.assertEqual(len(result.approval_required), 1)
        self.assertEqual(
            result.approval_required[0].reason,
            "container_created_but_not_started_recovery_required",
        )
        self.assertEqual(result.rejected, ())
        self.assertEqual(result.actions, ())
        self.assertTrue(result.dry_run)

    def test_running_container_with_live_lease_remains_active(self):
        from orchestrator.docker_execution_reconciliation import inspect_running_docker_execution_recovery

        running = (ContainerInventoryItem(
            container_id=self.container_id, labels=self.labels(),
            state="running", created_at=int(self.now.timestamp()) - 10,
            daemon_id="daemon-A",
        ),)
        result = inspect_running_docker_execution_recovery(
            running, self.queue, expected_daemon_id="daemon-A", now=self.now,
        )
        self.assertEqual(len(result.active), 1)
        self.assertEqual(result.approval_required, ())
        self.assertEqual(result.active[0].reason, "exact_task_and_worker_generations_are_live")

    def test_running_reconciliation_rejects_unknown_and_removing_container_states(self):
        from orchestrator.docker_execution_reconciliation import inspect_running_docker_execution_recovery

        for state in ("unknown", "removing"):
            item = ContainerInventoryItem(
                container_id=self.container_id, labels=self.labels(),
                state=state, created_at=int(self.now.timestamp()) - 10,
                daemon_id="daemon-A",
            )
            result = inspect_running_docker_execution_recovery(
                (item,), self.queue, expected_daemon_id="daemon-A", now=self.now,
            )
            self.assertEqual(result.active, ())
            self.assertEqual(result.approval_required, ())
            self.assertEqual(result.rejected[0].reason, "unsupported_container_state")

    def test_running_reconciliation_ignores_only_known_terminal_container_states(self):
        from orchestrator.docker_execution_reconciliation import inspect_running_docker_execution_recovery

        items = tuple(ContainerInventoryItem(
            container_id=char * 64, labels=self.labels(), state=state,
            created_at=int(self.now.timestamp()) - 10, daemon_id="daemon-A",
        ) for char, state in (("a", "exited"), ("b", "dead")))
        result = inspect_running_docker_execution_recovery(
            items, self.queue, expected_daemon_id="daemon-A", now=self.now,
        )
        self.assertEqual(result.active, ())
        self.assertEqual(result.approval_required, ())
        self.assertEqual(result.rejected, ())

if __name__ == "__main__":
    unittest.main()
