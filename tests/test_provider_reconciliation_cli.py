import tempfile
import unittest
from pathlib import Path

from orchestrator.provider_usage import SQLiteProviderUsageLedger
from orchestrator.task_queue import QueueStatus, SQLiteTaskQueue
from orchestrator.reconcile_provider_request import reconcile_provider_attempt


class ProviderReconciliationCommandTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        root = Path(self.temp.name)
        self.provider_db = root / "provider.sqlite"
        self.queue_db = root / "queue.sqlite"

    def tearDown(self):
        self.temp.cleanup()

    def make_blocked_task(self, task_id):
        with SQLiteTaskQueue(self.queue_db) as queue:
            queue.enqueue(task_id, {
                "task": "Recover a task after a provider interruption.",
                "project": "AI Developer",
                "allowed_paths": ["orchestrator/worker.py"],
            })
            claim = queue.claim_next_fenced("worker-a")
            queue.block_claim(claim, reason="provider reconciliation required")

    def make_ambiguous_attempt(self, task_id=None):
        with SQLiteProviderUsageLedger(self.provider_db) as ledger:
            attempt = ledger.begin_request(
                provider_id="offline", model_id="fixture", role="SPECIALIST_ENGINEER",
                task_id=task_id, phase="SPECIALIST_WORK" if task_id else None,
            )
            ledger.finish_request(attempt, "transport_error_unknown")
            return attempt

    def test_confirmed_not_received_requeues_only_the_blocked_task(self):
        task_id = "reconcile-task"
        self.make_blocked_task(task_id)
        attempt = self.make_ambiguous_attempt(task_id)
        result = reconcile_provider_attempt(
            str(self.provider_db), str(self.queue_db), attempt,
            "operator-1", "confirmed_not_received", "provider-case-101",
        )
        self.assertTrue(result["task_requeued"])
        self.assertEqual(result["task_status"], "pending")
        self.assertFalse(result["provider_call_issued"])
        with SQLiteTaskQueue(self.queue_db) as queue:
            self.assertEqual(queue.get(task_id).status, QueueStatus.PENDING)
            self.assertEqual(queue.events_for(task_id)[-1].event_type, "requeued")

    def test_existing_attestation_can_finish_queue_requeue_after_crash(self):
        task_id = "reconcile-crash-gap"
        self.make_blocked_task(task_id)
        attempt = self.make_ambiguous_attempt(task_id)

        # Simulate a process crash after the provider journal commits the
        # attestation but before the separate queue database is updated.
        with SQLiteProviderUsageLedger(self.provider_db) as ledger:
            ledger.reconcile_request(
                attempt, actor_id="operator-1",
                resolution="confirmed_not_received",
                evidence_ref="provider-case-106",
            )

        result = reconcile_provider_attempt(
            str(self.provider_db), str(self.queue_db), attempt,
            "operator-1", "confirmed_not_received", "provider-case-106",
        )
        self.assertTrue(result["reconciliation_reused"])
        self.assertTrue(result["task_requeued"])
        self.assertEqual(result["task_status"], "pending")
        with SQLiteTaskQueue(self.queue_db) as queue:
            self.assertEqual(queue.get(task_id).status, QueueStatus.PENDING)

    def test_existing_attestation_rejects_conflicting_retry(self):
        attempt = self.make_ambiguous_attempt()
        with SQLiteProviderUsageLedger(self.provider_db) as ledger:
            ledger.reconcile_request(
                attempt, actor_id="operator-1",
                resolution="confirmed_not_received",
                evidence_ref="provider-case-107",
            )
        with self.assertRaisesRegex(ValueError, "different reconciliation attestation"):
            reconcile_provider_attempt(
                str(self.provider_db), str(self.queue_db), attempt,
                "operator-2", "confirmed_received", "provider-case-108",
            )

    def test_confirmed_received_never_requeues_or_reissues(self):
        task_id = "reconcile-received"
        self.make_blocked_task(task_id)
        attempt = self.make_ambiguous_attempt(task_id)
        result = reconcile_provider_attempt(
            str(self.provider_db), str(self.queue_db), attempt,
            "operator-1", "confirmed_received", "provider-case-102",
        )
        self.assertFalse(result["task_requeued"])
        self.assertEqual(result["task_status"], "not_checked")
        self.assertFalse(result["provider_call_issued"])
        with SQLiteTaskQueue(self.queue_db) as queue:
            self.assertEqual(queue.get(task_id).status, QueueStatus.BLOCKED)

    def test_indeterminate_result_leaves_task_blocked(self):
        task_id = "reconcile-indeterminate"
        self.make_blocked_task(task_id)
        attempt = self.make_ambiguous_attempt(task_id)
        result = reconcile_provider_attempt(
            str(self.provider_db), str(self.queue_db), attempt,
            "operator-1", "indeterminate", "provider-case-103",
        )
        self.assertFalse(result["task_requeued"])
        with SQLiteTaskQueue(self.queue_db) as queue:
            self.assertEqual(queue.get(task_id).status, QueueStatus.BLOCKED)

    def test_unscoped_legacy_attempt_cannot_requeue_any_task(self):
        attempt = self.make_ambiguous_attempt()
        result = reconcile_provider_attempt(
            str(self.provider_db), str(self.queue_db), attempt,
            "operator-1", "confirmed_not_received", "provider-case-104",
        )
        self.assertFalse(result["task_requeued"])
        self.assertEqual(result["task_status"], "unscoped")

    def test_known_provider_rejection_cannot_be_reconciled_again(self):
        with SQLiteProviderUsageLedger(self.provider_db) as ledger:
            attempt = ledger.begin_request(
                provider_id="offline", model_id="fixture", role="QA",
                task_id="rejected", phase="QA",
            )
            ledger.finish_request(attempt, "provider_rejected")
            with self.assertRaisesRegex(ValueError, "does not need reconciliation"):
                ledger.reconcile_request(
                    attempt, actor_id="operator-1",
                    resolution="confirmed_not_received", evidence_ref="provider-case-105",
                )


if __name__ == "__main__":
    unittest.main()
