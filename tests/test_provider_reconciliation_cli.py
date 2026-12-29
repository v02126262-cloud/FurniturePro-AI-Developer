from concurrent.futures import ThreadPoolExecutor
import os
import subprocess
import sys
import tempfile
import textwrap
import threading
from unittest.mock import patch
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
            queue.block_claim(
                claim,
                reason="Provider request outcome requires manual reconciliation; no duplicate request was sent.",
            )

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

    def test_replay_resumes_queue_requeue_after_attestation_was_committed(self):
        task_id = "reconcile-replay"
        self.make_blocked_task(task_id)
        attempt = self.make_ambiguous_attempt(task_id)
        with SQLiteProviderUsageLedger(self.provider_db) as ledger:
            ledger.reconcile_request(
                attempt, actor_id="operator-1",
                resolution="confirmed_not_received", evidence_ref="provider-case-replay",
            )

        result = reconcile_provider_attempt(
            str(self.provider_db), str(self.queue_db), attempt,
            "operator-1", "confirmed_not_received", "provider-case-replay",
        )
        self.assertTrue(result["task_requeued"])
        self.assertEqual(result["task_status"], "pending")
        with SQLiteTaskQueue(self.queue_db) as queue:
            self.assertEqual(queue.get(task_id).status, QueueStatus.PENDING)
            self.assertEqual(
                sum(event.event_type == "requeued" for event in queue.events_for(task_id)),
                1,
            )

    def test_replay_after_queue_requeue_does_not_append_duplicate_event(self):
        task_id = "reconcile-repeat"
        self.make_blocked_task(task_id)
        attempt = self.make_ambiguous_attempt(task_id)
        args = (
            str(self.provider_db), str(self.queue_db), attempt,
            "operator-1", "confirmed_not_received", "provider-case-repeat",
        )
        first = reconcile_provider_attempt(*args)
        second = reconcile_provider_attempt(*args)
        self.assertTrue(first["task_requeued"])
        self.assertTrue(second["task_requeued"])
        self.assertEqual(second["task_status"], "pending")
        with SQLiteTaskQueue(self.queue_db) as queue:
            self.assertEqual(
                sum(event.event_type == "requeued" for event in queue.events_for(task_id)),
                1,
            )

    def test_replay_with_different_attestation_is_rejected(self):
        task_id = "reconcile-conflict"
        self.make_blocked_task(task_id)
        attempt = self.make_ambiguous_attempt(task_id)
        with SQLiteProviderUsageLedger(self.provider_db) as ledger:
            ledger.reconcile_request(
                attempt, actor_id="operator-1",
                resolution="confirmed_not_received", evidence_ref="provider-case-original",
            )
        with self.assertRaisesRegex(ValueError, "different reconciliation attestation"):
            reconcile_provider_attempt(
                str(self.provider_db), str(self.queue_db), attempt,
                "operator-2", "confirmed_not_received", "provider-case-changed",
            )
        with SQLiteTaskQueue(self.queue_db) as queue:
            self.assertEqual(queue.get(task_id).status, QueueStatus.BLOCKED)

    def test_confirmed_not_received_replay_rejects_contradictory_provider_response(self):
        task_id = "reconcile-contradiction"
        self.make_blocked_task(task_id)
        with SQLiteProviderUsageLedger(self.provider_db) as ledger:
            attempt = ledger.begin_request(
                provider_id="offline", model_id="fixture", role="SPECIALIST_ENGINEER",
                task_id=task_id, phase="SPECIALIST_WORK",
            )
            ledger.reconcile_request(
                attempt, actor_id="operator-1",
                resolution="confirmed_not_received", evidence_ref="provider-case-conflict",
            )
            started = ledger.request_attempt(attempt)[0]
            ledger._connection.execute(
                "INSERT INTO provider_request_events "
                "(attempt_id,occurred_at,provider_id,model_id,role,task_id,phase,event_type) "
                "VALUES(?,?,?,?,?,?,?,'response_received')",
                (
                    attempt, "2026-12-29T00:00:20+00:00",
                    started["provider_id"], started["model_id"], started["role"],
                    started["task_id"], started["phase"],
                ),
            )
            ledger._connection.commit()
        with self.assertRaisesRegex(ValueError, "contradicts confirmed_not_received"):
            reconcile_provider_attempt(
                str(self.provider_db), str(self.queue_db), attempt,
                "operator-1", "confirmed_not_received", "provider-case-conflict",
            )
        with SQLiteTaskQueue(self.queue_db) as queue:
            self.assertEqual(queue.get(task_id).status, QueueStatus.BLOCKED)

    def test_old_attestation_cannot_requeue_task_after_a_newer_attempt_exists(self):
        task_id = "reconcile-superseded"
        self.make_blocked_task(task_id)
        old_attempt = self.make_ambiguous_attempt(task_id)
        with SQLiteProviderUsageLedger(self.provider_db) as ledger:
            ledger.reconcile_request(
                old_attempt, actor_id="operator-1",
                resolution="confirmed_not_received", evidence_ref="provider-case-old",
            )
        with SQLiteTaskQueue(self.queue_db) as queue:
            queue.requeue(task_id, "manual-admin", reason="separately approved manual retry")
            claim = queue.claim_next_fenced("worker-b")
            queue.block_claim(
                claim,
                reason="Provider request outcome requires manual reconciliation; no duplicate request was sent.",
            )
        new_attempt = self.make_ambiguous_attempt(task_id)
        self.assertNotEqual(old_attempt, new_attempt)

        result = reconcile_provider_attempt(
            str(self.provider_db), str(self.queue_db), old_attempt,
            "operator-1", "confirmed_not_received", "provider-case-old",
        )
        self.assertFalse(result["task_requeued"])
        self.assertEqual(result["task_status"], "superseded_attempt")
        with SQLiteTaskQueue(self.queue_db) as queue:
            self.assertEqual(queue.get(task_id).status, QueueStatus.BLOCKED)

    def test_unrelated_block_reason_is_not_requeued_by_provider_attestation(self):
        task_id = "reconcile-other-block"
        with SQLiteTaskQueue(self.queue_db) as queue:
            queue.enqueue(task_id, {
                "task": "Recover a task after a provider interruption.",
                "project": "AI Developer",
                "allowed_paths": ["orchestrator/worker.py"],
            })
            claim = queue.claim_next_fenced("worker-a")
            queue.block_claim(claim, reason="Unrelated policy failure.")
        attempt = self.make_ambiguous_attempt(task_id)
        result = reconcile_provider_attempt(
            str(self.provider_db), str(self.queue_db), attempt,
            "operator-1", "confirmed_not_received", "provider-case-other",
        )
        self.assertFalse(result["task_requeued"])
        self.assertEqual(result["task_status"], "blocked")
        with SQLiteTaskQueue(self.queue_db) as queue:
            self.assertEqual(queue.get(task_id).status, QueueStatus.BLOCKED)

    def test_concurrent_identical_reconciliation_replays_append_one_queue_event(self):
        task_id = "reconcile-concurrent"
        self.make_blocked_task(task_id)
        attempt = self.make_ambiguous_attempt(task_id)
        barrier = threading.Barrier(2)
        thread_state = threading.local()
        original_events_for = SQLiteTaskQueue.events_for

        def synchronized_events_for(queue, current_task_id):
            events = original_events_for(queue, current_task_id)
            if current_task_id == task_id and not getattr(thread_state, "waited", False):
                thread_state.waited = True
                barrier.wait(timeout=5)
            return events

        def reconcile():
            return reconcile_provider_attempt(
                str(self.provider_db), str(self.queue_db), attempt,
                "operator-1", "confirmed_not_received", "provider-case-concurrent",
            )

        with patch.object(SQLiteTaskQueue, "events_for", synchronized_events_for):
            with ThreadPoolExecutor(max_workers=2) as executor:
                results = list(executor.map(lambda _: reconcile(), range(2)))

        self.assertTrue(all(result["task_requeued"] for result in results))
        self.assertTrue(all(result["task_status"] == "pending" for result in results))
        with SQLiteProviderUsageLedger(self.provider_db) as ledger:
            self.assertEqual(len(ledger.list_reconciliations()), 1)
        with SQLiteTaskQueue(self.queue_db) as queue:
            self.assertEqual(queue.get(task_id).status, QueueStatus.PENDING)
            self.assertEqual(
                sum(event.event_type == "requeued" for event in queue.events_for(task_id)),
                1,
            )

    def test_process_crash_after_attestation_commit_can_resume_queue_requeue(self):
        task_id = "reconcile-process-crash"
        self.make_blocked_task(task_id)
        attempt = self.make_ambiguous_attempt(task_id)
        script = textwrap.dedent(
            """
            import os
            import sys
            from orchestrator.provider_usage import SQLiteProviderUsageLedger

            with SQLiteProviderUsageLedger(sys.argv[1]) as ledger:
                ledger.reconcile_request(
                    sys.argv[2], actor_id="operator-crash",
                    resolution="confirmed_not_received",
                    evidence_ref="provider-case-process-crash",
                )
            os._exit(23)
            """
        )
        completed = subprocess.run(
            [sys.executable, "-c", script, str(self.provider_db), attempt],
            cwd=Path(__file__).resolve().parents[1],
            capture_output=True,
            text=True,
            timeout=15,
        )
        self.assertEqual(completed.returncode, 23, completed.stderr)
        with SQLiteProviderUsageLedger(self.provider_db) as ledger:
            self.assertEqual(len(ledger.list_reconciliations()), 1)
        with SQLiteTaskQueue(self.queue_db) as queue:
            self.assertEqual(queue.get(task_id).status, QueueStatus.BLOCKED)

        result = reconcile_provider_attempt(
            str(self.provider_db), str(self.queue_db), attempt,
            "operator-crash", "confirmed_not_received", "provider-case-process-crash",
        )
        self.assertTrue(result["task_requeued"])
        self.assertEqual(result["task_status"], "pending")
        with SQLiteTaskQueue(self.queue_db) as queue:
            self.assertEqual(queue.get(task_id).status, QueueStatus.PENDING)
            self.assertEqual(
                sum(event.event_type == "requeued" for event in queue.events_for(task_id)),
                1,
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
