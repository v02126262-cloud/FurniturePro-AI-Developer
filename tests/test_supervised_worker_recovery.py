import os
import sys
import tempfile
import unittest
from pathlib import Path
from datetime import datetime, timedelta, timezone

from orchestrator.dispatcher import create_run
from orchestrator.approvals import SQLiteApprovalLedger
from orchestrator.process_supervisor import supervise_process
from orchestrator.provider_usage import SQLiteProviderUsageLedger
from orchestrator.storage import SQLiteRunStore
from orchestrator.subprocess_launcher import PosixSubprocessLauncher
from orchestrator.task_contract import TaskSpec
from orchestrator.task_queue import SQLiteTaskQueue
from orchestrator.task_resume_coordinator import inspect_task_resume_state
from orchestrator.worker import run_one_iteration


@unittest.skipUnless(os.name == "posix", "process-group supervision is POSIX-only")
class SupervisedWorkerCrashRecoveryTests(unittest.TestCase):
    def test_killed_child_leaves_ambiguous_provider_attempt_for_manual_reconciliation(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            queue_db = root / "queue-and-runs.sqlite"
            provider_db = root / "provider.sqlite"
            task_id = "crashed-child-task"

            queue = SQLiteTaskQueue(queue_db)
            store = SQLiteRunStore(queue_db)
            try:
                spec = TaskSpec(
                    "Recover safely after a worker process crash.",
                    "AI Developer",
                    ("orchestrator/worker.py",),
                )
                run = create_run(spec, task_id)
                store.save(run)
                queue.enqueue(task_id, {
                    "task": spec.task,
                    "project": spec.project,
                    "allowed_paths": list(spec.allowed_paths),
                })
                # Simulate the crashed worker's lease having expired before
                # another worker polls the durable queue.
                crashed_claim = queue.claim_next_fenced(
                    "worker-crashed",
                    lease_seconds=30,
                    now=datetime.now(timezone.utc) - timedelta(seconds=31),
                )
                self.assertIsNotNone(crashed_claim)
            finally:
                store.close()
                queue.close()

            with SQLiteProviderUsageLedger(provider_db):
                pass

            # This child durably records that a provider request started, then
            # remains alive until the supervisor kills its entire process group.
            child_code = (
                "import sys,time; "
                "from orchestrator.provider_usage import SQLiteProviderUsageLedger; "
                "ledger=SQLiteProviderUsageLedger(sys.argv[1]); "
                "ledger.begin_request(provider_id='offline', model_id='fixture', "
                "role='SPECIALIST_ENGINEER', task_id=sys.argv[2], phase=sys.argv[3]); "
                "ledger.close(); print('request-started', flush=True); time.sleep(30)"
            )
            project_root = str(Path(__file__).resolve().parents[1])
            launcher = PosixSubprocessLauncher(
                cwd=project_root,
                environment={"PYTHONPATH": project_root},
            )
            result = supervise_process(
                (sys.executable, "-c", child_code, str(provider_db), task_id,
                 run.workflow.phase.value),
                launcher,
                timeout_seconds=3.0,
                output_limit_bytes=1024,
                termination_grace_seconds=0.2,
                poll_interval_seconds=0.01,
            )

            self.assertTrue(result.timed_out)
            self.assertTrue(result.terminated)
            self.assertIn(b"request-started", result.stdout)

            with SQLiteProviderUsageLedger(provider_db) as ledger:
                unresolved = ledger.unresolved_requests()
                self.assertEqual(len(unresolved), 1)
                self.assertEqual(unresolved[0]["task_id"], task_id)
                self.assertIsNone(unresolved[0]["terminal_event_type"])

            report = inspect_task_resume_state(
                queue_db, queue_db, provider_db,
            )
            self.assertTrue(report["ok"], report.get("issues"))
            item = next(value for value in report["items"] if value["task_id"] == task_id)
            self.assertEqual(item["classification"], "expired_lease")
            self.assertEqual(item["provider_safety"], "manual_reconciliation_required")
            self.assertEqual(
                item["recommendation"],
                "manual_provider_reconciliation_no_reissue",
            )
            self.assertFalse(report["automatic_provider_retry"])

            # The next worker can reclaim the expired lease, but the normal
            # worker entry point must block it before any provider invocation.
            with SQLiteTaskQueue(queue_db) as recovery_queue, \
                    SQLiteRunStore(queue_db) as recovery_store, \
                    SQLiteApprovalLedger(queue_db) as approvals, \
                    SQLiteProviderUsageLedger(provider_db) as ledger:
                gateway = type("RecoveryGateway", (), {"telemetry_ledger": ledger})()
                recovery = run_one_iteration(
                    "worker-recovery",
                    gateway,
                    recovery_queue,
                    recovery_store,
                    approvals,
                )

                self.assertEqual(recovery.outcome, "BLOCKED")
                self.assertEqual(
                    recovery.reason_code, "ProviderReconciliationRequired"
                )
                reclaimed = recovery_queue.get(task_id)
                self.assertEqual(reclaimed.status.value, "blocked")
                # Blocking clears ownership; journal and generation prove reclaim.
                self.assertIsNone(reclaimed.worker_id)
                self.assertIsNone(reclaimed.lease_until)
                self.assertEqual(
                    reclaimed.lease_generation,
                    crashed_claim.lease_generation + 1,
                )
                self.assertEqual(
                    [event.event_type for event in recovery_queue.events_for(task_id)],
                    ["enqueued", "claimed", "reclaimed", "blocked"],
                )
                provider_events = ledger.list_request_events(
                    task_id=task_id, phase=run.workflow.phase.value
                )
                self.assertEqual(
                    [event["event_type"] for event in provider_events],
                    ["started"],
                )


if __name__ == "__main__":
    unittest.main()
