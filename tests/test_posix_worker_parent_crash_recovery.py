"""POSIX supervisor-crash recovery across the queue and provider ledger.

This is a real subprocess test: the launcher process exits abruptly after the
child durably records provider dispatch intent. Linux PDEATHSIG must stop the
direct Worker; recovery must preserve the unresolved provider attempt and block
re-execution rather than automatically reissue the external request.
"""
import os
import signal
import subprocess
import sys
import tempfile
import time
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

from orchestrator.approvals import SQLiteApprovalLedger
from orchestrator.dispatcher import create_run
from orchestrator.provider_usage import SQLiteProviderUsageLedger
from orchestrator.storage import SQLiteRunStore
from orchestrator.task_contract import TaskSpec
from orchestrator.task_queue import SQLiteTaskQueue
from orchestrator.task_resume_coordinator import inspect_task_resume_state
from orchestrator.worker import run_one_iteration


@unittest.skipUnless(sys.platform.startswith("linux"), "Linux PDEATHSIG recovery only")
class PosixWorkerParentCrashRecoveryTests(unittest.TestCase):
    @staticmethod
    def process_state(pid: int) -> str | None:
        try:
            with open(f"/proc/{pid}/stat", encoding="ascii") as status:
                raw = status.read()
        except FileNotFoundError:
            return None
        return raw.rsplit(")", 1)[1].strip().split()[0]

    def test_parent_crash_after_provider_start_preserves_queue_and_blocks_reissue(self):
        project_root = str(Path(__file__).resolve().parents[1])
        task_id = "posix-parent-crash-recovery-task"
        phase = "PLAN"

        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            queue_db = root / "queue-and-runs.sqlite"
            provider_db = root / "provider.sqlite"
            ready = root / "provider-started"
            pid_file = root / "worker.pid"

            queue = SQLiteTaskQueue(queue_db)
            store = SQLiteRunStore(queue_db)
            try:
                spec = TaskSpec(
                    "Recover without replay after an abrupt POSIX supervisor crash.",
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
                expired_claim = queue.claim_next_fenced(
                    "worker-before-crash",
                    lease_seconds=30,
                    now=datetime.now(timezone.utc) - timedelta(seconds=31),
                )
                self.assertIsNotNone(expired_claim)
                phase = run.workflow.phase.value
            finally:
                store.close()
                queue.close()

            with SQLiteProviderUsageLedger(provider_db):
                pass

            # The helper is the launcher's real parent. It exits with os._exit()
            # only after the Worker has committed the durable "started" event.
            child_code = (
                "import os,sys,time\\n"
                "from orchestrator.worker_parent_death import install_linux_parent_death_signal\\n"
                "install_linux_parent_death_signal(sys.argv[1],sys.argv[2],sys.argv[3])\\n"
                "from orchestrator.provider_usage import SQLiteProviderUsageLedger\\n"
                "ledger=SQLiteProviderUsageLedger(sys.argv[4])\\n"
                "ledger.begin_request(provider_id='offline',model_id='fixture',"
                "role='SPECIALIST_ENGINEER',task_id=sys.argv[5],phase=sys.argv[6])\\n"
                "ledger.close()\\n"
                "with open(sys.argv[7],'w',encoding='ascii') as marker: marker.write('READY')\\n"
                "time.sleep(60)\\n"
            )
            helper_code = (
                "import os,subprocess,sys,time\\n"
                "from orchestrator.worker_parent_death import current_linux_parent_thread_identity\\n"
                "root,provider_db,task_id,phase,ready,pid_file,child_code=sys.argv[1:]\\n"
                "tid,start=current_linux_parent_thread_identity()\\n"
                "env=dict(os.environ); env['PYTHONPATH']=root\\n"
                "child=subprocess.Popen((sys.executable,'-c',child_code,str(os.getpid()),"
                "str(tid),str(start),provider_db,task_id,phase,ready),cwd=root,env=env,"
                "close_fds=True,start_new_session=True)\\n"
                "with open(pid_file,'w',encoding='ascii') as marker: marker.write(str(child.pid))\\n"
                "deadline=time.monotonic()+8.0\\n"
                "while time.monotonic()<deadline and not os.path.exists(ready): time.sleep(0.01)\\n"
                "if not os.path.exists(ready): os._exit(91)\\n"
                "os._exit(0)\\n"
            )
            helper_env = dict(os.environ)
            helper_env["PYTHONPATH"] = project_root
            helper = subprocess.Popen(
                (
                    sys.executable, "-c", helper_code, project_root, str(provider_db),
                    task_id, phase, str(ready), str(pid_file), child_code,
                ),
                cwd=project_root,
                env=helper_env,
                close_fds=True,
            )
            worker_pid = None
            try:
                self.assertEqual(helper.wait(timeout=12.0), 0)
                self.assertTrue(ready.exists(), "provider start was not durably recorded")
                worker_pid = int(pid_file.read_text(encoding="ascii"))
                deadline = time.monotonic() + 5.0
                while time.monotonic() < deadline:
                    state = self.process_state(worker_pid)
                    if state is None or state in {"Z", "X"}:
                        break
                    time.sleep(0.02)
                else:
                    self.fail("Direct Worker survived abrupt supervisor exit.")

                with SQLiteProviderUsageLedger(provider_db) as ledger:
                    unresolved = ledger.unresolved_requests()
                    self.assertEqual(len(unresolved), 1)
                    self.assertEqual(unresolved[0]["task_id"], task_id)
                    self.assertIsNone(unresolved[0]["terminal_event_type"])
                    events = ledger.list_request_events(task_id=task_id, phase=phase)
                    self.assertEqual([event["event_type"] for event in events], ["started"])

                report = inspect_task_resume_state(queue_db, queue_db, provider_db)
                self.assertTrue(report["ok"], report.get("issues"))
                item = next(value for value in report["items"] if value["task_id"] == task_id)
                self.assertEqual(item["classification"], "expired_lease")
                self.assertEqual(item["provider_safety"], "manual_reconciliation_required")
                self.assertEqual(
                    item["recommendation"], "manual_provider_reconciliation_no_reissue"
                )
                self.assertFalse(report["automatic_provider_retry"])

                with (
                    SQLiteTaskQueue(queue_db) as recovery_queue,
                    SQLiteRunStore(queue_db) as recovery_store,
                    SQLiteApprovalLedger(queue_db) as approvals,
                    SQLiteProviderUsageLedger(provider_db) as ledger,
                ):
                    gateway = type("RecoveryGateway", (), {"telemetry_ledger": ledger})()
                    recovery = run_one_iteration(
                        "worker-after-parent-crash", gateway, recovery_queue,
                        recovery_store, approvals,
                    )
                    self.assertEqual(recovery.outcome, "BLOCKED")
                    self.assertEqual(recovery.reason_code, "ProviderReconciliationRequired")
                    reclaimed = recovery_queue.get(task_id)
                    self.assertEqual(reclaimed.status.value, "blocked")
                    self.assertIsNone(reclaimed.worker_id)
                    self.assertIsNone(reclaimed.lease_until)
                    self.assertEqual(
                        reclaimed.lease_generation, expired_claim.lease_generation + 1
                    )
                    self.assertEqual(
                        [event.event_type for event in recovery_queue.events_for(task_id)],
                        ["enqueued", "claimed", "reclaimed", "blocked"],
                    )
                    provider_events = ledger.list_request_events(task_id=task_id, phase=phase)
                    self.assertEqual(
                        [event["event_type"] for event in provider_events], ["started"]
                    )
            finally:
                if helper.poll() is None:
                    helper.kill()
                    helper.wait(timeout=5.0)
                if worker_pid is not None:
                    try:
                        os.killpg(worker_pid, signal.SIGKILL)
                    except ProcessLookupError:
                        pass


if __name__ == "__main__":
    unittest.main()
