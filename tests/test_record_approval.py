import contextlib
import io
import json
import tempfile
import unittest
from pathlib import Path

from orchestrator.approvals import ApprovalError, ApprovalStage, SQLiteApprovalLedger, scope_fingerprint
from orchestrator.record_approval import main, record_approval
from orchestrator.task_queue import SQLiteTaskQueue


TASK = {
    "project": "AI Developer",
    "task": "Review a bounded task",
    "allowed_paths": ["orchestrator/review.py"],
}


class RecordApprovalCliTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.queue_path = self.root / "queue.sqlite"
        self.approval_path = self.root / "approvals.sqlite"
        self.workspace_root = self.root / "workspace"
        (self.workspace_root / "orchestrator").mkdir(parents=True)
        (self.workspace_root / "orchestrator" / "review.py").write_text("# review\\n", encoding="utf-8")
        self.workspace_root.chmod(0o755)
        (self.workspace_root / "orchestrator").chmod(0o755)
        (self.workspace_root / "orchestrator" / "review.py").chmod(0o666)
        with SQLiteTaskQueue(self.queue_path) as queue:
            queue.enqueue("task-cli", TASK)

    def tearDown(self):
        self.temp.cleanup()

    def test_records_approval_for_exact_queued_task(self):
        result = record_approval(
            str(self.queue_path), str(self.approval_path),
            "task-cli", "intake", "local-reviewer", "approve",
        )
        self.assertEqual(result["decision"], "approved")
        self.assertFalse(result["execution_started"])
        with SQLiteTaskQueue(self.queue_path) as queue:
            queued_spec = queue.get("task-cli").spec
        with SQLiteApprovalLedger(self.approval_path) as ledger:
            self.assertTrue(
                ledger.is_approved(
                    "task-cli", ApprovalStage.INTAKE, scope_fingerprint(queued_spec)
                )
            )

    def test_cli_prints_auditable_result(self):
        output = io.StringIO()
        with contextlib.redirect_stdout(output):
            code = main([
                "--queue-database", str(self.queue_path),
                "--approval-database", str(self.approval_path),
                "--task-id", "task-cli",
                "--stage", "plan",
                "--actor-id", "reviewer",
                "--decision", "reject",
            ])
        self.assertEqual(code, 0)
        self.assertEqual(json.loads(output.getvalue())["decision"], "rejected")

    def test_missing_task_is_not_approved(self):
        with self.assertRaises(ApprovalError):
            record_approval(
                str(self.queue_path), str(self.approval_path),
                "missing", "intake", "reviewer", "approve",
            )
        self.assertFalse(self.approval_path.exists())

    def test_cli_requires_explicit_database_paths(self):
        with contextlib.redirect_stderr(io.StringIO()):
            with self.assertRaises(SystemExit):
                main(["--task-id", "task-cli"])

    def test_cli_accepts_explicit_sandbox_execution_approval(self):
        result = record_approval(
            str(self.queue_path), str(self.approval_path),
            "task-cli", "sandbox_execution", "local-operator", "approve",
            {
                "argv": ["python", "-m", "unittest"],
                "write_paths": ["orchestrator/review.py"],
                "timeout_seconds": 90,
                "memory_mb": 256,
                "image_digest": "registry.example/ai-sandbox@sha256:" + "a" * 64,
                "workspace_root": str(self.workspace_root),
                "cpu_count": 1,
                "pids_limit": 64,
            },
        )
        self.assertEqual(result["stage"], "sandbox_execution")
        self.assertFalse(result["execution_started"])

    def test_sandbox_execution_approval_requires_an_exact_plan(self):
        with self.assertRaises(ApprovalError):
            record_approval(
                str(self.queue_path), str(self.approval_path),
                "task-cli", "sandbox_execution", "local-operator", "approve",
            )

    def test_cli_loads_bounded_plan_file_for_sandbox_execution_approval(self):
        plan_path = self.root / "sandbox-plan.json"
        plan_path.write_text(json.dumps({
                "argv": ["python", "-m", "unittest"],
                "write_paths": ["orchestrator/review.py"],
                "timeout_seconds": 90,
                "memory_mb": 256,
                "image_digest": "registry.example/ai-sandbox@sha256:" + "a" * 64,
                "workspace_root": str(self.workspace_root),
                "cpu_count": 1,
                "pids_limit": 64,
            }), encoding="utf-8")
        output = io.StringIO()
        with contextlib.redirect_stdout(output):
            code = main([
                "--queue-database", str(self.queue_path),
                "--approval-database", str(self.approval_path),
                "--task-id", "task-cli",
                "--stage", "sandbox_execution",
                "--actor-id", "local-operator",
                "--decision", "approve",
                "--sandbox-plan-file", str(plan_path),
            ])
        self.assertEqual(code, 0)
        result = json.loads(output.getvalue())
        self.assertEqual(result["approval_fingerprint_kind"], "docker_runtime")
        self.assertFalse(result["execution_started"])

    def test_sandbox_approval_is_invalidated_by_image_or_workspace_change(self):
        other_workspace = self.root / "other-workspace"
        (other_workspace / "orchestrator").mkdir(parents=True)
        (other_workspace / "orchestrator" / "review.py").write_text("# changed\n", encoding="utf-8")
        other_workspace.chmod(0o755)
        (other_workspace / "orchestrator").chmod(0o755)
        (other_workspace / "orchestrator" / "review.py").chmod(0o666)
        runtime = {
            "argv": ["python", "-m", "unittest"],
            "write_paths": ["orchestrator/review.py"],
            "timeout_seconds": 90,
            "memory_mb": 256,
            "image_digest": "registry.example/ai-sandbox@sha256:" + "a" * 64,
            "workspace_root": str(self.workspace_root),
            "cpu_count": 1,
            "pids_limit": 64,
        }
        approved = record_approval(
            str(self.queue_path), str(self.approval_path), "task-cli",
            "sandbox_execution", "operator", "approve", runtime,
        )
        changed = dict(runtime, workspace_root=str(other_workspace))
        reapproved = record_approval(
            str(self.queue_path), str(self.approval_path), "task-cli",
            "sandbox_execution", "operator", "approve", changed,
        )
        self.assertNotEqual(approved["scope_digest"], reapproved["scope_digest"])
        with SQLiteApprovalLedger(self.approval_path) as ledger:
            self.assertFalse(ledger.is_approved(
                "task-cli", ApprovalStage.SANDBOX_EXECUTION, approved["scope_digest"]
            ))
            self.assertTrue(ledger.is_approved(
                "task-cli", ApprovalStage.SANDBOX_EXECUTION, reapproved["scope_digest"]
            ))

if __name__ == "__main__":
    unittest.main()
