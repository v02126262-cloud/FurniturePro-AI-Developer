import contextlib
import io
import json
import tempfile
import unittest
from pathlib import Path

from orchestrator.approvals import ApprovalStage, SQLiteApprovalLedger, scope_fingerprint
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
        with SQLiteApprovalLedger(self.approval_path) as ledger:
            queued_spec = SQLiteTaskQueue(self.queue_path).get("task-cli").spec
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
        with self.assertRaises(ValueError):
            record_approval(
                str(self.queue_path), str(self.approval_path),
                "missing", "intake", "reviewer", "approve",
            )
        self.assertFalse(self.approval_path.exists())

    def test_cli_requires_explicit_database_paths(self):
        with contextlib.redirect_stderr(io.StringIO()):
            with self.assertRaises(SystemExit):
                main(["--task-id", "task-cli"])


if __name__ == "__main__":
    unittest.main()
