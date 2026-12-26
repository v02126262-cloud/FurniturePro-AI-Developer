import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path

from orchestrator.approvals import ApprovalStage
from orchestrator.postgresql_approvals import PostgreSQLApprovalLedger
from orchestrator.sandbox import build_sandbox_plan
from orchestrator.sandbox_authorization import require_docker_execution_approval
from orchestrator.sandbox_session import prepare_sandbox_session
from orchestrator.task_contract import TaskSpec


class Cursor:
    def __init__(self, connection):
        self.connection = connection
        self.row = None

    def execute(self, sql, params=()):
        normalized = " ".join(sql.lower().split())
        if normalized.startswith("select approval_id,task_id,stage"):
            self.connection.params = params
            self.row = self.connection.row

    def fetchone(self):
        return self.row

    def close(self):
        pass


class Connection:
    def __init__(self, row):
        self.row = row
        self.params = None
        self.closed = False

    def cursor(self):
        return Cursor(self)

    def close(self):
        self.closed = True


class PostgreSQLSandboxApprovalTests(unittest.TestCase):
    def test_postgresql_approval_store_can_authorize_sandbox_manifest(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            source = root / "source"
            (source / "src").mkdir(parents=True)
            (source / "src" / "app.py").write_text("print('ok')\\n", encoding="utf-8")
            spec = TaskSpec("Run test", "AI Developer", ("src/app.py",))
            plan = build_sandbox_plan(
                spec, "pg-sandbox-approval", ("python", "-m", "unittest"),
                ("src/app.py",), timeout_seconds=30, memory_mb=128,
            )
            image = "registry.example/sandbox@sha256:" + "a" * 64
            with prepare_sandbox_session(spec, plan, str(source), image) as session:
                digest = session.manifest.approval_fingerprint
                row = (
                    7, plan.task_id, ApprovalStage.SANDBOX_EXECUTION.value,
                    "postgres-reviewer", digest, True, datetime.now(timezone.utc),
                )
                connection = Connection(row)
                ledger = PostgreSQLApprovalLedger(lambda: connection)
                result = require_docker_execution_approval(
                    ledger, spec, plan, session.workspace_root, image,
                )
                self.assertEqual(result.approval.scope_digest, digest)
                self.assertTrue(result.approval.approved)
                self.assertTrue(connection.closed)
                self.assertEqual(
                    connection.params,
                    (plan.task_id, ApprovalStage.SANDBOX_EXECUTION.value),
                )


if __name__ == "__main__":
    unittest.main()
