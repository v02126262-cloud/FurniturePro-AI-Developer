import tempfile
import unittest
from pathlib import Path

from orchestrator.approvals import ApprovalError, ApprovalStage, SQLiteApprovalLedger
from orchestrator.sandbox import build_sandbox_plan
from orchestrator.sandbox_authorization import require_docker_execution_approval
from orchestrator.sandbox_workspace import workspace_content_fingerprint
from orchestrator.task_contract import TaskSpec


class SandboxAuthorizationTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.db = Path(self.temp.name) / "approvals.sqlite"
        self.workspace = Path(self.temp.name) / "workspace"
        (self.workspace / "tests").mkdir(parents=True)
        (self.workspace / "tests" / "test_feature.py").write_text("# test\n", encoding="utf-8")
        (self.workspace / "tests").chmod(0o755)
        self.workspace.chmod(0o755)
        (self.workspace / "tests" / "test_feature.py").chmod(0o666)
        self.other_workspace = Path(self.temp.name) / "other-workspace"
        (self.other_workspace / "tests").mkdir(parents=True)
        (self.other_workspace / "tests" / "test_feature.py").write_text("# test\n", encoding="utf-8")
        (self.other_workspace / "tests").chmod(0o755)
        self.other_workspace.chmod(0o755)
        (self.other_workspace / "tests" / "test_feature.py").chmod(0o666)
        self.spec = TaskSpec("Run isolated tests", "AI Developer", ("tests/test_feature.py",))
        self.plan = build_sandbox_plan(
            self.spec, "auth-task", ("python", "-m", "unittest"),
            ("tests/test_feature.py",), timeout_seconds=60, memory_mb=128,
        )
        self.image = "registry.example/ai-sandbox@sha256:" + "a" * 64

    def tearDown(self):
        self.temp.cleanup()

    def test_requires_matching_approval_and_returns_rebuilt_invocation(self):
        with SQLiteApprovalLedger(self.db) as ledger:
            from orchestrator.docker_sandbox import build_docker_invocation, docker_sandbox_fingerprint
            invocation = build_docker_invocation(self.spec, self.plan, str(self.workspace), self.image)
            digest = docker_sandbox_fingerprint(
                self.spec, self.plan, invocation,
                workspace_content_fingerprint(self.spec, self.plan, str(self.workspace)),
            )
            ledger.record_decision(
                "auth-task", ApprovalStage.SANDBOX_EXECUTION, "operator", digest, True,
            )
            authorized = require_docker_execution_approval(
                ledger, self.spec, self.plan, str(self.workspace), self.image,
            )
            self.assertEqual(authorized.invocation, invocation)
            self.assertTrue(authorized.approval.approved)

    def test_changed_workspace_or_image_is_not_authorized(self):
        with SQLiteApprovalLedger(self.db) as ledger:
            from orchestrator.docker_sandbox import build_docker_invocation, docker_sandbox_fingerprint
            invocation = build_docker_invocation(self.spec, self.plan, str(self.workspace), self.image)
            digest = docker_sandbox_fingerprint(
                self.spec, self.plan, invocation,
                workspace_content_fingerprint(self.spec, self.plan, str(self.workspace)),
            )
            ledger.record_decision(
                "auth-task", ApprovalStage.SANDBOX_EXECUTION, "operator", digest, True,
            )
            with self.assertRaises(ApprovalError):
                require_docker_execution_approval(
                    ledger, self.spec, self.plan, str(self.other_workspace), self.image,
                )
            other_image = "registry.example/ai-sandbox@sha256:" + "b" * 64
            with self.assertRaises(ApprovalError):
                require_docker_execution_approval(
                    ledger, self.spec, self.plan, str(self.workspace), other_image,
                )

    def test_rejection_supersedes_approval(self):
        with SQLiteApprovalLedger(self.db) as ledger:
            from orchestrator.docker_sandbox import build_docker_invocation, docker_sandbox_fingerprint
            invocation = build_docker_invocation(self.spec, self.plan, str(self.workspace), self.image)
            digest = docker_sandbox_fingerprint(
                self.spec, self.plan, invocation,
                workspace_content_fingerprint(self.spec, self.plan, str(self.workspace)),
            )
            ledger.record_decision(
                "auth-task", ApprovalStage.SANDBOX_EXECUTION, "operator", digest, True,
            )
            ledger.record_decision(
                "auth-task", ApprovalStage.SANDBOX_EXECUTION, "operator", digest, False,
            )
            with self.assertRaises(ApprovalError):
                require_docker_execution_approval(
                    ledger, self.spec, self.plan, str(self.workspace), self.image,
                )


    def test_changed_file_content_invalidates_approval_at_same_path(self):
        with SQLiteApprovalLedger(self.db) as ledger:
            from orchestrator.docker_sandbox import build_docker_invocation, docker_sandbox_fingerprint
            invocation = build_docker_invocation(self.spec, self.plan, str(self.workspace), self.image)
            content_digest = workspace_content_fingerprint(self.spec, self.plan, str(self.workspace))
            digest = docker_sandbox_fingerprint(self.spec, self.plan, invocation, content_digest)
            ledger.record_decision(
                "auth-task", ApprovalStage.SANDBOX_EXECUTION, "operator", digest, True,
            )
            (self.workspace / "tests" / "test_feature.py").write_text("# changed content\n", encoding="utf-8")
            with self.assertRaises(ApprovalError):
                require_docker_execution_approval(
                    ledger, self.spec, self.plan, str(self.workspace), self.image,
                )


if __name__ == "__main__":
    unittest.main()
