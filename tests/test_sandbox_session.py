import tempfile
import unittest
from pathlib import Path

from orchestrator.sandbox import build_sandbox_plan
from orchestrator.sandbox_session import prepare_sandbox_session
from orchestrator.task_contract import TaskSpec
from orchestrator.task_queue import LeaseClaim


class PreparedSandboxSessionTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.source = Path(self.temp.name) / "source"
        (self.source / "src").mkdir(parents=True)
        (self.source / "src" / "app.py").write_text("print(1)\\n", encoding="utf-8")
        (self.source / ".env").write_text("SECRET=do-not-stage", encoding="utf-8")
        self.spec = TaskSpec("Run a bounded check", "AI Developer", ("src/app.py",))
        self.plan = build_sandbox_plan(
            self.spec, "session-task", ("python", "-m", "unittest"),
            ("src/app.py",), timeout_seconds=60, memory_mb=128,
        )
        self.image = "registry.example/ai-sandbox@sha256:" + "a" * 64

    def tearDown(self):
        self.temp.cleanup()

    def test_prepares_private_scoped_workspace_and_manifest(self):
        with prepare_sandbox_session(self.spec, self.plan, str(self.source), self.image) as session:
            root = Path(session.workspace_root)
            self.assertTrue((root / "src" / "app.py").is_file())
            self.assertFalse((root / ".env").exists())
            self.assertEqual(session.manifest.workspace_root, str(root))
            self.assertEqual(session.to_dict()["staging_root"], str(root))
            self.assertFalse(session.to_dict()["execution_started"])

    def test_session_derives_execution_id_from_original_lease_claim(self):
        claim = LeaseClaim(
            "session-task", "worker-a", 12, "2026-12-25T10:00:00+00:00",
        )
        with prepare_sandbox_session(
            self.spec, self.plan, str(self.source), self.image, lease_claim=claim,
        ) as session:
            self.assertEqual(session.manifest.execution_id[-4:], "-g12")
            self.assertNotEqual(session.manifest.execution_id, self.plan.task_id)

    def test_session_rejects_ambiguous_identity_inputs(self):
        claim = LeaseClaim(
            "session-task", "worker-a", 12, "2026-12-25T10:00:00+00:00",
        )
        with self.assertRaises(ValueError):
            prepare_sandbox_session(
                self.spec, self.plan, str(self.source), self.image,
                execution_id="manual-id", lease_claim=claim,
            )

    def test_session_cleanup_removes_private_workspace(self):
        session = prepare_sandbox_session(self.spec, self.plan, str(self.source), self.image)
        staged = Path(session.workspace_root)
        self.assertTrue(staged.exists())
        session.cleanup()
        self.assertFalse(staged.exists())


if __name__ == "__main__":
    unittest.main()
