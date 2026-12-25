import tempfile
import unittest
from pathlib import Path

from orchestrator.sandbox import build_sandbox_plan
from orchestrator.sandbox_manifest import build_sandbox_manifest
from orchestrator.task_contract import TaskSpec


class SandboxManifestTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name) / "workspace"
        (self.root / "src").mkdir(parents=True)
        (self.root / "src" / "app.py").write_text("print(1)\\n", encoding="utf-8")
        self.root.chmod(0o755)
        (self.root / "src").chmod(0o755)
        (self.root / "src" / "app.py").chmod(0o666)
        self.spec = TaskSpec("Run a bounded check", "AI Developer", ("src/app.py",))
        self.plan = build_sandbox_plan(
            self.spec, "manifest-task", ("python", "-m", "unittest"),
            ("src/app.py",), timeout_seconds=60, memory_mb=128,
        )
        self.image = "registry.example/ai-sandbox@sha256:" + "a" * 64

    def tearDown(self):
        self.temp.cleanup()

    def test_builds_reviewable_manifest_without_execution(self):
        manifest = build_sandbox_manifest(
            self.spec, self.plan, str(self.root), self.image,
            execution_id="manifest-task-attempt-7",
        )
        payload = manifest.to_dict()
        self.assertEqual(payload["task_id"], "manifest-task")
        self.assertEqual(payload["execution_id"], "manifest-task-attempt-7")
        self.assertEqual(payload["image_digest"], self.image)
        self.assertEqual(payload["docker_argv"][0:2], ["docker", "run"])
        self.assertEqual(payload["writable_files"], [str(self.root / "src" / "app.py")])
        self.assertEqual(payload["command"], ["python", "-m", "unittest"])
        self.assertEqual(payload["resource_limits"]["file_size_limit_bytes"], 10 * 1024 * 1024)
        self.assertFalse(payload["execution_started"])
        self.assertEqual(len(payload["approval_fingerprint"]), 64)
        self.assertEqual(len(payload["workspace_content_sha256"]), 64)

    def test_manifest_fingerprint_changes_after_source_edit(self):
        first = build_sandbox_manifest(self.spec, self.plan, str(self.root), self.image)
        (self.root / "src" / "app.py").write_text("print(2)\\n", encoding="utf-8")
        second = build_sandbox_manifest(self.spec, self.plan, str(self.root), self.image)
        self.assertNotEqual(first.approval_fingerprint, second.approval_fingerprint)


if __name__ == "__main__":
    unittest.main()
