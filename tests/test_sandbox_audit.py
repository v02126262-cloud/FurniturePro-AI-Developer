import os
import tempfile
import unittest
from pathlib import Path

from orchestrator.sandbox import build_sandbox_plan
from orchestrator.sandbox_audit import (
    SandboxAuditError, audit_sandbox_outputs, snapshot_workspace,
)
from orchestrator.task_contract import TaskSpec


class SandboxOutputAuditTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name) / "workspace"
        (self.root / "src").mkdir(parents=True)
        (self.root / "src" / "editable.py").write_text("before\n", encoding="utf-8")
        (self.root / "src" / "readonly.py").write_text("fixed\n", encoding="utf-8")
        os.chmod(self.root, 0o755)
        os.chmod(self.root / "src", 0o755)
        os.chmod(self.root / "src" / "editable.py", 0o666)
        os.chmod(self.root / "src" / "readonly.py", 0o444)
        self.spec = TaskSpec(
            "Audit generated changes", "AI Developer",
            ("src/editable.py", "src/readonly.py"),
        )
        self.plan = build_sandbox_plan(
            self.spec, "audit-task", ("python", "-m", "unittest"),
            ("src/editable.py",), timeout_seconds=30, memory_mb=128,
        )

    def tearDown(self):
        self.temp.cleanup()

    def test_accepts_changes_only_to_approved_writable_files(self):
        before = snapshot_workspace(self.spec, self.plan, str(self.root))
        (self.root / "src" / "editable.py").write_text("after\n", encoding="utf-8")
        result = audit_sandbox_outputs(self.spec, self.plan, str(self.root), before)
        self.assertEqual(result.changed_files, ("src/editable.py",))

    def test_rejects_mutation_of_read_only_file(self):
        before = snapshot_workspace(self.spec, self.plan, str(self.root))
        target = self.root / "src" / "readonly.py"
        os.chmod(target, 0o666)
        target.write_text("tampered\n", encoding="utf-8")
        os.chmod(target, 0o444)
        with self.assertRaises(SandboxAuditError):
            audit_sandbox_outputs(self.spec, self.plan, str(self.root), before)

    def test_rejects_added_files(self):
        before = snapshot_workspace(self.spec, self.plan, str(self.root))
        (self.root / "src" / "extra.py").write_text("unexpected\n", encoding="utf-8")
        with self.assertRaises(SandboxAuditError):
            audit_sandbox_outputs(self.spec, self.plan, str(self.root), before)

    def test_rejects_replaced_writable_file_symlink(self):
        before = snapshot_workspace(self.spec, self.plan, str(self.root))
        target = self.root / "src" / "editable.py"
        target.unlink()
        target.symlink_to(self.root / "src" / "readonly.py")
        with self.assertRaises(SandboxAuditError):
            audit_sandbox_outputs(self.spec, self.plan, str(self.root), before)


if __name__ == "__main__":
    unittest.main()
