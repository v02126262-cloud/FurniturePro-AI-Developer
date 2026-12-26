import os
import tempfile
import unittest
from pathlib import Path

from orchestrator.sandbox import build_sandbox_plan
from orchestrator.sandbox_workspace import (
    WorkspaceValidationError, verify_workspace_mounts, workspace_content_fingerprint,
)
from orchestrator.task_contract import TaskSpec


class SandboxWorkspacePreflightTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name) / "workspace"
        self.root.mkdir()
        (self.root / "src").mkdir()
        (self.root / "src" / "feature.py").write_text("# safe\n", encoding="utf-8")
        os.chmod(self.root, 0o755)
        os.chmod(self.root / "src", 0o755)
        os.chmod(self.root / "src" / "feature.py", 0o666)
        self.spec = TaskSpec("Edit a bounded file", "AI Developer", ("src/feature.py",))
        self.plan = build_sandbox_plan(
            self.spec, "workspace-task", ("python", "-m", "unittest"),
            ("src/feature.py",), timeout_seconds=60, memory_mb=128,
        )

    def tearDown(self):
        self.temp.cleanup()

    def test_accepts_existing_regular_file_within_real_workspace(self):
        result = verify_workspace_mounts(self.spec, self.plan, str(self.root))
        self.assertEqual(result.root, str(self.root))
        self.assertEqual(result.writable_files, (str(self.root / "src" / "feature.py"),))

    def test_rejects_missing_file_and_directory_mounts(self):
        missing_spec = TaskSpec("Edit missing file", "AI Developer", ("src/missing.py",))
        missing_plan = build_sandbox_plan(
            missing_spec, "workspace-task", ("python", "-m", "unittest"),
            ("src/missing.py",), timeout_seconds=60, memory_mb=128,
        )
        with self.assertRaises(WorkspaceValidationError):
            verify_workspace_mounts(missing_spec, missing_plan, str(self.root))
        directory_spec = TaskSpec("Edit directory", "AI Developer", ("src",))
        directory_plan = build_sandbox_plan(
            directory_spec, "workspace-task", ("python", "-m", "unittest"),
            ("src",), timeout_seconds=60, memory_mb=128,
        )
        with self.assertRaises(WorkspaceValidationError):
            verify_workspace_mounts(directory_spec, directory_plan, str(self.root))

    def test_rejects_symlink_writable_file(self):
        isolated = Path(self.temp.name) / "symlink-workspace"
        (isolated / "src").mkdir(parents=True)
        outside = Path(self.temp.name) / "outside.py"
        outside.write_text("# outside\n", encoding="utf-8")
        try:
            (isolated / "src" / "linked.py").symlink_to(outside)
        except (OSError, NotImplementedError):
            self.skipTest("Symlinks are unavailable on this platform")
        isolated.chmod(0o755)
        (isolated / "src").chmod(0o755)
        spec = TaskSpec("Edit linked file", "AI Developer", ("src/linked.py",))
        plan = build_sandbox_plan(
            spec, "workspace-task", ("python", "-m", "unittest"),
            ("src/linked.py",), timeout_seconds=60, memory_mb=128,
        )
        with self.assertRaises(WorkspaceValidationError):
            verify_workspace_mounts(spec, plan, str(isolated))

    def test_rejects_hardlinked_writable_file(self):
        isolated = Path(self.temp.name) / "hardlink-workspace"
        (isolated / "src").mkdir(parents=True)
        outside = Path(self.temp.name) / "outside-hardlink.py"
        outside.write_text("# outside\n", encoding="utf-8")
        try:
            os.link(outside, isolated / "src" / "hardlink.py")
        except OSError:
            self.skipTest("Hard links are unavailable on this platform")
        isolated.chmod(0o755)
        (isolated / "src").chmod(0o755)
        spec = TaskSpec("Edit hardlinked file", "AI Developer", ("src/hardlink.py",))
        plan = build_sandbox_plan(
            spec, "workspace-task", ("python", "-m", "unittest"),
            ("src/hardlink.py",), timeout_seconds=60, memory_mb=128,
        )
        with self.assertRaises(WorkspaceValidationError):
            verify_workspace_mounts(spec, plan, str(isolated))

    def test_rejects_symlink_workspace_root(self):
        alias = self.root.parent / "workspace-link"
        try:
            alias.symlink_to(self.root, target_is_directory=True)
        except (OSError, NotImplementedError):
            self.skipTest("Symlinks are unavailable on this platform")
        with self.assertRaises(WorkspaceValidationError):
            verify_workspace_mounts(self.spec, self.plan, str(alias))


    def test_rejects_unlisted_files_and_directories(self):
        (self.root / ".env").write_text("SECRET=hidden", encoding="utf-8")
        with self.assertRaises(WorkspaceValidationError):
            verify_workspace_mounts(self.spec, self.plan, str(self.root))
        (self.root / ".env").unlink()
        (self.root / "unlisted").mkdir()
        with self.assertRaises(WorkspaceValidationError):
            verify_workspace_mounts(self.spec, self.plan, str(self.root))


    def test_workspace_content_fingerprint_changes_when_file_bytes_change(self):
        first = workspace_content_fingerprint(self.spec, self.plan, str(self.root))
        (self.root / "src" / "feature.py").write_text("# changed bytes\n", encoding="utf-8")
        second = workspace_content_fingerprint(self.spec, self.plan, str(self.root))
        self.assertNotEqual(first, second)


    def test_rejects_unexpected_file_permissions(self):
        target = self.root / "src" / "feature.py"
        os.chmod(target, 0o600)
        with self.assertRaises(WorkspaceValidationError):
            verify_workspace_mounts(self.spec, self.plan, str(self.root))


if __name__ == "__main__":
    unittest.main()
