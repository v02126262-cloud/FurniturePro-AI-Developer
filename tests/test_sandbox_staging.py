import os
import tempfile
import unittest
from unittest import mock
from pathlib import Path

from orchestrator.sandbox import build_sandbox_plan
from orchestrator.sandbox_staging import WorkspaceStagingError, stage_allowed_files
from orchestrator.sandbox_workspace import verify_workspace_mounts
from orchestrator.task_contract import TaskSpec


class ScopedWorkspaceStagingTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.source = Path(self.temp.name) / "source"
        (self.source / "src").mkdir(parents=True)
        (self.source / "src" / "app.py").write_text("print(1)\\n", encoding="utf-8")
        (self.source / "src" / "helper.py").write_text("VALUE = 1\\n", encoding="utf-8")
        (self.source / ".env").write_text("SECRET=never-copy\\n", encoding="utf-8")
        self.spec = TaskSpec(
            "Update app", "AI Developer", ("src/app.py", "src/helper.py"),
        )
        self.plan = build_sandbox_plan(
            self.spec, "stage-task", ("python", "-m", "unittest"),
            ("src/app.py",), timeout_seconds=60, memory_mb=128,
        )

    def tearDown(self):
        self.temp.cleanup()

    def test_copies_only_explicitly_scoped_files_and_sets_permissions(self):
        with stage_allowed_files(self.spec, self.plan, str(self.source)) as staged:
            root = Path(staged.root)
            self.assertTrue((root / "src" / "app.py").is_file())
            self.assertTrue((root / "src" / "helper.py").is_file())
            self.assertFalse((root / ".env").exists())
            self.assertEqual((root / "src" / "app.py").stat().st_mode & 0o777, 0o666)
            self.assertEqual((root / "src" / "helper.py").stat().st_mode & 0o777, 0o444)
            verified = verify_workspace_mounts(self.spec, self.plan, staged.root)
            self.assertEqual(verified.writable_files, (str(root / "src" / "app.py"),))

    def test_rejects_symlink_source_file(self):
        linked = self.source / "src" / "linked.py"
        try:
            linked.symlink_to(self.source / "src" / "app.py")
        except (OSError, NotImplementedError):
            self.skipTest("Symlinks are unavailable on this platform")
        spec = TaskSpec("Task", "AI Developer", ("src/linked.py",))
        plan = build_sandbox_plan(
            spec, "stage-task", ("python", "-m", "unittest"),
            ("src/linked.py",), timeout_seconds=60, memory_mb=128,
        )
        with self.assertRaises(WorkspaceStagingError):
            stage_allowed_files(spec, plan, str(self.source))

    def test_rejects_hardlinked_source_file(self):
        linked = self.source / "src" / "hard.py"
        try:
            os.link(self.source / "src" / "app.py", linked)
        except OSError:
            self.skipTest("Hard links are unavailable on this platform")
        spec = TaskSpec("Task", "AI Developer", ("src/hard.py",))
        plan = build_sandbox_plan(
            spec, "stage-task", ("python", "-m", "unittest"),
            ("src/hard.py",), timeout_seconds=60, memory_mb=128,
        )
        with self.assertRaises(WorkspaceStagingError):
            stage_allowed_files(spec, plan, str(self.source))

    def test_rejects_symlink_in_source_directory_chain(self):
        alias = self.source / "alias"
        try:
            alias.symlink_to(self.source / "src", target_is_directory=True)
        except (OSError, NotImplementedError):
            self.skipTest("Symlinks are unavailable on this platform")
        spec = TaskSpec("Task", "AI Developer", ("alias/app.py",))
        plan = build_sandbox_plan(
            spec, "stage-task", ("python", "-m", "unittest"),
            ("alias/app.py",), timeout_seconds=60, memory_mb=128,
        )
        with self.assertRaises(WorkspaceStagingError):
            stage_allowed_files(spec, plan, str(self.source))

    def test_rejects_source_file_mutation_during_copy(self):
        source_file = self.source / "src" / "app.py"
        real_read = os.read
        mutated = False

        def mutate_after_first_read(fd, size):
            nonlocal mutated
            chunk = real_read(fd, size)
            if chunk and not mutated:
                mutated = True
                with source_file.open("ab") as target:
                    target.write(b"# concurrent mutation\\n")
            return chunk

        with mock.patch(
            "orchestrator.sandbox_staging.os.read",
            side_effect=mutate_after_first_read,
        ):
            with self.assertRaises(WorkspaceStagingError):
                stage_allowed_files(self.spec, self.plan, str(self.source))

        self.assertTrue(mutated)

    def test_rejects_same_size_source_mutation_during_copy(self):
        source_file = self.source / "src" / "app.py"
        original_size = source_file.stat().st_size
        real_read = os.read
        mutated = False

        def mutate_after_first_read(fd, size):
            nonlocal mutated
            chunk = real_read(fd, size)
            if chunk and not mutated:
                mutated = True
                with source_file.open("r+b") as target:
                    target.seek(0)
                    target.write(b"X")
                    target.flush()
            return chunk

        with mock.patch(
            "orchestrator.sandbox_staging.os.read",
            side_effect=mutate_after_first_read,
        ):
            with self.assertRaises(WorkspaceStagingError):
                stage_allowed_files(self.spec, self.plan, str(self.source))

        self.assertTrue(mutated)
        self.assertEqual(source_file.stat().st_size, original_size)

    def test_staged_workspace_is_removed_on_context_exit(self):
        with stage_allowed_files(self.spec, self.plan, str(self.source)) as staged:
            staged_path = Path(staged.root)
            self.assertTrue(staged_path.exists())
        self.assertFalse(staged_path.exists())


if __name__ == "__main__":
    unittest.main()
