import unittest

from orchestrator.sandbox import (
    SandboxPolicy, SandboxPolicyError, build_sandbox_plan, sandbox_plan_fingerprint,
)
from orchestrator.task_contract import TaskSpec


class SandboxPolicyTests(unittest.TestCase):
    def setUp(self):
        self.spec = TaskSpec(
            "Validate a feature safely", "AI Developer",
            ("src/feature.py", "tests/test_feature.py"),
        )

    def test_builds_bounded_plan_without_execution(self):
        plan = build_sandbox_plan(
            self.spec, "sandbox-task-1",
            ("python", "-m", "unittest", "tests.test_feature"),
            ("src/feature.py", "tests/test_feature.py"),
        )
        self.assertEqual(plan.timeout_seconds, 120)
        self.assertEqual(plan.memory_mb, 512)
        self.assertEqual(plan.file_size_limit_bytes, 10 * 1024 * 1024)
        self.assertFalse(plan.network_enabled)
        self.assertFalse(plan.shell_enabled)
        self.assertEqual(plan.argv[0], "python")

    def test_rejects_unlisted_command(self):
        with self.assertRaises(SandboxPolicyError):
            build_sandbox_plan(
                self.spec, "sandbox-task-2",
                ("python", "-c", "print('not allowed')"), (),
            )

    def test_rejects_write_outside_approved_scope(self):
        with self.assertRaises(SandboxPolicyError):
            build_sandbox_plan(
                self.spec, "sandbox-task-3",
                ("python", "-m", "compileall", "src"),
                ("../outside.py",),
            )

    def test_rejects_shell_and_network_policy_relaxation(self):
        with self.assertRaises(SandboxPolicyError):
            SandboxPolicy(shell_enabled=True)
        with self.assertRaises(SandboxPolicyError):
            SandboxPolicy(network_enabled=True)

    def test_rejects_unsafe_or_unbounded_argv(self):
        for argv in (
            (),
            ("python", "-m", "unittest", "line\nfeed"),
            ("python", "-m", "unittest", "x" * 513),
        ):
            with self.subTest(argv=argv), self.assertRaises(SandboxPolicyError):
                build_sandbox_plan(self.spec, "sandbox-task-4", argv, ())

    def test_rejects_resource_limits_above_policy(self):
        with self.assertRaises(SandboxPolicyError):
            build_sandbox_plan(
                self.spec, "sandbox-task-5",
                ("python", "-m", "unittest"),
                (), timeout_seconds=121,
            )
        with self.assertRaises(SandboxPolicyError):
            build_sandbox_plan(
                self.spec, "sandbox-task-6",
                ("python", "-m", "unittest"),
                (), memory_mb=513,
            )

    def test_rejects_duplicate_writable_paths(self):
        with self.assertRaises(SandboxPolicyError):
            build_sandbox_plan(
                self.spec, "sandbox-task-7",
                ("python", "-m", "unittest"),
                ("src/feature.py", "src/feature.py"),
            )

    def test_plan_is_data_only_and_does_not_execute(self):
        plan = build_sandbox_plan(
            self.spec, "sandbox-task-8",
            ("python", "-m", "unittest"), (),
        )
        self.assertFalse(hasattr(plan, "run"))
        self.assertFalse(hasattr(plan, "execute"))

    def test_rejects_shell_executable_even_with_custom_allowlist(self):
        with self.assertRaises(SandboxPolicyError):
            SandboxPolicy(allowed_argv_prefixes=(("bash", "-c"),))
        custom = SandboxPolicy(allowed_argv_prefixes=(("python", "-m", "unittest"),))
        with self.assertRaises(SandboxPolicyError):
            build_sandbox_plan(
                self.spec, "sandbox-task-9", ("sh", "-c", "echo unsafe"), (), custom,
            )

    def test_rejects_unsafe_task_id_and_non_text_paths(self):
        with self.assertRaises(SandboxPolicyError):
            build_sandbox_plan(
                self.spec, "../outside", ("python", "-m", "unittest"), (),
            )
        with self.assertRaises(SandboxPolicyError):
            build_sandbox_plan(
                self.spec, "sandbox-task-10", ("python", "-m", "unittest"), ([],),
            )

    def test_execution_approval_fingerprint_changes_with_command_or_limits(self):
        first = build_sandbox_plan(
            self.spec, "sandbox-task-11",
            ("python", "-m", "unittest", "tests.test_feature"), (),
        )
        changed_command = build_sandbox_plan(
            self.spec, "sandbox-task-11",
            ("python", "-m", "unittest", "tests.test_other"), (),
        )
        changed_limit = build_sandbox_plan(
            self.spec, "sandbox-task-11",
            ("python", "-m", "unittest", "tests.test_feature"), (),
            timeout_seconds=60,
        )
        first_digest = sandbox_plan_fingerprint(self.spec, first)
        self.assertNotEqual(
            first_digest, sandbox_plan_fingerprint(self.spec, changed_command)
        )
        self.assertNotEqual(
            first_digest, sandbox_plan_fingerprint(self.spec, changed_limit)
        )


if __name__ == "__main__":
    unittest.main()
