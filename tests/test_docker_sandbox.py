import unittest
from dataclasses import replace

from orchestrator.docker_sandbox import (
    DockerSandboxError, build_docker_invocation, build_worker_execution_id, build_worker_execution_id_from_claim, docker_sandbox_fingerprint,
    require_builder_issued_invocation,
)
from orchestrator.sandbox import build_sandbox_plan
from orchestrator.task_contract import TaskSpec
from orchestrator.task_queue import LeaseClaim


class DockerSandboxBuilderTests(unittest.TestCase):
    def setUp(self):
        self.spec = TaskSpec(
            "Run scoped unit tests", "AI Developer",
            ("src/feature.py", "tests/test_feature.py"),
        )
        self.plan = build_sandbox_plan(
            self.spec, "docker-task-1",
            ("python", "-m", "unittest", "tests.test_feature"),
            ("src/feature.py",), timeout_seconds=90, memory_mb=256,
        )
        self.image = "registry.example/ai-sandbox@sha256:" + "a" * 64

    def test_builds_non_executing_hardened_docker_argv(self):
        result = build_docker_invocation(
            self.spec, self.plan, "/srv/ai-workspaces/task-1", self.image,
        )
        self.assertEqual(result.argv[0:2], ("docker", "run"))
        self.assertIn("--network=none", result.argv)
        self.assertIn("--read-only", result.argv)
        self.assertIn("--cap-drop=ALL", result.argv)
        self.assertIn("--security-opt=no-new-privileges:true", result.argv)
        self.assertIn("--pull=never", result.argv)
        self.assertIn("nofile=256:256", result.argv)
        self.assertIn("fsize=10485760:10485760", result.argv)
        self.assertIn("--memory", result.argv)
        self.assertIn("--cpus", result.argv)
        entrypoint_index = result.argv.index("--entrypoint")
        self.assertEqual(result.argv[entrypoint_index + 1], "python")
        self.assertEqual(result.argv[-3:], ("-m", "unittest", "tests.test_feature"))
        self.assertEqual(len(result.writable_mounts), 1)
        self.assertIn("dst=/workspace/src/feature.py,rw", result.writable_mounts[0])

    def test_worker_execution_id_is_fenced_by_lease_generation(self):
        first = build_worker_execution_id("task-42", 4)
        second = build_worker_execution_id("task-42", 5)
        other_task = build_worker_execution_id("task-43", 4)
        self.assertNotEqual(first, second)
        self.assertNotEqual(first, other_task)
        self.assertRegex(first, r"^exec-[0-9a-f]{32}-g4$")
        with self.assertRaises(DockerSandboxError):
            build_worker_execution_id("task-42", 0)

    def test_execution_identity_comes_from_original_lease_claim(self):
        claim = LeaseClaim("task-42", "worker-a", 9, "2026-12-25T10:00:00+00:00")
        self.assertEqual(
            build_worker_execution_id_from_claim(claim),
            build_worker_execution_id("task-42", 9),
        )
        with self.assertRaises(DockerSandboxError):
            build_worker_execution_id_from_claim(object())

    def test_execution_id_is_per_attempt_and_bound_to_label_and_fingerprint(self):
        first = build_docker_invocation(
            self.spec, self.plan, "/srv/work", self.image, execution_id="docker-task-1-g4",
        )
        second = build_docker_invocation(
            self.spec, self.plan, "/srv/work", self.image, execution_id="docker-task-1-g5",
        )
        label = "com.furniturepro.ai-developer.execution-id="
        self.assertIn(label + "docker-task-1-g4", first.argv)
        self.assertIn(label + "docker-task-1-g5", second.argv)
        first_digest = docker_sandbox_fingerprint(self.spec, self.plan, first, "c" * 64)
        second_digest = docker_sandbox_fingerprint(self.spec, self.plan, second, "c" * 64)
        self.assertNotEqual(first_digest, second_digest)

    def test_execution_id_rejects_unsafe_values(self):
        for value in ("", "../escape", "task id", "x" * 129):
            with self.subTest(value=value), self.assertRaises(DockerSandboxError):
                build_docker_invocation(
                    self.spec, self.plan, "/srv/work", self.image, execution_id=value,
                )

    def test_execution_boundary_rejects_hand_built_or_replaced_invocations(self):
        invocation = build_docker_invocation(
            self.spec, self.plan, "/srv/work", self.image,
        )
        require_builder_issued_invocation(invocation)
        copied = replace(invocation)
        with self.assertRaises(DockerSandboxError):
            require_builder_issued_invocation(copied)

    def test_requires_digest_pinned_image(self):
        with self.assertRaises(DockerSandboxError):
            build_docker_invocation(self.spec, self.plan, "/srv/work", "python:latest")

    def test_rejects_non_absolute_or_ambiguous_workspace_path(self):
        for path in ("relative/work", "/", "/srv/../outside", "/srv/work,ro", "/srv/work:tag"):
            with self.subTest(path=path), self.assertRaises(DockerSandboxError):
                build_docker_invocation(self.spec, self.plan, path, self.image)

    def test_bounds_cpu_and_process_limits(self):
        with self.assertRaises(DockerSandboxError):
            build_docker_invocation(self.spec, self.plan, "/srv/work", self.image, cpu_count=8)
        with self.assertRaises(DockerSandboxError):
            build_docker_invocation(self.spec, self.plan, "/srv/work", self.image, pids_limit=1000)

    def test_never_returns_an_executor(self):
        result = build_docker_invocation(self.spec, self.plan, "/srv/work", self.image)
        self.assertFalse(hasattr(result, "run"))
        self.assertFalse(hasattr(result, "execute"))

    def test_runtime_fingerprint_binds_image_workspace_and_resource_limits(self):
        first = build_docker_invocation(self.spec, self.plan, "/srv/work-a", self.image)
        other_workspace = build_docker_invocation(self.spec, self.plan, "/srv/work-b", self.image)
        other_image = build_docker_invocation(
            self.spec, self.plan, "/srv/work-a",
            "registry.example/ai-sandbox@sha256:" + "b" * 64,
        )
        other_limits = build_docker_invocation(
            self.spec, self.plan, "/srv/work-a", self.image, cpu_count=2,
        )
        digest = docker_sandbox_fingerprint(self.spec, self.plan, first, "c" * 64)
        self.assertNotEqual(digest, docker_sandbox_fingerprint(self.spec, self.plan, other_workspace, "c" * 64))
        self.assertNotEqual(digest, docker_sandbox_fingerprint(self.spec, self.plan, other_image, "c" * 64))
        self.assertNotEqual(digest, docker_sandbox_fingerprint(self.spec, self.plan, other_limits, "c" * 64))
        self.assertNotEqual(digest, docker_sandbox_fingerprint(self.spec, self.plan, first, "d" * 64))

    def test_rejects_noncanonical_writable_paths(self):
        spec = TaskSpec("Task", "AI Developer", ("src/./feature.py",))
        plan = build_sandbox_plan(
            spec, "docker-task-2", ("python", "-m", "unittest"),
            ("src/./feature.py",), timeout_seconds=60, memory_mb=128,
        )
        with self.assertRaises(DockerSandboxError):
            build_docker_invocation(spec, plan, "/srv/work", self.image)

if __name__ == "__main__":
    unittest.main()
