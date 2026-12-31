import unittest
import tempfile
from datetime import datetime, timezone
from pathlib import Path

from orchestrator.docker_sandbox import (
    DockerSandboxError, DockerExecutionIdentity, build_docker_execution_identity,
    build_docker_invocation, docker_sandbox_fingerprint,
)
from orchestrator.sandbox import build_sandbox_plan
from orchestrator.task_contract import TaskSpec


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

    def test_create_attempt_id_is_bound_to_labels_and_fingerprint(self):
        identity = DockerExecutionIdentity("docker-task-1", "worker-a", 1, 1)
        attempt_id = "d" * 32
        invocation = build_docker_invocation(
            self.spec, self.plan, "/srv/work", self.image,
            execution_identity=identity, create_attempt_id=attempt_id,
        )
        self.assertIn(
            "com.furniturepro.ai-developer.create-attempt-id=" + attempt_id,
            invocation.argv,
        )
        without_attempt = build_docker_invocation(
            self.spec, self.plan, "/srv/work", self.image,
            execution_identity=identity,
        )
        self.assertNotEqual(
            docker_sandbox_fingerprint(self.spec, self.plan, invocation, "c" * 64),
            docker_sandbox_fingerprint(self.spec, self.plan, without_attempt, "c" * 64),
        )

    def test_create_attempt_id_requires_canonical_value_and_execution_identity(self):
        with self.assertRaises(DockerSandboxError):
            build_docker_invocation(
                self.spec, self.plan, "/srv/work", self.image,
                create_attempt_id="not-canonical",
            )
        with self.assertRaises(DockerSandboxError):
            build_docker_invocation(
                self.spec, self.plan, "/srv/work", self.image,
                create_attempt_id="d" * 32,
            )

    def test_requires_digest_pinned_image(self):
        with self.assertRaises(DockerSandboxError):
            build_docker_invocation(self.spec, self.plan, "/srv/work", "python:latest")

    def test_rejects_non_absolute_or_ambiguous_workspace_path(self):
        for path in (
            "relative/work", "/", "/srv/../outside", "/srv/work,ro", "/srv/work:tag",
            "/srv/./work", "/srv//work", "/srv/work/",
        ):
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


    def test_execution_identity_is_read_from_live_queue_and_worker_generations(self):
        from orchestrator.task_queue import SQLiteTaskQueue
        from orchestrator.worker_fleet import SQLiteWorkerFleet

        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / "shared.sqlite"
            queue = SQLiteTaskQueue(path)
            fleet = SQLiteWorkerFleet(path, stale_after_seconds=30)
            try:
                now = datetime.now(timezone.utc)
                registration = fleet.register("worker-identity", now=now)
                queue.enqueue(self.plan.task_id, {
                    "task": "Run scoped unit tests", "project": "AI Developer",
                    "allowed_paths": ["src/feature.py", "tests/test_feature.py"],
                }, now=now)
                claim = queue.claim_next_fenced(
                    registration.worker_id, now=now, worker_registration=registration,
                    worker_stale_after_seconds=30,
                )
                identity = build_docker_execution_identity(
                    queue, claim, registration, worker_stale_after_seconds=30, now=now,
                )
                self.assertEqual(identity.task_id, self.plan.task_id)
                self.assertEqual(identity.lease_generation, claim.lease_generation)
                invocation = build_docker_invocation(
                    self.spec, self.plan, "/srv/work", self.image,
                    execution_identity=identity,
                )
                for expected in (
                    "com.furniturepro.ai-developer.task-id=" + identity.task_id,
                    "com.furniturepro.ai-developer.worker-id=" + identity.worker_id,
                    "com.furniturepro.ai-developer.lease-generation=" + str(identity.lease_generation),
                    "com.furniturepro.ai-developer.worker-registration-generation=" + str(identity.worker_registration_generation),
                ):
                    self.assertIn(expected, invocation.argv)
            finally:
                queue.close()
                fleet.close()

    def test_execution_identity_rejects_stale_worker_generation(self):
        from orchestrator.task_queue import SQLiteTaskQueue
        from orchestrator.worker_fleet import SQLiteWorkerFleet

        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / "shared.sqlite"
            queue = SQLiteTaskQueue(path)
            fleet = SQLiteWorkerFleet(path, stale_after_seconds=30)
            try:
                now = datetime.now(timezone.utc)
                old = fleet.register("worker-stale", now=now)
                queue.enqueue(self.plan.task_id, {
                    "task": "Run scoped unit tests", "project": "AI Developer",
                    "allowed_paths": ["src/feature.py", "tests/test_feature.py"],
                }, now=now)
                claim = queue.claim_next_fenced(
                    old.worker_id, now=now, worker_registration=old,
                    worker_stale_after_seconds=30,
                )
                fleet.stop(old, now=now)
                with self.assertRaises(DockerSandboxError):
                    build_docker_execution_identity(
                        queue, claim, old, worker_stale_after_seconds=30, now=now,
                    )
            finally:
                queue.close()
                fleet.close()

    def test_execution_identity_changes_fingerprint_and_must_match_task(self):
        first = DockerExecutionIdentity("docker-task-1", "worker-a", 1, 1)
        second = DockerExecutionIdentity("docker-task-1", "worker-a", 2, 1)
        invocation = build_docker_invocation(
            self.spec, self.plan, "/srv/work", self.image, execution_identity=first,
        )
        changed = build_docker_invocation(
            self.spec, self.plan, "/srv/work", self.image, execution_identity=second,
        )
        self.assertNotEqual(
            docker_sandbox_fingerprint(self.spec, self.plan, invocation, "c" * 64),
            docker_sandbox_fingerprint(self.spec, self.plan, changed, "c" * 64),
        )
        with self.assertRaises(DockerSandboxError):
            build_docker_invocation(
                self.spec, self.plan, "/srv/work", self.image,
                execution_identity=DockerExecutionIdentity("other-task", "worker-a", 1, 1),
            )

if __name__ == "__main__":
    unittest.main()
