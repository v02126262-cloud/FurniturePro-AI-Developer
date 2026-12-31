"""Build a hardened Docker invocation without launching it.

This is a command builder, not a sandbox runtime. A trusted launcher must still
verify approval, inspect the workspace for symlinks, enforce wall-clock and
output/file-count limits, and invoke Docker in a controlled environment.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
import hashlib
import json
import re
from pathlib import PurePosixPath

from .sandbox import SandboxPlan, SandboxPolicyError, build_sandbox_plan
from .task_queue import LeaseClaim, QueueError, SQLiteTaskQueue
from .worker_fleet import WorkerRegistration
from .task_contract import TaskSpec

_IMAGE_DIGEST = re.compile(r"^[A-Za-z0-9._/-]+@sha256:[0-9a-f]{64}$")
_SAFE_HOST_PATH = re.compile(r"^/[A-Za-z0-9_./ -]+$")
_SAFE_RELATIVE_PATH = re.compile(r"^[A-Za-z0-9_./ -]+$")


class DockerSandboxError(ValueError):
    """Raised when a Docker sandbox invocation cannot be safely constructed."""


@dataclass(frozen=True)
class DockerExecutionIdentity:
    """Task and two generation fences attached to one sandbox attempt."""
    task_id: str
    worker_id: str
    lease_generation: int
    worker_registration_generation: int

    def __post_init__(self):
        if not isinstance(self.task_id, str) or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]{0,63}", self.task_id):
            raise DockerSandboxError("Execution identity requires a canonical task ID.")
        if (not isinstance(self.worker_id, str) or not self.worker_id
                or len(self.worker_id) > 100
                or any(ord(ch) < 33 or ord(ch) > 126 for ch in self.worker_id)):
            raise DockerSandboxError("Execution identity requires a canonical worker ID.")
        for name, value in (("lease_generation", self.lease_generation),
                            ("worker_registration_generation", self.worker_registration_generation)):
            if not isinstance(value, int) or isinstance(value, bool) or value < 1:
                raise DockerSandboxError(f"{name} must be a positive integer.")


def build_docker_execution_identity(
    queue: SQLiteTaskQueue, claim: LeaseClaim, registration: WorkerRegistration,
    *, worker_stale_after_seconds: int, now: datetime | None = None,
) -> DockerExecutionIdentity:
    """Create identity labels only after both live SQLite fences are verified."""
    if not isinstance(queue, SQLiteTaskQueue):
        raise DockerSandboxError("A live SQLiteTaskQueue is required to verify execution identity.")
    if not isinstance(claim, LeaseClaim) or not isinstance(registration, WorkerRegistration):
        raise DockerSandboxError("Exact LeaseClaim and WorkerRegistration values are required.")
    try:
        queue.assert_fenced_claim(
            claim, registration,
            worker_stale_after_seconds=worker_stale_after_seconds, now=now,
        )
    except QueueError as exc:
        raise DockerSandboxError("Task or Worker Fleet generation is not currently valid.") from exc
    return DockerExecutionIdentity(
        task_id=claim.task_id, worker_id=claim.worker_id,
        lease_generation=claim.lease_generation,
        worker_registration_generation=registration.generation,
    )


@dataclass(frozen=True)
class DockerSandboxInvocation:
    argv: tuple[str, ...]
    image: str
    workspace_mount: str
    writable_mounts: tuple[str, ...]
    workspace_root: str
    cpu_count: int
    pids_limit: int
    execution_identity: DockerExecutionIdentity | None = None
    create_attempt_id: str | None = None


def _container_path(relative: str) -> str:
    path = PurePosixPath(relative)
    if (
        path.is_absolute() or not path.parts
        or any(part in {"", ".", ".."} for part in relative.split("/"))
        or path.as_posix() != relative
        or not _SAFE_RELATIVE_PATH.fullmatch(relative)
    ):
        raise DockerSandboxError("Writable paths must be normalized relative workspace paths.")
    return "/workspace/" + path.as_posix()


def build_docker_invocation(
    spec: TaskSpec,
    plan: SandboxPlan,
    workspace_root: str,
    image_digest: str,
    *,
    cpu_count: int = 1,
    pids_limit: int = 64,
    execution_identity: DockerExecutionIdentity | None = None,
    create_attempt_id: str | None = None,
) -> DockerSandboxInvocation:
    """Create a hardened docker run argv tuple; never starts Docker."""
    if not isinstance(spec, TaskSpec) or not isinstance(plan, SandboxPlan):
        raise DockerSandboxError("A validated TaskSpec and SandboxPlan are required.")
    if execution_identity is not None:
        if not isinstance(execution_identity, DockerExecutionIdentity):
            raise DockerSandboxError("A validated DockerExecutionIdentity is required.")
        if execution_identity.task_id != plan.task_id:
            raise DockerSandboxError("Execution identity task_id differs from the sandbox plan.")
    if create_attempt_id is not None:
        if (not isinstance(create_attempt_id, str)
                or not re.fullmatch(r"[0-9a-f]{32}", create_attempt_id)):
            raise DockerSandboxError("create_attempt_id must be 32 lowercase hexadecimal characters.")
        if execution_identity is None:
            raise DockerSandboxError("A create attempt ID requires a generation-fenced execution identity.")
    try:
        canonical = build_sandbox_plan(
            spec, plan.task_id, plan.argv, plan.write_paths,
            timeout_seconds=plan.timeout_seconds, memory_mb=plan.memory_mb,
        )
    except (SandboxPolicyError, TypeError) as exc:
        raise DockerSandboxError("SandboxPlan does not satisfy the canonical sandbox policy.") from exc
    if canonical != plan:
        raise DockerSandboxError("SandboxPlan differs from the canonical sandbox policy result.")
    if not _IMAGE_DIGEST.fullmatch(image_digest):
        raise DockerSandboxError("The sandbox image must be pinned by an immutable sha256 digest.")
    if (
        not isinstance(workspace_root, str)
        or not workspace_root.startswith("/")
        or not _SAFE_HOST_PATH.fullmatch(workspace_root)
        or PurePosixPath(workspace_root).as_posix() != workspace_root
        or ".." in PurePosixPath(workspace_root).parts
        or len(PurePosixPath(workspace_root).parts) < 2
    ):
        raise DockerSandboxError("workspace_root must be a normalized absolute POSIX path without commas or special characters.")
    if not isinstance(cpu_count, int) or isinstance(cpu_count, bool) or not 1 <= cpu_count <= 4:
        raise DockerSandboxError("cpu_count must be an integer from 1 to 4.")
    if not isinstance(pids_limit, int) or isinstance(pids_limit, bool) or not 16 <= pids_limit <= 256:
        raise DockerSandboxError("pids_limit must be an integer from 16 to 256.")
    if plan.network_enabled or plan.shell_enabled:
        raise DockerSandboxError("Network and shell access must remain disabled.")
    if any(path not in spec.allowed_paths for path in plan.write_paths):
        raise DockerSandboxError("Every writable path must belong to the approved task scope.")

    root = workspace_root.rstrip("/") or "/"
    workspace_mount = f"type=bind,src={root},dst=/workspace,readonly"
    writable_mounts: list[str] = []
    for relative in plan.write_paths:
        destination = _container_path(relative)
        source = root.rstrip("/") + "/" + relative
        if not _SAFE_HOST_PATH.fullmatch(source):
            raise DockerSandboxError("A writable host path contains unsupported characters.")
        writable_mounts.append(f"type=bind,src={source},dst={destination},rw")

    memory = f"{plan.memory_mb}m"
    args = [
        "docker", "run", "--rm",
        "--network=none", "--read-only", "--cap-drop=ALL",
        "--security-opt=no-new-privileges:true",
        "--pull=never",
        "--pids-limit", str(pids_limit),
        "--memory", memory, "--memory-swap", memory,
        "--cpus", str(cpu_count), "--user", "65532:65532",
        "--ulimit", "nofile=256:256",
        "--ulimit", f"fsize={plan.file_size_limit_bytes}:{plan.file_size_limit_bytes}",
        "--label", "com.furniturepro.ai-developer.managed=true",
        "--label", "com.furniturepro.ai-developer.execution-id=" + plan.task_id,
        "--label", "com.furniturepro.ai-developer.namespace=worker-sandbox-v1",
        "--workdir", "/workspace",
        "--entrypoint", plan.argv[0],
        "--tmpfs", f"/tmp:rw,noexec,nosuid,nodev,size={min(plan.memory_mb, 128)}m",
        "--mount", workspace_mount,
    ]
    if create_attempt_id is not None:
        workdir_index = args.index("--workdir")
        args[workdir_index:workdir_index] = [
            "--label",
            "com.furniturepro.ai-developer.create-attempt-id=" + create_attempt_id,
        ]
    if execution_identity is not None:
        identity_labels = (
            ("task-id", execution_identity.task_id),
            ("worker-id", execution_identity.worker_id),
            ("lease-generation", str(execution_identity.lease_generation)),
            ("worker-registration-generation", str(execution_identity.worker_registration_generation)),
        )
        for label_name, label_value in identity_labels:
            args_label = "com.furniturepro.ai-developer." + label_name + "=" + label_value
            # Insert before --workdir; labels are metadata only, never authorization.
            workdir_index = args.index("--workdir")
            args[workdir_index:workdir_index] = ["--label", args_label]
    for mount in writable_mounts:
        args.extend(("--mount", mount))
    args.append(image_digest)
    args.extend(plan.argv[1:])
    return DockerSandboxInvocation(
        argv=tuple(args), image=image_digest, workspace_mount=workspace_mount,
        writable_mounts=tuple(writable_mounts), workspace_root=root,
        cpu_count=cpu_count, pids_limit=pids_limit,
        execution_identity=execution_identity,
        create_attempt_id=create_attempt_id,
    )


def docker_invocation_fingerprint(invocation: DockerSandboxInvocation) -> str:
    """Return a canonical SHA-256 digest of the exact immutable Docker invocation."""
    if not isinstance(invocation, DockerSandboxInvocation):
        raise DockerSandboxError("A DockerSandboxInvocation is required.")
    payload = {
        "argv": list(invocation.argv),
        "image": invocation.image,
        "workspace_mount": invocation.workspace_mount,
        "writable_mounts": list(invocation.writable_mounts),
        "workspace_root": invocation.workspace_root,
        "cpu_count": invocation.cpu_count,
        "pids_limit": invocation.pids_limit,
        "execution_identity": (
            None if invocation.execution_identity is None else {
                "task_id": invocation.execution_identity.task_id,
                "worker_id": invocation.execution_identity.worker_id,
                "lease_generation": invocation.execution_identity.lease_generation,
                "worker_registration_generation": invocation.execution_identity.worker_registration_generation,
            }
        ),
        "create_attempt_id": invocation.create_attempt_id,
    }
    encoded = json.dumps(payload, ensure_ascii=True, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def docker_sandbox_fingerprint(
    spec: TaskSpec, plan: SandboxPlan, invocation: DockerSandboxInvocation,
    workspace_content_digest: str,
) -> str:
    """Hash the task, command, image digest, workspace, and generated security args."""
    if not isinstance(invocation, DockerSandboxInvocation):
        raise DockerSandboxError("A DockerSandboxInvocation is required.")
    if not isinstance(workspace_content_digest, str) or not re.fullmatch(r"[0-9a-f]{64}", workspace_content_digest):
        raise DockerSandboxError("A workspace content SHA-256 digest is required.")
    expected = build_docker_invocation(
        spec, plan, invocation.workspace_root, invocation.image,
        cpu_count=invocation.cpu_count, pids_limit=invocation.pids_limit,
        execution_identity=invocation.execution_identity,
        create_attempt_id=invocation.create_attempt_id,
    )
    if expected != invocation:
        raise DockerSandboxError("Docker invocation differs from the canonical hardened command.")
    payload = {
        "project": spec.project,
        "task": spec.task,
        "allowed_paths": list(spec.allowed_paths),
        "plan_argv": list(plan.argv),
        "write_paths": list(plan.write_paths),
        "timeout_seconds": plan.timeout_seconds,
        "memory_mb": plan.memory_mb,
        "output_limit_bytes": plan.output_limit_bytes,
        "file_limit": plan.file_limit,
        "file_size_limit_bytes": plan.file_size_limit_bytes,
        "network_enabled": plan.network_enabled,
        "shell_enabled": plan.shell_enabled,
        "image_digest": invocation.image,
        "workspace_root": invocation.workspace_root,
        "workspace_content_digest": workspace_content_digest,
        "docker_argv": list(invocation.argv),
        "create_attempt_id": invocation.create_attempt_id,
        "execution_identity": (None if invocation.execution_identity is None else {
            "task_id": invocation.execution_identity.task_id,
            "worker_id": invocation.execution_identity.worker_id,
            "lease_generation": invocation.execution_identity.lease_generation,
            "worker_registration_generation": invocation.execution_identity.worker_registration_generation,
        }),
    }
    encoded = json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()
