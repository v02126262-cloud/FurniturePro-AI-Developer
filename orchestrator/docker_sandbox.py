"""Build a hardened Docker invocation without launching it.

This is a command builder, not a sandbox runtime. A trusted launcher must still
verify approval, inspect the workspace for symlinks, enforce wall-clock and
output/file-count limits, and invoke Docker in a controlled environment.
"""
from __future__ import annotations

from dataclasses import dataclass, field
import hashlib
import json
import re
from pathlib import PurePosixPath

from .sandbox import SandboxPlan, SandboxPolicyError, build_sandbox_plan
from .task_contract import TaskSpec
from .task_queue import LeaseClaim

_IMAGE_DIGEST = re.compile(r"^[A-Za-z0-9._/-]+@sha256:[0-9a-f]{64}$")
_SAFE_HOST_PATH = re.compile(r"^/[A-Za-z0-9_./ -]+$")
_SAFE_RELATIVE_PATH = re.compile(r"^[A-Za-z0-9_./ -]+$")
_EXECUTION_ID = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")
_BUILDER_SEAL = object()


def build_worker_execution_id(task_id: str, lease_generation: int) -> str:
    """Return a bounded, collision-resistant identity for one fenced worker attempt."""
    if not isinstance(task_id, str) or not task_id.strip():
        raise DockerSandboxError("A non-empty task ID is required for worker execution identity.")
    if isinstance(lease_generation, bool) or not isinstance(lease_generation, int) or lease_generation < 1:
        raise DockerSandboxError("Worker lease generation must be a positive integer.")
    task_digest = hashlib.sha256(task_id.encode("utf-8")).hexdigest()[:32]
    return f"exec-{task_digest}-g{lease_generation}"



def build_worker_execution_id_from_claim(claim: LeaseClaim) -> str:
    """Derive sandbox identity only from the original generation-bearing queue claim."""
    if not isinstance(claim, LeaseClaim):
        raise DockerSandboxError("The original generation-bearing LeaseClaim is required.")
    return build_worker_execution_id(claim.task_id, claim.lease_generation)


class DockerSandboxError(ValueError):
    """Raised when a Docker sandbox invocation cannot be safely constructed."""


@dataclass(frozen=True)
class DockerSandboxInvocation:
    argv: tuple[str, ...]
    image: str
    execution_id: str
    workspace_mount: str
    writable_mounts: tuple[str, ...]
    workspace_root: str
    cpu_count: int
    pids_limit: int
    _builder_seal: object = field(default=None, init=False, repr=False, compare=False)
    _plan_binding: str = field(default="", init=False, repr=False, compare=False)
    _timeout_seconds: int = field(default=0, init=False, repr=False, compare=False)
    _output_limit_bytes: int = field(default=0, init=False, repr=False, compare=False)


def require_builder_issued_invocation(
    invocation: DockerSandboxInvocation, *, plan: SandboxPlan | None = None,
    timeout_seconds: int | float | None = None,
    output_limit_bytes: int | None = None,
) -> None:
    """Reject hand-built records and plans different from the one used by the builder.

    The seal and plan binding prevent accidental or untrusted data construction
    from being mistaken for a canonical command. They are not approval tokens
    or protection against arbitrary malicious code already running in-process.
    """
    if not isinstance(invocation, DockerSandboxInvocation) or invocation._builder_seal is not _BUILDER_SEAL:
        raise DockerSandboxError("A Docker invocation produced by the canonical builder is required.")
    if plan is not None:
        if not isinstance(plan, SandboxPlan):
            raise DockerSandboxError("A validated SandboxPlan is required.")
        from .docker_execution import _plan_binding
        if invocation._plan_binding != _plan_binding(plan):
            raise DockerSandboxError("SandboxPlan differs from the plan used to build this Docker invocation.")
    if timeout_seconds is not None and (
        isinstance(timeout_seconds, bool)
        or not isinstance(timeout_seconds, (int, float))
        or timeout_seconds != invocation._timeout_seconds
    ):
        raise DockerSandboxError("Execution timeout differs from the timeout bound to this Docker invocation.")
    if output_limit_bytes is not None and (
        isinstance(output_limit_bytes, bool)
        or not isinstance(output_limit_bytes, int)
        or output_limit_bytes != invocation._output_limit_bytes
    ):
        raise DockerSandboxError("Output limit differs from the limit bound to this Docker invocation.")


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
    execution_id: str | None = None,
) -> DockerSandboxInvocation:
    """Create a hardened docker run argv tuple; never starts Docker."""
    if not isinstance(spec, TaskSpec) or not isinstance(plan, SandboxPlan):
        raise DockerSandboxError("A validated TaskSpec and SandboxPlan are required.")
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
    if execution_id is None:
        execution_id = plan.task_id
    if not isinstance(execution_id, str) or not _EXECUTION_ID.fullmatch(execution_id):
        raise DockerSandboxError("A canonical per-attempt execution ID is required.")
    if (
        not isinstance(workspace_root, str)
        or not workspace_root.startswith("/")
        or not _SAFE_HOST_PATH.fullmatch(workspace_root)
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
        "--label", "com.furniturepro.ai-developer.execution-id=" + execution_id,
        "--label", "com.furniturepro.ai-developer.namespace=worker-sandbox-v1",
        "--workdir", "/workspace",
        "--entrypoint", plan.argv[0],
        "--tmpfs", f"/tmp:rw,noexec,nosuid,nodev,size={min(plan.memory_mb, 128)}m",
        "--mount", workspace_mount,
    ]
    for mount in writable_mounts:
        args.extend(("--mount", mount))
    args.append(image_digest)
    args.extend(plan.argv[1:])
    invocation = DockerSandboxInvocation(
        argv=tuple(args), image=image_digest, execution_id=execution_id,
        workspace_mount=workspace_mount,
        writable_mounts=tuple(writable_mounts), workspace_root=root,
        cpu_count=cpu_count, pids_limit=pids_limit,
    )
    from .docker_execution import _plan_binding
    object.__setattr__(invocation, "_plan_binding", _plan_binding(plan))
    object.__setattr__(invocation, "_timeout_seconds", plan.timeout_seconds)
    object.__setattr__(invocation, "_output_limit_bytes", plan.output_limit_bytes)
    object.__setattr__(invocation, "_builder_seal", _BUILDER_SEAL)
    return invocation


def docker_sandbox_fingerprint(
    spec: TaskSpec, plan: SandboxPlan, invocation: DockerSandboxInvocation,
    workspace_content_digest: str,
) -> str:
    """Hash the task, command, image digest, workspace, and generated security args."""
    require_builder_issued_invocation(invocation, plan=plan)
    if not isinstance(workspace_content_digest, str) or not re.fullmatch(r"[0-9a-f]{64}", workspace_content_digest):
        raise DockerSandboxError("A workspace content SHA-256 digest is required.")
    expected = build_docker_invocation(
        spec, plan, invocation.workspace_root, invocation.image,
        cpu_count=invocation.cpu_count, pids_limit=invocation.pids_limit,
        execution_id=invocation.execution_id,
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
        "execution_id": invocation.execution_id,
        "workspace_root": invocation.workspace_root,
        "workspace_content_digest": workspace_content_digest,
        "docker_argv": list(invocation.argv),
    }
    encoded = json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()
