"""Build a read-only, human-reviewable manifest for an exact sandbox approval."""
from __future__ import annotations

from dataclasses import dataclass

from .docker_sandbox import DockerSandboxInvocation, build_docker_invocation, docker_sandbox_fingerprint
from .sandbox import SandboxPlan
from .sandbox_workspace import VerifiedWorkspace, verify_workspace_mounts, workspace_content_fingerprint
from .task_contract import TaskSpec


@dataclass(frozen=True)
class SandboxManifest:
    task_id: str
    execution_id: str
    image_digest: str
    workspace_root: str
    workspace_content_digest: str
    approval_fingerprint: str
    invocation: DockerSandboxInvocation
    workspace: VerifiedWorkspace
    plan: SandboxPlan

    def to_dict(self) -> dict[str, object]:
        return {
            "task_id": self.task_id,
            "execution_id": self.execution_id,
            "image_digest": self.image_digest,
            "workspace_root": self.workspace_root,
            "workspace_content_sha256": self.workspace_content_digest,
            "approval_fingerprint": self.approval_fingerprint,
            "docker_argv": list(self.invocation.argv),
            "command": list(self.plan.argv),
            "write_paths": list(self.plan.write_paths),
            "resource_limits": {
                "timeout_seconds": self.plan.timeout_seconds,
                "memory_mb": self.plan.memory_mb,
                "output_limit_bytes": self.plan.output_limit_bytes,
                "file_limit": self.plan.file_limit,
                "file_size_limit_bytes": self.plan.file_size_limit_bytes,
                "cpu_count": self.invocation.cpu_count,
                "pids_limit": self.invocation.pids_limit,
            },
            "writable_files": list(self.workspace.writable_files),
            "execution_started": False,
        }


def build_sandbox_manifest(
    spec: TaskSpec,
    plan: SandboxPlan,
    workspace_root: str,
    image_digest: str,
    *,
    cpu_count: int = 1,
    pids_limit: int = 64,
    execution_id: str | None = None,
) -> SandboxManifest:
    """Validate the exact runtime and return its reviewable approval fingerprint."""
    invocation = build_docker_invocation(
        spec, plan, workspace_root, image_digest,
        cpu_count=cpu_count, pids_limit=pids_limit, execution_id=execution_id,
    )
    workspace = verify_workspace_mounts(spec, plan, workspace_root)
    content_digest = workspace_content_fingerprint(spec, plan, workspace_root)
    fingerprint = docker_sandbox_fingerprint(spec, plan, invocation, content_digest)
    return SandboxManifest(
        task_id=plan.task_id, execution_id=invocation.execution_id,
        image_digest=image_digest, workspace_root=invocation.workspace_root,
        workspace_content_digest=content_digest, approval_fingerprint=fingerprint,
        invocation=invocation, workspace=workspace, plan=plan,
    )
