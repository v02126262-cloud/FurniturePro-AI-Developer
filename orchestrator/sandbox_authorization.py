"""Verify exact Docker sandbox approval without executing the command."""
from __future__ import annotations

from dataclasses import dataclass

from .approvals import ApprovalRecord, ApprovalStage
from .storage_interfaces import ApprovalStore
from .docker_sandbox import DockerSandboxInvocation
from .sandbox import SandboxPlan
from .sandbox_manifest import build_sandbox_manifest
from .sandbox_workspace import VerifiedWorkspace
from .task_contract import TaskSpec


@dataclass(frozen=True)
class AuthorizedDockerInvocation:
    invocation: DockerSandboxInvocation
    approval: ApprovalRecord
    workspace: VerifiedWorkspace


def require_docker_execution_approval(
    ledger: ApprovalStore,
    spec: TaskSpec,
    plan: SandboxPlan,
    workspace_root: str,
    image_digest: str,
    *,
    cpu_count: int = 1,
    pids_limit: int = 64,
) -> AuthorizedDockerInvocation:
    """Rebuild the canonical runtime and require approval for its exact fingerprint."""
    if not callable(getattr(ledger, "require_approved", None)):
        raise TypeError("A durable approval ledger is required.")
    manifest = build_sandbox_manifest(
        spec, plan, workspace_root, image_digest,
        cpu_count=cpu_count, pids_limit=pids_limit,
    )
    approval = ledger.require_approved(
        plan.task_id, ApprovalStage.SANDBOX_EXECUTION, manifest.approval_fingerprint,
    )
    return AuthorizedDockerInvocation(
        invocation=manifest.invocation, approval=approval, workspace=manifest.workspace,
    )
