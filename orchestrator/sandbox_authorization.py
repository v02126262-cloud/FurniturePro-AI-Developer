"""Verify exact Docker sandbox approval without executing the command."""
from __future__ import annotations

from dataclasses import dataclass

from .approvals import ApprovalRecord, ApprovalStage, SQLiteApprovalLedger
from .docker_sandbox import (
    DockerSandboxInvocation, build_docker_invocation, docker_sandbox_fingerprint,
)
from .sandbox import SandboxPlan
from .sandbox_workspace import VerifiedWorkspace, verify_workspace_mounts, workspace_content_fingerprint
from .task_contract import TaskSpec


@dataclass(frozen=True)
class AuthorizedDockerInvocation:
    invocation: DockerSandboxInvocation
    approval: ApprovalRecord
    workspace: VerifiedWorkspace


def require_docker_execution_approval(
    ledger: SQLiteApprovalLedger,
    spec: TaskSpec,
    plan: SandboxPlan,
    workspace_root: str,
    image_digest: str,
    *,
    cpu_count: int = 1,
    pids_limit: int = 64,
) -> AuthorizedDockerInvocation:
    """Rebuild the canonical runtime and require approval for its exact fingerprint."""
    if not isinstance(ledger, SQLiteApprovalLedger):
        raise TypeError("An explicit SQLiteApprovalLedger is required.")
    invocation = build_docker_invocation(
        spec, plan, workspace_root, image_digest,
        cpu_count=cpu_count, pids_limit=pids_limit,
    )
    workspace = verify_workspace_mounts(spec, plan, workspace_root)
    content_digest = workspace_content_fingerprint(spec, plan, workspace_root)
    fingerprint = docker_sandbox_fingerprint(spec, plan, invocation, content_digest)
    approval = ledger.require_approved(
        plan.task_id, ApprovalStage.SANDBOX_EXECUTION, fingerprint,
    )
    return AuthorizedDockerInvocation(invocation=invocation, approval=approval, workspace=workspace)
