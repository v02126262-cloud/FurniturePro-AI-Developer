"""Single fail-closed gate for approved, daemon-pinned sandbox execution.

This orchestration layer executes only a previously staged session whose exact
workspace, task scope, image, command and resource limits have a current human
sandbox-execution approval. It never copies results back to the source tree.
"""
from __future__ import annotations

from dataclasses import dataclass

from .approvals import ApprovalRecord
from .docker_container_lifecycle import (
    DockerCliBackend, DockerContainerReport, execute_docker_container,
)
from .docker_preflight import DockerPreflightReport, DockerReadOnlyProbe, verify_docker_host
from .sandbox_audit import SandboxAudit, audit_sandbox_outputs, snapshot_workspace
from .sandbox_authorization import require_docker_execution_approval
from .sandbox_session import PreparedSandboxSession
from .storage_interfaces import ApprovalStore
from .task_contract import TaskSpec


class AuthorizedSandboxExecutionError(RuntimeError):
    """Raised when an exact approval or trusted execution binding is missing."""


@dataclass(frozen=True)
class AuthorizedSandboxExecutionReport:
    approval: ApprovalRecord
    approval_fingerprint: str
    preflight: DockerPreflightReport
    container: DockerContainerReport
    workspace_audit: SandboxAudit


def execute_authorized_sandbox_session(
    session: PreparedSandboxSession,
    spec: TaskSpec,
    approval_ledger: ApprovalStore,
    probe: DockerReadOnlyProbe,
    *,
    expected_daemon_id: str,
    backend: DockerCliBackend,
) -> AuthorizedSandboxExecutionReport:
    """Revalidate approval and daemon binding, execute once, and audit staged outputs."""
    if not isinstance(session, PreparedSandboxSession):
        raise AuthorizedSandboxExecutionError("A live prepared sandbox session is required.")
    if not isinstance(spec, TaskSpec):
        raise AuthorizedSandboxExecutionError("A validated task specification is required.")
    if not callable(getattr(approval_ledger, "require_approved", None)):
        raise AuthorizedSandboxExecutionError("A durable approval ledger is required.")
    if not isinstance(backend, DockerCliBackend):
        raise AuthorizedSandboxExecutionError("A pinned Docker CLI backend is required.")
    if not backend.production_ready:
        raise AuthorizedSandboxExecutionError(
            "Production sandbox execution requires a real POSIX launcher, an absolute allowlisted Docker executable, and a pinned local socket."
        )
    if not backend.docker_host:
        raise AuthorizedSandboxExecutionError(
            "Production sandbox execution requires an explicit local Docker socket."
        )
    if getattr(probe, "docker_host", None) != backend.docker_host:
        raise AuthorizedSandboxExecutionError(
            "Read-only Docker preflight and CLI execution are not bound to the same socket."
        )
    if session.manifest.workspace_root != session.workspace_root:
        raise AuthorizedSandboxExecutionError("Prepared workspace root differs from its approval manifest.")
    if session.manifest.plan.task_id != session.manifest.task_id:
        raise AuthorizedSandboxExecutionError("Prepared sandbox task identity is inconsistent.")

    try:
        authorized = require_docker_execution_approval(
            approval_ledger, spec, session.manifest.plan,
            session.workspace_root, session.manifest.image_digest,
            cpu_count=session.manifest.invocation.cpu_count,
            pids_limit=session.manifest.invocation.pids_limit,
        )
    except Exception as exc:
        raise AuthorizedSandboxExecutionError(
            "Current human approval for the exact staged sandbox manifest is required."
        ) from exc
    if (authorized.invocation != session.manifest.invocation
            or authorized.workspace != session.manifest.workspace
            or authorized.approval.scope_digest != session.manifest.approval_fingerprint):
        raise AuthorizedSandboxExecutionError(
            "Prepared sandbox no longer matches the exact human-approved manifest."
        )

    try:
        before = snapshot_workspace(spec, session.manifest.plan, session.workspace_root)
        preflight = verify_docker_host(
            probe,
            expected_daemon_id=expected_daemon_id,
            image_digest=session.manifest.image_digest,
            expected_docker_host=backend.docker_host,
        )
        if (preflight.daemon_id != expected_daemon_id
                or preflight.image_digest != authorized.invocation.image):
            raise AuthorizedSandboxExecutionError(
                "Docker preflight trust anchors differ from the approved execution."
            )
        try:
            current_authorized = require_docker_execution_approval(
                approval_ledger, spec, session.manifest.plan,
                session.workspace_root, session.manifest.image_digest,
                cpu_count=session.manifest.invocation.cpu_count,
                pids_limit=session.manifest.invocation.pids_limit,
            )
        except Exception as exc:
            raise AuthorizedSandboxExecutionError(
                "Sandbox approval was revoked or became unavailable during Docker preflight."
            ) from exc
        if (
            current_authorized.approval.approval_id != authorized.approval.approval_id
            or current_authorized.invocation != session.manifest.invocation
            or current_authorized.workspace != session.manifest.workspace
            or current_authorized.approval.scope_digest != session.manifest.approval_fingerprint
        ):
            raise AuthorizedSandboxExecutionError(
                "Sandbox approval changed during Docker preflight; a fresh execution request is required."
            )
        authorized = current_authorized
        container = execute_docker_container(
            authorized.invocation,
            backend,
            timeout_seconds=session.manifest.plan.timeout_seconds,
            output_limit_bytes=session.manifest.plan.output_limit_bytes,
        )
        audit = audit_sandbox_outputs(
            spec, session.manifest.plan, session.workspace_root, before,
        )
    except AuthorizedSandboxExecutionError:
        raise
    except Exception as exc:
        raise AuthorizedSandboxExecutionError(
            f"Approved sandbox execution or post-run audit failed: {type(exc).__name__}"
        ) from exc

    return AuthorizedSandboxExecutionReport(
        approval=authorized.approval,
        approval_fingerprint=session.manifest.approval_fingerprint,
        preflight=preflight,
        container=container,
        workspace_audit=audit,
    )
