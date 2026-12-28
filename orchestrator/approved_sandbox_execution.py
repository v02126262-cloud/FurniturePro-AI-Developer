"""Authorized end-to-end composition for one prepared sandbox session.

This is the only high-level path that joins staged content, exact human
approval, pinned rootless-daemon preflight, bounded container lifecycle, and
post-run file auditing. It never grants approval or enables Docker itself.
"""
from __future__ import annotations

from dataclasses import dataclass
import time
from urllib.parse import urlsplit

from .approvals import ApprovalRecord
from .docker_container_lifecycle import (
    DockerContainerBackend,
    DockerContainerReport,
    execute_docker_container,
)
from .docker_sandbox_readiness import prepare_docker_sandbox
from .docker_sandbox import build_worker_execution_id_from_claim
from .docker_create_intent_journal import SQLiteDockerCreateIntentJournal
from .task_queue import LeaseClaim
from .sandbox_audit import SandboxAudit, audit_sandbox_outputs, snapshot_workspace
from .sandbox_authorization import require_docker_execution_approval
from .sandbox_session import PreparedSandboxSession
from .storage_interfaces import ApprovalStore


@dataclass(frozen=True)
class ApprovedSandboxExecution:
    execution_id: str
    approval: ApprovalRecord
    daemon_id: str
    container: DockerContainerReport
    audit: SandboxAudit

    @property
    def accepted(self) -> bool:
        """A zero exit and complete output are necessary, never sufficient for task acceptance."""
        return (
            self.container.exit_code == 0
            and not self.container.timed_out
            and not self.container.output_limited
            and self.container.removed
        )


def _require_same_docker_endpoint(probe, backend, expected_endpoint: str) -> str:
    if not isinstance(expected_endpoint, str) or not expected_endpoint.startswith("unix:///"):
        raise RuntimeError("An operator-pinned local Docker socket endpoint is required.")
    parsed = urlsplit(expected_endpoint)
    if (parsed.scheme != "unix" or parsed.netloc or not parsed.path.startswith("/")
            or parsed.query or parsed.fragment or "\x00" in expected_endpoint
            or ".." in parsed.path.split("/")):
        raise RuntimeError("The pinned Docker endpoint is not a canonical local Unix socket.")
    probe_endpoint = getattr(probe, "docker_endpoint", None)
    backend_endpoint = getattr(backend, "docker_endpoint", None)
    if (not isinstance(probe_endpoint, str) or not isinstance(backend_endpoint, str)
            or probe_endpoint != expected_endpoint or backend_endpoint != expected_endpoint):
        raise RuntimeError("Docker preflight probe and CLI lifecycle do not share the pinned socket.")
    return expected_endpoint


def execute_approved_sandbox_session(
    session: PreparedSandboxSession,
    approval_ledger: ApprovalStore,
    probe,
    backend: DockerContainerBackend,
    *,
    expected_daemon_id: str,
    expected_docker_endpoint: str,
    lease_claim: LeaseClaim | None = None,
    create_intent_journal: SQLiteDockerCreateIntentJournal | None = None,
) -> ApprovedSandboxExecution:
    """Consume a prepared session and run it only after repeated exact-scope gates.

    The caller must display session.manifest to a human and record an explicit
    SANDBOX_EXECUTION decision before calling this function. The session's
    private staging directory is always removed before this function returns
    or raises. The final gate runs immediately before Docker create.
    """
    if not isinstance(session, PreparedSandboxSession):
        raise TypeError("A PreparedSandboxSession is required.")
    if not callable(getattr(approval_ledger, "require_approved", None)):
        raise TypeError("An ApprovalStore implementation is required.")
    if not isinstance(expected_daemon_id, str) or not expected_daemon_id.strip():
        raise ValueError("An operator-pinned Docker daemon ID is required.")

    spec = session.spec
    plan = session.manifest.plan
    workspace_root = session.workspace_root
    image_digest = session.manifest.image_digest
    cpu_count = session.manifest.invocation.cpu_count
    pids_limit = session.manifest.invocation.pids_limit

    try:
        if (lease_claim is None) != (create_intent_journal is None):
            raise ValueError("A generation-bearing lease claim and durable create-intent journal must be supplied together.")
        if lease_claim is not None:
            if not isinstance(lease_claim, LeaseClaim):
                raise TypeError("The original generation-bearing LeaseClaim is required.")
            if lease_claim.task_id != plan.task_id:
                raise ValueError("The lease claim task does not match the prepared sandbox task.")
            if session.manifest.execution_id != build_worker_execution_id_from_claim(lease_claim):
                raise ValueError("The prepared sandbox execution identity does not match the original lease claim.")
        if session.manifest.execution_id == plan.task_id:
            raise RuntimeError("A per-attempt execution ID derived from the worker lease generation is required.")
        _require_same_docker_endpoint(probe, backend, expected_docker_endpoint)
        # Validate the approval and exact staged content before preparing execution.
        authorized = require_docker_execution_approval(
            approval_ledger, spec, plan, workspace_root, image_digest,
            cpu_count=cpu_count, pids_limit=pids_limit,
            execution_id=session.manifest.execution_id,
        )
        if (
            authorized.invocation != session.manifest.invocation
            or authorized.approval.scope_digest != session.manifest.approval_fingerprint
        ):
            raise RuntimeError("Prepared sandbox manifest no longer matches the approved scope.")

        readiness = prepare_docker_sandbox(
            probe,
            expected_daemon_id=expected_daemon_id,
            spec=spec,
            plan=plan,
            workspace_root=workspace_root,
            image_digest=image_digest,
            cpu_count=cpu_count,
            pids_limit=pids_limit,
            execution_id=session.manifest.execution_id,
        )
        if readiness.invocation != authorized.invocation:
            raise RuntimeError("Docker readiness produced a different invocation than the approved manifest.")

        before = snapshot_workspace(spec, plan, workspace_root)

        def final_gate() -> None:
            # The probe and CLI adapter must still address the exact operator-pinned
            # local socket; do not combine trust evidence from different daemons.
            _require_same_docker_endpoint(probe, backend, expected_docker_endpoint)
            # Recheck daemon identity and immutable image at the last controlled
            # point before create, then re-hash staged content and require the
            # latest human decision for that exact fingerprint.
            current_readiness = prepare_docker_sandbox(
                probe,
                expected_daemon_id=expected_daemon_id,
                spec=spec,
                plan=plan,
                workspace_root=workspace_root,
                image_digest=image_digest,
                cpu_count=cpu_count,
                pids_limit=pids_limit,
                execution_id=session.manifest.execution_id,
            )
            current_authorization = require_docker_execution_approval(
                approval_ledger, spec, plan, workspace_root, image_digest,
                cpu_count=cpu_count, pids_limit=pids_limit,
                execution_id=session.manifest.execution_id,
            )
            if (
                current_readiness.invocation != authorized.invocation
                or current_authorization.invocation != authorized.invocation
                or current_authorization.approval.scope_digest
                != session.manifest.approval_fingerprint
            ):
                raise RuntimeError("Final sandbox authorization no longer matches the reviewed manifest.")

        before_create = final_gate
        after_create = None
        on_create_uncertain = None
        if lease_claim is not None and create_intent_journal is not None:
            generation = lease_claim.lease_generation
            execution_id = session.manifest.execution_id

            def before_create_with_intent() -> None:
                # Authorization/preflight runs first; durable intent is the final
                # operation before Docker create can mutate the daemon.
                final_gate()
                create_intent_journal.begin_create(
                    execution_id, expected_daemon_id, generation,
                    now_epoch=int(time.time()),
                )

            def bind_create_response(container_id: str) -> None:
                create_intent_journal.bind_container(
                    execution_id, expected_daemon_id, generation, container_id,
                    now_epoch=int(time.time()), evidence="create_response",
                )

            def mark_create_uncertain(reason: str) -> None:
                create_intent_journal.mark_ambiguous(
                    execution_id, expected_daemon_id, generation,
                    now_epoch=int(time.time()),
                    reason=(reason[:500] or "unknown_create_outcome"),
                )

            before_create = before_create_with_intent
            after_create = bind_create_response
            on_create_uncertain = mark_create_uncertain

        container = execute_docker_container(
            authorized.invocation,
            backend,
            timeout_seconds=plan.timeout_seconds,
            output_limit_bytes=plan.output_limit_bytes,
            before_create=before_create,
            after_create=after_create,
            on_create_uncertain=on_create_uncertain,
        )
        audit = audit_sandbox_outputs(spec, plan, workspace_root, before)
        return ApprovedSandboxExecution(
            execution_id=session.manifest.execution_id,
            approval=authorized.approval,
            daemon_id=readiness.preflight.daemon_id,
            container=container,
            audit=audit,
        )
    finally:
        session.cleanup()
