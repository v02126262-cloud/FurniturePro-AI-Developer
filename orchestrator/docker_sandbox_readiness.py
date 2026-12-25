"""Fail-closed composition of Docker host preflight and invocation planning.

This module verifies the configured daemon and preloaded immutable image before
producing a command. It does not launch Docker or modify host/container state.
"""
from __future__ import annotations

from dataclasses import dataclass

from .docker_preflight import (
    DockerPreflightReport,
    DockerReadOnlyProbe,
    verify_docker_host,
)
from .docker_sandbox import (
    DockerSandboxInvocation,
    build_docker_invocation,
)
from .sandbox import SandboxPlan
from .task_contract import TaskSpec


@dataclass(frozen=True)
class DockerSandboxReadiness:
    preflight: DockerPreflightReport
    invocation: DockerSandboxInvocation


def prepare_docker_sandbox(
    probe: DockerReadOnlyProbe,
    *,
    expected_daemon_id: str,
    spec: TaskSpec,
    plan: SandboxPlan,
    workspace_root: str,
    image_digest: str,
    cpu_count: int = 1,
    pids_limit: int = 64,
    expected_docker_host: str | None = None,
) -> DockerSandboxReadiness:
    """Verify trust anchors first, then build (but never execute) Docker argv."""
    report = verify_docker_host(
        probe,
        expected_daemon_id=expected_daemon_id,
        image_digest=image_digest,
        expected_docker_host=expected_docker_host,
    )
    invocation = build_docker_invocation(
        spec,
        plan,
        workspace_root,
        image_digest,
        cpu_count=cpu_count,
        pids_limit=pids_limit,
    )
    if report.daemon_id != expected_daemon_id or report.image_digest != invocation.image:
        raise RuntimeError("Docker preflight trust anchors changed during sandbox preparation.")
    return DockerSandboxReadiness(preflight=report, invocation=invocation)
