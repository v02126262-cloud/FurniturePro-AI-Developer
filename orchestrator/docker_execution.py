"""Execute a prepared Docker command under bounded process supervision.

The launcher remains an injected trusted boundary. Production launchers must
use shell=False, a minimal environment, stdin=DEVNULL, a new process session,
and process-group operations that account for all descendants.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Callable

from .docker_sandbox import DockerSandboxInvocation
from .process_supervisor import (
    ProcessHandle,
    ProcessResult,
    supervise_process,
)
from .sandbox import SandboxPlan


@dataclass(frozen=True)
class DockerExecutionReport:
    result: ProcessResult
    command_fingerprint: str


def execute_prepared_docker_command(
    invocation: DockerSandboxInvocation,
    plan: SandboxPlan,
    launcher: Callable[[tuple[str, ...]], ProcessHandle],
) -> DockerExecutionReport:
    """Run only the already-built argv, applying the plan's timeout/output cap."""
    if not isinstance(invocation, DockerSandboxInvocation):
        raise TypeError("A prepared DockerSandboxInvocation is required.")
    if not isinstance(plan, SandboxPlan):
        raise TypeError("A validated SandboxPlan is required.")
    if invocation.image not in invocation.argv:
        raise ValueError("Prepared Docker argv does not contain its pinned image.")
    if not invocation.argv or invocation.argv[0] != "docker":
        raise ValueError("Only a prepared Docker command may be supervised.")
    result = supervise_process(
        invocation.argv,
        launcher,
        timeout_seconds=plan.timeout_seconds,
        output_limit_bytes=plan.output_limit_bytes,
    )
    # Bind the execution report to the exact argv to make later audit correlation
    # deterministic. This is not an approval signature.
    import hashlib
    fingerprint = hashlib.sha256("\0".join(invocation.argv).encode("utf-8")).hexdigest()
    return DockerExecutionReport(result=result, command_fingerprint=fingerprint)
