"""Parent-side bounded launcher for the fixed provider-only child process.

This module has no PostgreSQL dependency. The caller must commit durable
dispatch_intent before calling launch_provider_invocation; a timeout or
transport failure after that point is ambiguous and must never be retried.
"""
from __future__ import annotations

from dataclasses import dataclass
from io import BytesIO
from pathlib import Path
import os
import platform
import sys
from typing import Callable
import struct

from .process_supervisor import ProcessCancelled, supervise_process
from .provider_invocation_envelope import (
    MAX_ENVELOPE_BYTES,
    ProviderInvocationRequest,
    ProviderInvocationResult,
)
from .provider_invocation_process import read_provider_frame
from .subprocess_launcher import PosixSubprocessLauncher
from .worker_parent_death import current_linux_parent_thread_identity

_MAX_EXECUTION_SECONDS = 90.0
_MAX_OUTPUT_BYTES = MAX_ENVELOPE_BYTES + 4


class ProviderInvocationLaunchError(RuntimeError):
    """The provider child did not return a valid bounded result."""


@dataclass(frozen=True, slots=True)
class ProviderInvocationProcessMetadata:
    exit_code: int
    output_bytes: int
    timed_out: bool
    output_limited: bool
    terminated: bool


@dataclass(frozen=True, slots=True)
class ProviderInvocationRun:
    result: ProviderInvocationResult
    process: ProviderInvocationProcessMetadata


def launch_provider_invocation(
    request: ProviderInvocationRequest,
    api_key: str,
    *,
    cwd: str,
    cancel_check: Callable[[], bool] | None = None,
    on_started: Callable[[], None] | None = None,
    termination_grace_seconds: float = 1.0,
    poll_interval_seconds: float = 0.05,
) -> ProviderInvocationRun:
    """Launch exactly one fixed provider child with a minimal environment.

    The caller must have durably committed dispatch_intent before this function
    is called. This function deliberately does not own or mutate queue/ledger
    state, and it never retries a process or provider operation.
    """
    if not isinstance(request, ProviderInvocationRequest):
        raise TypeError("request must be a ProviderInvocationRequest.")
    if on_started is not None and not callable(on_started):
        raise ValueError("on_started must be callable when supplied.")
    if request.provider_id != "openrouter" or not request.model_id.endswith(":free"):
        raise ProviderInvocationLaunchError("Request is outside the trusted OpenRouter free profile.")
    try:
        key_size = len(api_key.encode("utf-8", errors="strict")) if isinstance(api_key, str) else 0
    except UnicodeEncodeError:
        raise ProviderInvocationLaunchError("Provider credential is invalid.") from None
    if (
        not isinstance(api_key, str) or not api_key.strip() or key_size > 8192
        or any(ch in api_key for ch in "\r\n\x00")
    ):
        raise ProviderInvocationLaunchError("Provider credential is invalid.")
    if not isinstance(cwd, str) or not Path(cwd).is_absolute() or not Path(cwd).is_dir():
        raise ValueError("cwd must be an existing absolute project directory.")
    try:
        trusted_root = Path(__file__).resolve().parents[1]
        requested_root = Path(cwd).resolve(strict=True)
    except (OSError, RuntimeError):
        raise ValueError("cwd must resolve to the trusted package root.") from None
    if requested_root != trusted_root:
        raise ValueError("cwd must resolve to the trusted package root.")
    # Parent-death cleanup is a hard safety requirement, not an optional
    # optimization. The current implementation depends on Linux PDEATHSIG
    # plus an architecture-specific seccomp process-group guard.
    if not sys.platform.startswith("linux") or os.name != "posix":
        raise ProviderInvocationLaunchError(
            "Provider child isolation currently requires supported Linux; macOS and Windows fail closed."
        )
    if platform.machine().lower() not in {"x86_64", "amd64", "aarch64", "arm64"}:
        raise ProviderInvocationLaunchError(
            "Provider child isolation is unavailable on this Linux architecture."
        )
    environment = {"OPENROUTER_API_KEY": api_key}
    if sys.platform.startswith("linux"):
        identity = current_linux_parent_thread_identity()
        if identity is None:
            raise ProviderInvocationLaunchError("Linux parent thread identity is unavailable.")
        parent_tid, parent_starttime = identity
        environment["_FURNITUREPRO_PARENT_PID"] = str(os.getpid())
        environment["_FURNITUREPRO_PARENT_TID"] = str(parent_tid)
        environment["_FURNITUREPRO_PARENT_STARTTIME"] = str(parent_starttime)

    payload = request.to_json().encode("utf-8")
    if not 1 <= len(payload) <= MAX_ENVELOPE_BYTES:
        raise ProviderInvocationLaunchError("Provider request exceeds the IPC limit.")
    frame = struct.pack("!I", len(payload)) + payload
    launcher = PosixSubprocessLauncher(cwd=str(trusted_root), environment=environment)

    def handoff(handle: object) -> None:
        # Persist the caller's child-start transition before any request bytes
        # are handed to the child. If this callback fails, supervision tears
        # down the child and the provider request is never sent.
        if on_started is not None:
            on_started()
        write_stdin = getattr(handle, "write_stdin", None)
        close_stdin = getattr(handle, "close_stdin", None)
        if not callable(write_stdin) or not callable(close_stdin):
            raise ProviderInvocationLaunchError("Process adapter lacks one-shot IPC support.")
        write_stdin(frame, max_bytes=MAX_ENVELOPE_BYTES + 4)
        close_stdin()

    try:
        process = supervise_process(
            (sys.executable, "-m", "orchestrator.provider_invocation_child_entry"),
            launcher,
            timeout_seconds=_MAX_EXECUTION_SECONDS,
            output_limit_bytes=_MAX_OUTPUT_BYTES,
            termination_grace_seconds=termination_grace_seconds,
            poll_interval_seconds=poll_interval_seconds,
            cancel_check=cancel_check,
            on_started=handoff,
        )
    except ProcessCancelled:
        raise
    except Exception:
        raise ProviderInvocationLaunchError("Provider child process execution failed.") from None

    if process.timed_out:
        raise ProviderInvocationLaunchError("Provider child exceeded its wall-clock deadline.")
    if process.output_limited:
        raise ProviderInvocationLaunchError("Provider child exceeded its output limit.")
    if process.exit_code != 0:
        raise ProviderInvocationLaunchError("Provider child exited unsuccessfully.")
    try:
        response = read_provider_frame(BytesIO(process.stdout))
        result = ProviderInvocationResult.from_json(response.decode("utf-8", errors="strict"))
        result.validate_for(request)
    except Exception:
        raise ProviderInvocationLaunchError("Provider child returned an invalid response.") from None
    return ProviderInvocationRun(
        result=result,
        process=ProviderInvocationProcessMetadata(
            exit_code=process.exit_code,
            output_bytes=process.output_bytes,
            timed_out=process.timed_out,
            output_limited=process.output_limited,
            terminated=process.terminated,
        ),
    )
