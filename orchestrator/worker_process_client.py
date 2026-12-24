"""Parent-side client for one supervised worker-child protocol exchange.

This joins the bounded spec, one-shot stdin handoff, process supervisor, and
strict response decoder. It does not choose an executable, build an environment,
or enable a production worker runtime.
"""
from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
import os
import sys
from typing import Callable, Sequence

from .process_supervisor import ProcessCancelled, supervise_process
from .subprocess_launcher import PosixSubprocessLauncher
from .worker_child import (
    WorkerChildError,
    WorkerChildResponse,
    decode_worker_child_frame,
)
from .worker_process_spec import WorkerProcessSpec
from .worker_parent_death import current_linux_parent_thread_identity

_MAX_REQUEST_FRAME_BYTES = 16_384
_MAX_SUPERVISED_OUTPUT_BYTES = 10_000_000


@dataclass(frozen=True)
class WorkerProcessMetadata:
    """Non-sensitive process facts; raw stdout/stderr are never exposed."""

    exit_code: int
    output_bytes: int
    timed_out: bool
    output_limited: bool
    terminated: bool


@dataclass(frozen=True)
class WorkerProcessRun:
    """Validated child response plus non-secret process-supervision metadata."""

    response: WorkerChildResponse
    process: WorkerProcessMetadata


def run_supervised_worker_child(
    spec: WorkerProcessSpec,
    argv: Sequence[str],
    launcher: Callable[[tuple[str, ...]], object],
    *,
    output_limit_bytes: int,
    timeout_seconds: float | None = None,
    cancel_check: Callable[[], bool] | None = None,
    termination_grace_seconds: float = 1.0,
    poll_interval_seconds: float = 0.05,
) -> WorkerProcessRun:
    """Run one child, send exactly one framed spec, and validate its response.

    The caller remains responsible for supplying a trusted absolute executable,
    a minimal explicit environment, and an appropriate platform launcher.
    """
    if not isinstance(spec, WorkerProcessSpec):
        raise TypeError("spec must be a WorkerProcessSpec.")
    if not callable(launcher):
        raise ValueError("launcher must be callable.")
    if (isinstance(output_limit_bytes, bool)
            or not isinstance(output_limit_bytes, int)
            or not spec.output_limit_bytes + 4 <= output_limit_bytes <= _MAX_SUPERVISED_OUTPUT_BYTES):
        raise ValueError(
            "output_limit_bytes must cover the spec response frame and fit the supervisor cap."
        )
    # The spec is also consumed by the child runtime, but the current parent
    # supervisor has a stricter 600-second hard ceiling.
    effective_timeout = (
        min(spec.execution_timeout_seconds, 600.0)
        if timeout_seconds is None else timeout_seconds
    )
    if (isinstance(effective_timeout, bool)
            or not isinstance(effective_timeout, (int, float))
            or not 0.01 <= effective_timeout <= 600.0
            or effective_timeout > spec.execution_timeout_seconds):
        raise ValueError(
            "timeout_seconds must fit both the supervisor ceiling and the worker spec deadline."
        )

    payload = spec.to_json().encode("utf-8")
    frame_size = len(payload) + 4
    if frame_size > _MAX_REQUEST_FRAME_BYTES:
        raise WorkerChildError("Serialized worker request exceeds the IPC request limit.")
    request_frame = len(payload).to_bytes(4, "big") + payload

    def handoff(handle: object) -> None:
        write_stdin = getattr(handle, "write_stdin", None)
        close_stdin = getattr(handle, "close_stdin", None)
        if not callable(write_stdin) or not callable(close_stdin):
            raise WorkerChildError("Process adapter does not support one-shot worker IPC.")
        write_stdin(request_frame, max_bytes=_MAX_REQUEST_FRAME_BYTES)
        close_stdin()

    try:
        process = supervise_process(
            argv,
            launcher,
            timeout_seconds=float(effective_timeout),
            output_limit_bytes=output_limit_bytes,
            termination_grace_seconds=termination_grace_seconds,
            poll_interval_seconds=poll_interval_seconds,
            cancel_check=cancel_check,
            on_started=handoff,
        )
    except ProcessCancelled:
        raise
    except Exception:
        # Adapter and OS exception text can contain paths or environment data.
        raise WorkerChildError("Supervised worker process execution failed.") from None

    if process.timed_out:
        raise WorkerChildError("Worker process exceeded its wall-clock deadline.")
    if process.output_limited:
        raise WorkerChildError("Worker process exceeded its aggregate output limit.")
    if process.exit_code != 0:
        raise WorkerChildError("Worker process exited unsuccessfully.")
    # stderr remains captured only as bounded, non-user-facing process metadata.
    # It is never interpolated into an exception or returned response.
    response = decode_worker_child_frame(
        process.stdout,
        expected_worker_id=spec.worker_id,
        max_bytes=spec.output_limit_bytes,
    )
    if response.status != "ok":
        raise WorkerChildError("Worker child reported an execution failure.")
    metadata = WorkerProcessMetadata(
        exit_code=process.exit_code,
        output_bytes=process.output_bytes,
        timed_out=process.timed_out,
        output_limited=process.output_limited,
        terminated=process.terminated,
    )
    return WorkerProcessRun(response=response, process=metadata)



def run_trusted_sqlite_openrouter_child(
    spec: WorkerProcessSpec,
    api_key: str,
    *,
    cwd: str,
    cancel_check: Callable[[], bool] | None = None,
    termination_grace_seconds: float = 1.0,
    poll_interval_seconds: float = 0.05,
) -> WorkerProcessRun:
    """Launch the fixed SQLite/OpenRouter child from this package's code root.

    The cwd argument is retained for API compatibility but must resolve to the
    root containing this trusted orchestrator package. This prevents Python's
    current-directory import precedence from loading a shadow orchestrator
    package supplied by an arbitrary caller-controlled directory.
    This convenience path is POSIX-only and accepts no caller environment
    mapping, executable, endpoint, or adapter import path.
    """
    if not isinstance(spec, WorkerProcessSpec):
        raise TypeError("spec must be a WorkerProcessSpec.")
    if (
        spec.backend != "sqlite"
        or spec.provider_id != "openrouter"
        or spec.api_key_env != "OPENROUTER_API_KEY"
        or not spec.model_id.endswith(":free")
    ):
        raise WorkerChildError("Worker spec is outside the trusted SQLite/OpenRouter profile.")
    try:
        credential_size = len(api_key.encode("utf-8", errors="strict")) if isinstance(api_key, str) else 0
    except UnicodeEncodeError:
        raise WorkerChildError("Provider credential is invalid for the trusted child profile.") from None
    if (
        not isinstance(api_key, str)
        or not api_key.strip()
        or credential_size > 8192
        or any(ch in api_key for ch in "\r\n\x00")
    ):
        raise WorkerChildError("Provider credential is invalid for the trusted child profile.")
    if not isinstance(cwd, str) or not Path(cwd).is_absolute() or not Path(cwd).is_dir():
        raise ValueError("cwd must be an existing absolute project directory.")
    try:
        trusted_code_root = Path(__file__).resolve().parents[1]
        requested_cwd = Path(cwd).resolve(strict=True)
    except (OSError, RuntimeError):
        raise ValueError("cwd must resolve to the trusted worker package root.") from None
    if requested_cwd != trusted_code_root:
        raise ValueError("cwd must resolve to the trusted worker package root.")
    if os.name != "posix":
        raise WorkerChildError("The trusted worker child launcher currently requires POSIX.")
    environment = {"OPENROUTER_API_KEY": api_key}
    if sys.platform.startswith("linux"):
        # Linux binds PR_SET_PDEATHSIG to the exact thread that created the
        # child. Pass a starttime token so a recycled TID cannot satisfy checks.
        identity = current_linux_parent_thread_identity()
        if identity is None:
            raise WorkerChildError("Linux parent thread identity is unavailable.")
        parent_tid, parent_starttime = identity
        environment["_FURNITUREPRO_PARENT_PID"] = str(os.getpid())
        environment["_FURNITUREPRO_PARENT_TID"] = str(parent_tid)
        environment["_FURNITUREPRO_PARENT_STARTTIME"] = str(parent_starttime)
    launcher = PosixSubprocessLauncher(cwd=str(trusted_code_root), environment=environment)
    return run_supervised_worker_child(
        spec,
        (sys.executable, "-m", "orchestrator.worker_child_entry"),
        launcher,
        output_limit_bytes=spec.output_limit_bytes + 4,
        cancel_check=cancel_check,
        termination_grace_seconds=termination_grace_seconds,
        poll_interval_seconds=poll_interval_seconds,
    )
