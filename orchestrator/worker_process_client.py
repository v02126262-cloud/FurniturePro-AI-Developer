"""Parent-side client and fixed launchers for supervised worker children.

The generic exchange helper joins the bounded spec, one-shot stdin handoff,
process supervisor, and strict response decoder. Fixed convenience launchers
select the package entry point and construct minimal allowlisted environments.
"""
from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
import os
import sys
from typing import Callable, Sequence
from urllib.parse import urlsplit
import re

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


def run_trusted_postgresql_openrouter_child(
    spec: WorkerProcessSpec,
    api_key: str,
    database_url: str,
    *,
    cwd: str,
    cancel_check: Callable[[], bool] | None = None,
    termination_grace_seconds: float = 1.0,
    poll_interval_seconds: float = 0.05,
) -> WorkerProcessRun:
    """Launch the fixed PostgreSQL/OpenRouter child with a minimal secret environment.

    The DSN is passed only as the value of the one allowlisted child environment
    variable. It is never serialized into the process spec, argv, or IPC frame.
    This convenience path remains POSIX-only, like the fixed child entry point.
    """
    if not isinstance(spec, WorkerProcessSpec):
        raise TypeError("spec must be a WorkerProcessSpec.")
    if (
        spec.backend != "postgresql"
        or spec.provider_id != "openrouter"
        or spec.api_key_env != "OPENROUTER_API_KEY"
        or spec.database_url_env != "WORKER_DATABASE_URL"
        or not isinstance(spec.model_id, str)
        or not spec.model_id.endswith(":free")
    ):
        raise WorkerChildError("Worker spec is outside the trusted PostgreSQL/OpenRouter profile.")
    try:
        key_size = len(api_key.encode("utf-8", errors="strict")) if isinstance(api_key, str) else 0
        dsn_size = len(database_url.encode("utf-8", errors="strict")) if isinstance(database_url, str) else 0
    except UnicodeEncodeError:
        raise WorkerChildError("Worker credentials are invalid Unicode.") from None
    if (
        not isinstance(api_key, str) or not api_key.strip() or key_size > 8192
        or any(ch in api_key for ch in "\r\n\x00")
    ):
        raise WorkerChildError("Provider credential is invalid for the trusted child profile.")
    if (
        not isinstance(database_url, str) or not database_url.strip()
        or dsn_size > 8192 or any(ch in database_url for ch in "\r\n\x00")
    ):
        raise WorkerChildError("Database credential is invalid for the trusted child profile.")
    try:
        parsed = urlsplit(database_url)
        valid_dsn = (
            parsed.scheme in {"postgres", "postgresql"}
            and bool(parsed.hostname)
            and parsed.path not in {"", "/"}
            and not parsed.fragment
        )
        _ = parsed.port
    except ValueError:
        valid_dsn = False
    if not valid_dsn:
        raise WorkerChildError("Database credential is invalid for the trusted child profile.")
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
    environment = {
        "OPENROUTER_API_KEY": api_key,
        "WORKER_DATABASE_URL": database_url,
    }
    if sys.platform.startswith("linux"):
        identity = current_linux_parent_thread_identity()
        if identity is None:
            raise WorkerChildError("Linux parent thread identity is unavailable.")
        parent_tid, parent_starttime = identity
        environment["_FURNITUREPRO_PARENT_PID"] = str(os.getpid())
        environment["_FURNITUREPRO_PARENT_TID"] = str(parent_tid)
        environment["_FURNITUREPRO_PARENT_STARTTIME"] = str(parent_starttime)
    launcher = PosixSubprocessLauncher(
        cwd=str(trusted_code_root), environment=environment
    )
    return run_supervised_worker_child(
        spec,
        (sys.executable, "-m", "orchestrator.worker_child_entry"),
        launcher,
        output_limit_bytes=spec.output_limit_bytes + 4,
        cancel_check=cancel_check,
        termination_grace_seconds=termination_grace_seconds,
        poll_interval_seconds=poll_interval_seconds,
    )

def run_trusted_yandex_lockbox_postgresql_openrouter_child(
    spec: WorkerProcessSpec,
    lockbox_secret_id: str,
    *,
    cwd: str,
    lockbox_version_id: str | None = None,
    cancel_check: Callable[[], bool] | None = None,
    termination_grace_seconds: float = 1.0,
    poll_interval_seconds: float = 0.05,
) -> WorkerProcessRun:
    """Launch a trusted PostgreSQL child that resolves its secrets from Yandex Lockbox.

    The parent receives and passes only non-secret Lockbox resource references.
    The child uses the VM-attached service account to fetch the API key and
    database DSN into memory. No provider credential or database URL is
    accepted by this launcher or placed in the parent environment.
    """
    if not isinstance(spec, WorkerProcessSpec):
        raise TypeError("spec must be a WorkerProcessSpec.")
    if (
        spec.backend != "postgresql"
        or spec.provider_id != "openrouter"
        or spec.api_key_env != "OPENROUTER_API_KEY"
        or spec.database_url_env != "WORKER_DATABASE_URL"
        or not isinstance(spec.model_id, str)
        or not spec.model_id.endswith(":free")
    ):
        raise WorkerChildError(
            "Worker spec is outside the trusted PostgreSQL/OpenRouter profile."
        )
    if (
        not isinstance(lockbox_secret_id, str)
        or re.fullmatch(r"[A-Za-z0-9_-]{1,50}", lockbox_secret_id) is None
    ):
        raise WorkerChildError("Yandex Lockbox secret reference is invalid.")
    if lockbox_version_id is not None and (
        not isinstance(lockbox_version_id, str)
        or re.fullmatch(r"[A-Za-z0-9_-]{1,50}", lockbox_version_id) is None
    ):
        raise WorkerChildError("Yandex Lockbox version reference is invalid.")
    if (
        not isinstance(cwd, str)
        or not Path(cwd).is_absolute()
        or not Path(cwd).is_dir()
    ):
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

    environment = {
        "FURNITUREPRO_YANDEX_LOCKBOX_SECRET_ID": lockbox_secret_id,
    }
    if lockbox_version_id is not None:
        environment["FURNITUREPRO_YANDEX_LOCKBOX_VERSION_ID"] = lockbox_version_id
    if sys.platform.startswith("linux"):
        identity = current_linux_parent_thread_identity()
        if identity is None:
            raise WorkerChildError("Linux parent thread identity is unavailable.")
        parent_tid, parent_starttime = identity
        environment["_FURNITUREPRO_PARENT_PID"] = str(os.getpid())
        environment["_FURNITUREPRO_PARENT_TID"] = str(parent_tid)
        environment["_FURNITUREPRO_PARENT_STARTTIME"] = str(parent_starttime)

    launcher = PosixSubprocessLauncher(
        cwd=str(trusted_code_root),
        environment=environment,
    )
    return run_supervised_worker_child(
        spec,
        (sys.executable, "-m", "orchestrator.worker_child_entry"),
        launcher,
        output_limit_bytes=spec.output_limit_bytes + 4,
        cancel_check=cancel_check,
        termination_grace_seconds=termination_grace_seconds,
        poll_interval_seconds=poll_interval_seconds,
    )

