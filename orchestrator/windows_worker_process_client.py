"""Fixed Windows worker launchers backed by Job Object supervision."""
from __future__ import annotations

import os
from pathlib import Path
import sys
from urllib.parse import urlsplit
from typing import Callable

from .process_supervisor import ProcessCancelled
from .worker_child import WorkerChildError
from .worker_process_client import WorkerProcessRun, run_supervised_worker_child
from .worker_process_spec import WorkerProcessSpec
from .windows_subprocess_launcher import WindowsSubprocessLauncher


def _trusted_windows_environment(api_key: str, database_url: str | None) -> dict[str, str]:
    """Build a minimal Windows environment; never copy the parent environment wholesale."""
    system_root = os.environ.get("SystemRoot") or os.environ.get("SYSTEMROOT")
    if not isinstance(system_root, str) or not system_root or not os.path.isabs(system_root):
        raise WorkerChildError("Windows system root is unavailable for the trusted child.")
    system32 = os.path.join(system_root, "System32")
    python_dir = os.path.dirname(os.path.abspath(sys.executable))
    environment = {
        "SYSTEMROOT": system_root,
        "WINDIR": system_root,
        "PATH": os.pathsep.join((python_dir, system32)),
    }
    for name in ("TEMP", "TMP"):
        value = os.environ.get(name)
        if isinstance(value, str) and value and os.path.isabs(value):
            environment[name] = value
    environment["OPENROUTER_API_KEY"] = api_key
    if database_url is not None:
        environment["WORKER_DATABASE_URL"] = database_url
    return environment


def _run_windows_worker(
    spec: WorkerProcessSpec,
    api_key: str,
    database_url: str | None,
    *,
    cwd: str,
    cancel_check: Callable[[], bool] | None,
    termination_grace_seconds: float,
    poll_interval_seconds: float,
) -> WorkerProcessRun:
    if os.name != "nt":
        raise WorkerChildError("The trusted Windows worker launcher requires Windows.")
    if not isinstance(spec, WorkerProcessSpec):
        raise TypeError("spec must be a WorkerProcessSpec.")
    if (not isinstance(api_key, str) or not api_key.strip()
            or len(api_key.encode("utf-8", errors="strict")) > 8192
            or any(ch in api_key for ch in "\r\n\x00")):
        raise WorkerChildError("Provider credential is invalid for the trusted child profile.")
    if database_url is not None:
        if (not isinstance(database_url, str) or not database_url.strip()
                or len(database_url.encode("utf-8", errors="strict")) > 8192
                or any(ch in database_url for ch in "\r\n\x00")):
            raise WorkerChildError("Database credential is invalid for the trusted child profile.")
        try:
            parsed = urlsplit(database_url)
            valid_dsn = (parsed.scheme in {"postgres", "postgresql"} and bool(parsed.hostname)
                         and parsed.path not in {"", "/"} and not parsed.fragment)
            _ = parsed.port
        except ValueError:
            valid_dsn = False
        if not valid_dsn:
            raise WorkerChildError("Database credential is invalid for the trusted child profile.")
    if not isinstance(cwd, str) or not Path(cwd).is_absolute() or not Path(cwd).is_dir():
        raise ValueError("cwd must be an existing absolute project directory.")
    try:
        trusted_root = Path(__file__).resolve().parents[1]
        requested_root = Path(cwd).resolve(strict=True)
    except (OSError, RuntimeError):
        raise ValueError("cwd must resolve to the trusted worker package root.") from None
    if requested_root != trusted_root:
        raise ValueError("cwd must resolve to the trusted worker package root.")
    environment = _trusted_windows_environment(api_key, database_url)
    launcher = WindowsSubprocessLauncher(cwd=str(trusted_root), environment=environment)
    return run_supervised_worker_child(
        spec,
        (os.path.abspath(sys.executable), "-m", "orchestrator.worker_child_entry"),
        launcher,
        output_limit_bytes=spec.output_limit_bytes + 4,
        cancel_check=cancel_check,
        termination_grace_seconds=termination_grace_seconds,
        poll_interval_seconds=poll_interval_seconds,
    )


def run_trusted_sqlite_openrouter_windows_child(
    spec: WorkerProcessSpec,
    api_key: str,
    *,
    cwd: str,
    cancel_check: Callable[[], bool] | None = None,
    termination_grace_seconds: float = 1.0,
    poll_interval_seconds: float = 0.05,
) -> WorkerProcessRun:
    if (spec.backend != "sqlite" or spec.provider_id != "openrouter"
            or spec.api_key_env != "OPENROUTER_API_KEY"
            or not spec.model_id.endswith(":free")):
        raise WorkerChildError("Worker spec is outside the trusted SQLite/OpenRouter profile.")
    if spec.database_url_env is not None:
        raise WorkerChildError("SQLite worker spec cannot reference a database URL.")
    return _run_windows_worker(
        spec, api_key, None, cwd=cwd, cancel_check=cancel_check,
        termination_grace_seconds=termination_grace_seconds,
        poll_interval_seconds=poll_interval_seconds,
    )


def run_trusted_postgresql_openrouter_windows_child(
    spec: WorkerProcessSpec,
    api_key: str,
    database_url: str,
    *,
    cwd: str,
    cancel_check: Callable[[], bool] | None = None,
    termination_grace_seconds: float = 1.0,
    poll_interval_seconds: float = 0.05,
) -> WorkerProcessRun:
    if (spec.backend != "postgresql" or spec.provider_id != "openrouter"
            or spec.api_key_env != "OPENROUTER_API_KEY"
            or spec.database_url_env != "WORKER_DATABASE_URL"
            or not spec.model_id.endswith(":free")):
        raise WorkerChildError("Worker spec is outside the trusted PostgreSQL/OpenRouter profile.")
    return _run_windows_worker(
        spec, api_key, database_url, cwd=cwd, cancel_check=cancel_check,
        termination_grace_seconds=termination_grace_seconds,
        poll_interval_seconds=poll_interval_seconds,
    )
