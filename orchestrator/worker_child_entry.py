"""Fixed executable entry point for supervised SQLite/PostgreSQL OpenRouter workers."""
from __future__ import annotations

import os
import sys

from .worker_parent_death import install_linux_parent_death_signal


_ALLOWED_ENVIRONMENT_NAMES = ("OPENROUTER_API_KEY", "WORKER_DATABASE_URL")
_PARENT_PID_ENVIRONMENT_NAME = "_FURNITUREPRO_PARENT_PID"
_PARENT_TID_ENVIRONMENT_NAME = "_FURNITUREPRO_PARENT_TID"
_PARENT_STARTTIME_ENVIRONMENT_NAME = "_FURNITUREPRO_PARENT_STARTTIME"


def _connect_postgresql(database_url: str):
    """Open PostgreSQL only after enforcing certificate and hostname verification."""
    # Keep the check at the actual connection boundary as defense in depth;
    # the child bootstrap also validates the DSN before constructing runtime.
    from .worker_child import _validate_database_url

    _validate_database_url(database_url)
    import psycopg

    return psycopg.connect(
        database_url,
        connect_timeout=10,
        application_name="furniturepro-worker-child",
        options=(
            "-c statement_timeout=90000 "
            "-c lock_timeout=30000 "
            "-c idle_in_transaction_session_timeout=120000"
        ),
    )


def main() -> int:
    """Install lifecycle protection, then serve exactly one framed request."""
    # This must precede worker_child/worker_runtime imports. On Linux, absence
    # of the trusted parent PID is a hard failure rather than a silent fallback.
    try:
        install_linux_parent_death_signal(
            os.environ.get(_PARENT_PID_ENVIRONMENT_NAME, ""),
            os.environ.get(_PARENT_TID_ENVIRONMENT_NAME, ""),
            os.environ.get(_PARENT_STARTTIME_ENVIRONMENT_NAME, ""),
        )
    except Exception:
        # Fail closed without printing process metadata or environment values.
        return 2
    from .worker_child import serve_worker_child
    from .worker_runtime import run_trusted_worker_runtime

    environment = {
        name: os.environ[name]
        for name in _ALLOWED_ENVIRONMENT_NAMES
        if name in os.environ
    }
    try:
        serve_worker_child(
            sys.stdin.buffer,
            sys.stdout.buffer,
            environment=environment,
            allowed_environment_names=_ALLOWED_ENVIRONMENT_NAMES,
            runtime_factory=run_trusted_worker_runtime,
            postgresql_connect=_connect_postgresql,
        )
    except Exception:
        # Never print a traceback: process errors can contain paths or secrets.
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
