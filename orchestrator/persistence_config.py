"""Fail-closed deployment configuration for persistence topology.

This module validates deployment intent and environment only. It does not open
a database. SQLite is supported for a single host. PostgreSQL adapters and
real-server integration tests exist, but durable worker orchestration is not
yet enabled by this configuration gate.
"""
from __future__ import annotations

from dataclasses import dataclass, field
import os
from urllib.parse import parse_qsl, urlsplit


class PersistenceConfigurationError(ValueError):
    """Raised when persistence settings cannot safely support the worker topology."""


@dataclass(frozen=True)
class PersistenceConfiguration:
    backend: str
    topology: str
    worker_enabled: bool
    sqlite_path: str
    github_actions: bool
    database_host: str | None = None
    database_url: str | None = field(default=None, repr=False)

    @property
    def adapter_implemented(self) -> bool:
        return self.backend in {"sqlite", "postgresql"}

    @property
    def runtime_ready(self) -> bool:
        return self.backend == "sqlite" and not (
            self.github_actions and self.worker_enabled
        )

    def public_summary(self) -> dict[str, object]:
        """Return safe diagnostics; never include connection strings or credentials."""
        return {
            "backend": self.backend,
            "topology": self.topology,
            "worker_enabled": self.worker_enabled,
            "sqlite_path": self.sqlite_path if self.backend == "sqlite" else None,
            "database_host": self.database_host,
            "adapter_implemented": self.adapter_implemented,
            "runtime_ready": self.runtime_ready,
            "github_actions": self.github_actions,
        }


def _boolean(value: str | None, name: str, *, default: bool = False) -> bool:
    if value is None:
        return default
    normalized = value.strip().lower()
    if normalized in {"1", "true", "yes", "on"}:
        return True
    if normalized in {"0", "false", "no", "off"}:
        return False
    raise PersistenceConfigurationError(f"{name} must be a boolean value.")


def _postgres_target(database_url: str | None) -> str:
    if not isinstance(database_url, str) or not database_url.strip():
        raise PersistenceConfigurationError(
            "DATABASE_URL is required when the PostgreSQL backend is selected."
        )
    try:
        parsed = urlsplit(database_url.strip())
        # Accessing .port also validates malformed port values.
        _ = parsed.port
        query_pairs = parse_qsl(parsed.query, keep_blank_values=True)
    except ValueError as exc:
        raise PersistenceConfigurationError(
            "DATABASE_URL is malformed; connection details were not displayed."
        ) from exc
    if parsed.scheme not in {"postgres", "postgresql"} or not parsed.hostname:
        raise PersistenceConfigurationError(
            "DATABASE_URL must use postgres:// or postgresql:// and include a host."
        )
    if parsed.fragment:
        raise PersistenceConfigurationError(
            "DATABASE_URL must not contain a fragment."
        )
    ssl_modes = [value for key, value in query_pairs if key.lower() == "sslmode"]
    if ssl_modes != ["verify-full"]:
        raise PersistenceConfigurationError(
            "PostgreSQL DATABASE_URL must set exactly one sslmode=verify-full parameter."
        )
    return parsed.hostname


def load_persistence_configuration(
    environ: dict[str, str] | None = None,
) -> PersistenceConfiguration:
    """Parse and validate deployment settings without connecting to a database.

    Environment variables:
      AI_DEV_PERSISTENCE_BACKEND=sqlite|postgresql
      AI_DEV_WORKER_TOPOLOGY=single_host|multi_host
      AI_DEV_WORKER_ENABLED=true|false
      AI_DEV_SQLITE_PATH=path
      DATABASE_URL=postgresql connection URI (TLS required)
    """
    env = os.environ if environ is None else environ
    backend = env.get("AI_DEV_PERSISTENCE_BACKEND", "sqlite").strip().lower()
    topology = env.get("AI_DEV_WORKER_TOPOLOGY", "single_host").strip().lower()
    if backend not in {"sqlite", "postgresql"}:
        raise PersistenceConfigurationError(
            "AI_DEV_PERSISTENCE_BACKEND must be sqlite or postgresql."
        )
    if topology not in {"single_host", "multi_host"}:
        raise PersistenceConfigurationError(
            "AI_DEV_WORKER_TOPOLOGY must be single_host or multi_host."
        )

    worker_enabled = _boolean(env.get("AI_DEV_WORKER_ENABLED"), "AI_DEV_WORKER_ENABLED")
    github_actions = _boolean(env.get("GITHUB_ACTIONS"), "GITHUB_ACTIONS")
    sqlite_path = env.get("AI_DEV_SQLITE_PATH", "./data/ai_developer.sqlite").strip()
    if not sqlite_path:
        raise PersistenceConfigurationError("AI_DEV_SQLITE_PATH must not be empty.")

    if backend == "sqlite":
        if topology == "multi_host":
            raise PersistenceConfigurationError(
                "SQLite cannot coordinate a multi-host worker fleet; select a shared PostgreSQL backend."
            )
        if worker_enabled and sqlite_path == ":memory:":
            raise PersistenceConfigurationError(
                "An in-memory SQLite database cannot persist worker leases across connections."
            )
        if github_actions and worker_enabled:
            raise PersistenceConfigurationError(
                "GitHub-hosted runners are ephemeral; SQLite cannot be used for enabled workers across Actions runs."
            )
        return PersistenceConfiguration(
            backend=backend,
            topology=topology,
            worker_enabled=worker_enabled,
            sqlite_path=sqlite_path,
            github_actions=github_actions,
        )

    database_url = env.get("DATABASE_URL")
    database_host = _postgres_target(database_url)
    return PersistenceConfiguration(
        backend=backend,
        topology=topology,
        worker_enabled=worker_enabled,
        sqlite_path=sqlite_path,
        github_actions=github_actions,
        database_host=database_host,
        database_url=database_url,
    )


def main() -> int:
    """Print a credential-free readiness report for deployment operators."""
    import json
    import sys

    try:
        config = load_persistence_configuration()
    except PersistenceConfigurationError as exc:
        print(json.dumps({"ready": False, "error": str(exc)}), file=sys.stderr)
        return 2

    summary = config.public_summary()
    if config.backend == "postgresql":
        summary["ready"] = False
        summary["blocker"] = (
            "PostgreSQL adapters and worker APIs exist, but runtime activation "
            "is blocked pending least-privilege database roles, deployed TLS "
            "verification, Lockbox/IAM validation, service containment, and "
            "operator-reviewed recovery controls."
        )
        print(json.dumps(summary, sort_keys=True))
        return 3
    if not config.adapter_implemented:
        summary["ready"] = False
        summary["blocker"] = (
            "PostgreSQL adapters and integration tests exist, but queued-worker "
            "orchestration, shared quota/approval enforcement, and production "
            "operations are not enabled. Keep worker startup disabled."
        )
        print(json.dumps(summary, sort_keys=True))
        return 3
    summary["ready"] = config.runtime_ready
    if not config.runtime_ready:
        summary["blocker"] = "The selected SQLite deployment is not durable across GitHub-hosted Actions runs."
    print(json.dumps(summary, sort_keys=True))
    return 0 if config.runtime_ready else 2


if __name__ == "__main__":
    raise SystemExit(main())
