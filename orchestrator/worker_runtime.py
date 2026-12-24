"""Trusted SQLite/PostgreSQL runtime registry for supervised child processes.

Only the fixed OpenRouter HTTPS adapter is registered. Model IDs must carry
the :free suffix and must also have a current operator verification in the
durable free-tier registry before any provider request is sent.
"""
from __future__ import annotations

from contextlib import ExitStack
from pathlib import Path
import time

from .approvals import SQLiteApprovalLedger
from .openrouter import OpenRouterFreeAdapter
from .provider_usage import SQLiteProviderUsageLedger
from .providers import ProviderConfig, ProviderGateway
from .quota_ledger import DailyUsageLedger
from .free_tier_registry import SQLiteFreeTierRegistry
from .storage import SQLiteRunStore
from .task_queue import SQLiteTaskQueue
from .worker import run_worker_loop
from .worker_process_spec import WorkerProcessSpec
from .postgresql_approvals import PostgreSQLApprovalLedger
from .postgresql_fenced_run_store import PostgreSQLFencedRunStore
from .postgresql_free_tier_registry import PostgreSQLFreeTierRegistry
from .postgresql_provider_usage import PostgreSQLProviderUsageLedger
from .postgresql_quota_ledger import PostgreSQLDailyUsageLedger
from .postgresql_task_queue import PostgreSQLTaskQueue
from .postgresql_worker import run_postgresql_worker_loop


_SUPPORTED_PROVIDER = "openrouter"
_PROVIDER_REQUESTS_PER_RUN = 10
_PROVIDER_REQUESTS_PER_DAY = 40
_MAX_PROVIDER_REQUEST_SECONDS = 120


def run_trusted_sqlite_worker_runtime(
    spec: WorkerProcessSpec,
    database_connection: object,
    api_key: str,
    execution_context,
) -> dict[str, object]:
    """Run the existing queue lifecycle using a code-defined provider registry.

    The initial supervised runtime deliberately supports SQLite only. All
    ledgers share the configured durable database file; no endpoint, import
    path, adapter class, or provider fallback is accepted from the process spec.
    """
    if not isinstance(spec, WorkerProcessSpec):
        raise ValueError("A validated WorkerProcessSpec is required.")
    if spec.backend != "sqlite" or not spec.sqlite_database_path:
        raise ValueError("The trusted child runtime currently supports SQLite only.")
    if spec.provider_id != _SUPPORTED_PROVIDER:
        raise ValueError("The requested provider is not in the trusted child registry.")
    if not isinstance(spec.model_id, str) or not spec.model_id.endswith(":free"):
        raise ValueError("The trusted OpenRouter runtime accepts only :free model IDs.")
    if not isinstance(api_key, str) or not api_key.strip():
        raise ValueError("A resolved provider credential is required.")
    if not callable(getattr(execution_context, "raise_if_cancelled", None)) or not callable(
        getattr(execution_context, "remaining_seconds", None)
    ):
        raise ValueError("A bounded child execution context is required.")
    if database_connection is None or not callable(getattr(database_connection, "close", None)):
        raise ValueError("A child-owned SQLite connection is required.")
    execute = getattr(database_connection, "execute", None)
    if not callable(execute):
        raise ValueError("The child-owned SQLite connection cannot report its database path.")
    try:
        database_list = execute("PRAGMA database_list").fetchall()
        main_databases = [
            row for row in database_list
            if len(row) >= 3 and row[1] == "main"
        ]
        connected_path = main_databases[0][2] if len(main_databases) == 1 else None
        expected_path = Path(spec.sqlite_database_path).expanduser().resolve()
        actual_path = Path(connected_path).expanduser().resolve() if connected_path else None
    except Exception:
        raise ValueError("The child-owned SQLite connection path could not be verified.") from None
    if actual_path is None or actual_path != expected_path:
        raise ValueError("The child-owned SQLite connection does not match the worker database path.")

    database_path = spec.sqlite_database_path
    with ExitStack() as stack:
        queue = SQLiteTaskQueue(database_path)
        stack.callback(queue.close)
        store = SQLiteRunStore(database_path)
        stack.callback(store.close)
        approvals = SQLiteApprovalLedger(database_path)
        stack.callback(approvals.close)
        request_quota = DailyUsageLedger(database_path)
        stack.callback(request_quota.close)
        provider_usage = SQLiteProviderUsageLedger(database_path)
        stack.callback(provider_usage.close)
        free_tier_registry = SQLiteFreeTierRegistry(database_path)
        stack.callback(free_tier_registry.close)

        adapter = OpenRouterFreeAdapter(
            model_id=spec.model_id,
            api_key_value=api_key,
            timeout_seconds=30.0,
            max_response_bytes=256_000,
            max_tokens=1024,
        )
        config = ProviderConfig(
            provider_id=_SUPPORTED_PROVIDER,
            model_id=spec.model_id,
            free_tier_only=True,
            require_verified_free_tier=True,
            max_requests_per_run=_PROVIDER_REQUESTS_PER_RUN,
            max_requests_per_day=_PROVIDER_REQUESTS_PER_DAY,
            max_input_chars=20_000,
            max_output_chars=8_000,
            max_total_chars_per_run=60_000,
            max_execution_seconds=min(
                _MAX_PROVIDER_REQUEST_SECONDS,
                spec.execution_timeout_seconds,
            ),
        )
        gateway = ProviderGateway(
            config,
            adapter,
            usage_ledger=request_quota,
            telemetry_ledger=provider_usage,
            free_tier_registry=free_tier_registry,
        )

        def should_stop() -> bool:
            execution_context.raise_if_cancelled()
            return False

        def bounded_sleep(seconds: float) -> None:
            execution_context.raise_if_cancelled()
            remaining = execution_context.remaining_seconds()
            time.sleep(min(float(seconds), remaining))
            execution_context.raise_if_cancelled()

        report = run_worker_loop(
            spec.worker_id,
            gateway,
            queue,
            store,
            approvals,
            max_iterations=spec.max_iterations,
            should_stop=should_stop,
            idle_sleep_seconds=1.0,
            max_idle_sleep_seconds=8.0,
            idle_jitter_ratio=0.0,
            jitter_source=lambda: 0.5,
            sleeper=bounded_sleep,
            lease_seconds=spec.lease_seconds,
        )
        execution_context.raise_if_cancelled()
        return {
            "worker_id": report.worker_id,
            "iterations": report.iterations,
            "executed": report.executed,
            "idle": report.idle,
            "blocked": report.blocked,
            "retry_scheduled": report.retry_scheduled,
            "stop_reason": report.stop_reason,
        }


def run_trusted_postgresql_worker_runtime(
    spec: WorkerProcessSpec,
    connection_factory: object,
    api_key: str,
    execution_context,
) -> dict[str, object]:
    """Run the registered OpenRouter worker over trusted PostgreSQL adapters.

    The caller supplies a child-private callable, never a DSN or connector
    configuration. Schema migrations are deliberately operator-managed and
    are never run by worker startup.
    """
    if not isinstance(spec, WorkerProcessSpec):
        raise ValueError("A validated WorkerProcessSpec is required.")
    if (spec.backend != "postgresql"
            or spec.database_url_env != "WORKER_DATABASE_URL"
            or spec.api_key_env != "OPENROUTER_API_KEY"):
        raise ValueError("The PostgreSQL worker spec is outside the trusted profile.")
    if spec.provider_id != _SUPPORTED_PROVIDER:
        raise ValueError("The requested provider is not in the trusted child registry.")
    if not isinstance(spec.model_id, str) or not spec.model_id.endswith(":free"):
        raise ValueError("The trusted OpenRouter runtime accepts only :free model IDs.")
    if not isinstance(api_key, str) or not api_key.strip():
        raise ValueError("A resolved provider credential is required.")
    if (not callable(getattr(execution_context, "raise_if_cancelled", None))
            or not callable(getattr(execution_context, "remaining_seconds", None))):
        raise ValueError("A bounded child execution context is required.")
    if not callable(connection_factory) or not callable(
        getattr(connection_factory, "close", None)
    ):
        raise ValueError("A child-owned PostgreSQL connection factory is required.")

    queue = PostgreSQLTaskQueue(connection_factory)
    store = PostgreSQLFencedRunStore(connection_factory)
    approvals = PostgreSQLApprovalLedger(connection_factory)
    request_quota = PostgreSQLDailyUsageLedger(connection_factory)
    provider_usage = PostgreSQLProviderUsageLedger(connection_factory)
    free_tier_registry = PostgreSQLFreeTierRegistry(connection_factory)

    adapter = OpenRouterFreeAdapter(
        model_id=spec.model_id,
        api_key_value=api_key,
        timeout_seconds=30.0,
        max_response_bytes=256_000,
        max_tokens=1024,
    )
    config = ProviderConfig(
        provider_id=_SUPPORTED_PROVIDER,
        model_id=spec.model_id,
        free_tier_only=True,
        require_verified_free_tier=True,
        max_requests_per_run=_PROVIDER_REQUESTS_PER_RUN,
        max_requests_per_day=_PROVIDER_REQUESTS_PER_DAY,
        max_input_chars=20_000,
        max_output_chars=8_000,
        max_total_chars_per_run=60_000,
        max_execution_seconds=min(
            _MAX_PROVIDER_REQUEST_SECONDS,
            spec.execution_timeout_seconds,
        ),
    )
    gateway = ProviderGateway(
        config,
        adapter,
        usage_ledger=request_quota,
        telemetry_ledger=provider_usage,
        free_tier_registry=free_tier_registry,
    )

    def should_stop() -> bool:
        execution_context.raise_if_cancelled()
        return False

    def bounded_sleep(seconds: float) -> None:
        execution_context.raise_if_cancelled()
        remaining = execution_context.remaining_seconds()
        time.sleep(min(float(seconds), remaining))
        execution_context.raise_if_cancelled()

    report = run_postgresql_worker_loop(
        spec.worker_id,
        gateway,
        queue,
        store,
        approvals,
        max_iterations=spec.max_iterations,
        should_stop=should_stop,
        idle_sleep_seconds=1.0,
        max_idle_sleep_seconds=8.0,
        idle_jitter_ratio=0.0,
        jitter_source=lambda: 0.5,
        sleeper=bounded_sleep,
        lease_seconds=spec.lease_seconds,
        connection_factory=connection_factory,
    )
    execution_context.raise_if_cancelled()
    return {
        "worker_id": report.worker_id,
        "iterations": report.iterations,
        "executed": report.executed,
        "idle": report.idle,
        "blocked": report.blocked,
        "retry_scheduled": report.retry_scheduled,
        "stop_reason": report.stop_reason,
    }


def run_trusted_worker_runtime(
    spec: WorkerProcessSpec,
    database_resource: object,
    api_key: str,
    execution_context,
) -> dict[str, object]:
    """Dispatch only to fixed, code-registered SQLite or PostgreSQL runtimes."""
    if not isinstance(spec, WorkerProcessSpec):
        raise ValueError("A validated WorkerProcessSpec is required.")
    if spec.backend == "sqlite":
        return run_trusted_sqlite_worker_runtime(
            spec, database_resource, api_key, execution_context
        )
    if spec.backend == "postgresql":
        return run_trusted_postgresql_worker_runtime(
            spec, database_resource, api_key, execution_context
        )
    raise ValueError("The requested database backend is not registered.")
