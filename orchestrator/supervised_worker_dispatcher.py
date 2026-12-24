"""Cross-platform process-backed worker fleet dispatcher.

The POSIX and Windows paths use fixed trusted launchers with bounded
concurrency, per-worker result isolation, and no automatic retries.
"""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor, as_completed
import os
from dataclasses import dataclass
from pathlib import Path
from threading import Event, Lock
from typing import Callable

from .process_supervisor import ProcessCancelled
from .worker_process_client import (
    WorkerProcessRun,
    run_trusted_postgresql_openrouter_child,
    run_trusted_sqlite_openrouter_child,
)
from .worker_process_spec import WorkerProcessSpec
from .windows_worker_process_client import (
    run_trusted_postgresql_openrouter_windows_child,
    run_trusted_sqlite_openrouter_windows_child,
)


# Per-dispatch safety ceiling; this is not a cross-process/global fleet quota.
MAX_SUPERVISED_FLEET_PARALLEL_WORKERS = 4


class SupervisedFleetDispatchError(ValueError):
    """Raised when a supervised fleet plan is invalid."""


@dataclass(frozen=True)
class SupervisedWorkerResult:
    worker_id: str
    run: WorkerProcessRun | None
    error_code: str | None = None


@dataclass(frozen=True)
class SupervisedFleetReport:
    workers_requested: int
    workers_attempted: int
    workers_succeeded: int
    workers_failed: int
    results: tuple[SupervisedWorkerResult, ...]
    cancelled: bool


def run_supervised_worker_fleet(
    worker_ids: tuple[str, ...] | list[str],
    spec_factory: Callable[[str], WorkerProcessSpec],
    credential_resolver: Callable[[str], tuple[str, str | None]],
    *,
    max_parallel_workers: int,
    should_stop: Callable[[], bool] | None = None,
) -> SupervisedFleetReport:
    """Run a bounded fleet using fixed, trusted child launchers.

    credential_resolver returns (OpenRouter API key, PostgreSQL DSN or None).
    Secrets are resolved in the parent and passed only through the launcher's
    minimal child environment; they are never included in the process spec,
    argv, report, or raised error text. SQLite workers must return a None DSN.
    """
    if not isinstance(worker_ids, (tuple, list)) or not worker_ids:
        raise SupervisedFleetDispatchError("worker_ids must be a non-empty list or tuple.")
    ids = tuple(worker_ids)
    if any(
        not isinstance(item, str) or not item or len(item) > 100
        or any(ord(char) < 33 or ord(char) > 126 for char in item)
        for item in ids
    ):
        raise SupervisedFleetDispatchError("Each worker ID must be safe printable ASCII.")
    if len(ids) != len(set(ids)):
        raise SupervisedFleetDispatchError("worker_ids must be unique.")
    if not callable(spec_factory) or not callable(credential_resolver):
        raise SupervisedFleetDispatchError("Spec and credential resolvers must be callable.")
    if (
        isinstance(max_parallel_workers, bool)
        or not isinstance(max_parallel_workers, int)
        or not 1 <= max_parallel_workers <= min(len(ids), MAX_SUPERVISED_FLEET_PARALLEL_WORKERS)
    ):
        raise SupervisedFleetDispatchError(
            "max_parallel_workers must be between 1 and the per-dispatch safety ceiling."
        )
    if should_stop is not None and not callable(should_stop):
        raise SupervisedFleetDispatchError("should_stop must be callable when supplied.")

    specs: dict[str, WorkerProcessSpec] = {}
    for worker_id in ids:
        try:
            spec = spec_factory(worker_id)
        except Exception:
            raise SupervisedFleetDispatchError("Worker process specification could not be created.") from None
        if not isinstance(spec, WorkerProcessSpec) or spec.worker_id != worker_id:
            raise SupervisedFleetDispatchError("Each worker requires a matching validated process spec.")
        if spec.provider_id != "openrouter" or not spec.model_id.endswith(":free"):
            raise SupervisedFleetDispatchError("Only the trusted free-tier OpenRouter profile is supported.")
        specs[worker_id] = spec

    code_root = str(Path(__file__).resolve().parents[1])
    stop_event = Event()
    stop_callback_lock = Lock()

    def cancellation_requested() -> bool:
        if stop_event.is_set():
            return True
        if should_stop is None:
            return False
        try:
            with stop_callback_lock:
                requested = should_stop()
        except Exception:
            stop_event.set()
            return True
        if not isinstance(requested, bool):
            stop_event.set()
            return True
        if requested:
            stop_event.set()
        return stop_event.is_set()

    def run_one(worker_id: str) -> SupervisedWorkerResult:
        if cancellation_requested():
            return SupervisedWorkerResult(worker_id, None, "ProcessCancelled")
        spec = specs[worker_id]
        try:
            credentials = credential_resolver(worker_id)
            if (
                not isinstance(credentials, tuple) or len(credentials) != 2
                or not isinstance(credentials[0], str)
            ):
                raise SupervisedFleetDispatchError("Credential resolver returned an invalid result.")
            api_key, database_url = credentials
            if spec.backend == "sqlite":
                if database_url is not None:
                    raise SupervisedFleetDispatchError("SQLite workers must not receive a database URL.")
                launcher = (
                    run_trusted_sqlite_openrouter_windows_child
                    if os.name == "nt" else run_trusted_sqlite_openrouter_child
                )
                run = launcher(
                    spec, api_key, cwd=code_root,
                    cancel_check=cancellation_requested,
                )
            elif spec.backend == "postgresql":
                if not isinstance(database_url, str):
                    raise SupervisedFleetDispatchError("PostgreSQL workers require a database URL.")
                launcher = (
                    run_trusted_postgresql_openrouter_windows_child
                    if os.name == "nt" else run_trusted_postgresql_openrouter_child
                )
                run = launcher(
                    spec, api_key, database_url, cwd=code_root,
                    cancel_check=cancellation_requested,
                )
            else:
                raise SupervisedFleetDispatchError("Worker database backend is not supported.")
            return SupervisedWorkerResult(worker_id, run)
        except ProcessCancelled:
            stop_event.set()
            return SupervisedWorkerResult(worker_id, None, "ProcessCancelled")
        except Exception as exc:
            # Never include exception text: launcher/provider errors may contain secrets.
            return SupervisedWorkerResult(worker_id, None, type(exc).__name__)

    results: dict[str, SupervisedWorkerResult] = {}
    with ThreadPoolExecutor(
        max_workers=max_parallel_workers,
        thread_name_prefix="supervised-worker-parent",
    ) as executor:
        futures = {executor.submit(run_one, worker_id): worker_id for worker_id in ids}
        for future in as_completed(futures):
            worker_id = futures[future]
            try:
                results[worker_id] = future.result()
            except Exception as exc:
                results[worker_id] = SupervisedWorkerResult(
                    worker_id, None, type(exc).__name__
                )

    ordered = tuple(results[worker_id] for worker_id in ids)
    # Counts non-cancelled dispatch attempts; a launch failure may occur before OS process creation.
    attempted = sum(item.error_code != "ProcessCancelled" for item in ordered)
    succeeded = sum(item.run is not None and item.error_code is None for item in ordered)
    failed = sum(item.error_code not in {None, "ProcessCancelled"} for item in ordered)
    return SupervisedFleetReport(
        workers_requested=len(ids),
        workers_attempted=attempted,
        workers_succeeded=succeeded,
        workers_failed=failed,
        results=ordered,
        cancelled=stop_event.is_set(),
    )
