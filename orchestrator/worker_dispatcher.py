"""Bounded concurrent dispatcher for independently configured workers.

The dispatcher shares no SQLite connection objects between threads. A runtime
factory must open fresh queue/store/approval/fleet connections for each worker.
"""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor, as_completed
from threading import Lock
from dataclasses import dataclass
from typing import Callable

from .approvals import SQLiteApprovalLedger
from .providers import ProviderGateway
from .storage import SQLiteRunStore
from .task_queue import SQLiteTaskQueue
from .worker import WorkerLoopReport, run_registered_worker_loop
from .worker_fleet import SQLiteWorkerFleet
from .worker_capabilities import WorkerCapabilityProfile


class DispatcherError(RuntimeError):
    """Raised when a fleet dispatch plan is invalid."""


@dataclass(frozen=True)
class WorkerRuntime:
    gateway: ProviderGateway
    queue: SQLiteTaskQueue
    store: SQLiteRunStore
    approvals: SQLiteApprovalLedger
    fleet: SQLiteWorkerFleet
    close: Callable[[], None]


@dataclass(frozen=True)
class WorkerDispatchResult:
    worker_id: str
    report: WorkerLoopReport | None
    error_code: str | None = None
    cleanup_error_code: str | None = None


@dataclass(frozen=True)
class FleetDispatchReport:
    workers_requested: int
    workers_started: int
    workers_succeeded: int
    workers_failed: int
    iterations: int
    executed: int
    idle: int
    blocked: int
    results: tuple[WorkerDispatchResult, ...]
    retry_scheduled: int = 0


def _validate_worker_ids(worker_ids: tuple[str, ...] | list[str]) -> tuple[str, ...]:
    if not isinstance(worker_ids, (tuple, list)) or not worker_ids:
        raise DispatcherError("worker_ids must be a non-empty list or tuple.")
    ids = tuple(worker_ids)
    if len(ids) != len(set(ids)):
        raise DispatcherError("worker_ids must be unique.")
    for worker_id in ids:
        if (not isinstance(worker_id, str) or not worker_id.strip()
                or len(worker_id) > 100
                or any(ord(ch) < 33 or ord(ch) > 126 for ch in worker_id)):
            raise DispatcherError("Each worker ID must be 1-100 printable non-space ASCII characters.")
    return ids


def run_worker_fleet_dispatch(
    worker_ids: tuple[str, ...] | list[str],
    runtime_factory: Callable[[str], WorkerRuntime],
    *,
    max_iterations_per_worker: int,
    max_parallel_workers: int,
    max_active_workers: int | None = None,
    heartbeat_interval_seconds: float = 10.0,
    idle_sleep_seconds: float = 2.0,
    max_idle_sleep_seconds: float = 30.0,
    worker_profiles: dict[str, WorkerCapabilityProfile] | None = None,
    should_stop: Callable[[], bool] | None = None,
) -> FleetDispatchReport:
    """Run one bounded polling loop per worker, with a hard concurrency cap.

    Runtime construction occurs inside each worker thread. The factory must
    return per-worker SQLite connections to the same local durable database.
    Failures are isolated per worker and reported by exception class only.
    No worker auto-approves, completes, advances, merges, or deploys work.
    """
    ids = _validate_worker_ids(worker_ids)
    if should_stop is not None and not callable(should_stop):
        raise DispatcherError("should_stop must be callable when supplied.")
    if not callable(runtime_factory):
        raise DispatcherError("runtime_factory must be callable.")
    if worker_profiles is not None:
        if not isinstance(worker_profiles, dict) or set(worker_profiles) != set(ids):
            raise DispatcherError("worker_profiles must define exactly one profile for every worker ID.")
        if any(not isinstance(p, WorkerCapabilityProfile) or p.worker_id != wid for wid, p in worker_profiles.items()):
            raise DispatcherError("Each capability profile must match its worker ID.")
    if (not isinstance(max_iterations_per_worker, int)
            or isinstance(max_iterations_per_worker, bool)
            or not 1 <= max_iterations_per_worker <= 100_000):
        raise DispatcherError("max_iterations_per_worker must be between 1 and 100000.")
    if (not isinstance(max_parallel_workers, int)
            or isinstance(max_parallel_workers, bool)
            or not 1 <= max_parallel_workers <= len(ids)):
        raise DispatcherError("max_parallel_workers must be between 1 and worker count.")
    if (max_active_workers is not None
            and (not isinstance(max_active_workers, int)
                 or isinstance(max_active_workers, bool)
                 or not 1 <= max_active_workers <= 10_000)):
        raise DispatcherError("max_active_workers must be between 1 and 10000.")

    def cancellation_requested() -> bool:
        if should_stop is None:
            return False
        value = should_stop()
        if not isinstance(value, bool):
            raise DispatcherError("should_stop must return a boolean.")
        return value

    # Runtime factories may initialize schemas on the same SQLite file.
    # Serialize only construction; worker loops still execute concurrently.
    runtime_factory_lock = Lock()

    def run_one(worker_id: str) -> WorkerDispatchResult:
        runtime = None
        result = None
        try:
            with runtime_factory_lock:
                runtime = runtime_factory(worker_id)
            if not isinstance(runtime, WorkerRuntime):
                raise DispatcherError("runtime_factory returned an invalid runtime.")
            if not all((
                isinstance(runtime.queue, SQLiteTaskQueue),
                isinstance(runtime.store, SQLiteRunStore),
                isinstance(runtime.approvals, SQLiteApprovalLedger),
                isinstance(runtime.fleet, SQLiteWorkerFleet),
                callable(runtime.close),
            )):
                raise DispatcherError("Worker runtime must own valid SQLite connections and a close callback.")
            report = run_registered_worker_loop(
                worker_id, runtime.gateway, runtime.queue, runtime.store,
                runtime.approvals, runtime.fleet,
                max_iterations=max_iterations_per_worker,
                max_active_workers=max_active_workers,
                heartbeat_interval_seconds=heartbeat_interval_seconds,
                idle_sleep_seconds=idle_sleep_seconds,
                max_idle_sleep_seconds=max_idle_sleep_seconds,
                should_stop=cancellation_requested if should_stop is not None else None,
                capability_profile=worker_profiles.get(worker_id) if worker_profiles else None,
            )
            result = WorkerDispatchResult(worker_id, report)
        except Exception as exc:
            result = WorkerDispatchResult(worker_id, None, type(exc).__name__)
        finally:
            if runtime is not None and callable(getattr(runtime, "close", None)):
                try:
                    runtime.close()
                except Exception as exc:
                    result = WorkerDispatchResult(
                        worker_id,
                        result.report if result is not None else None,
                        result.error_code if result is not None else None,
                        type(exc).__name__,
                    )
        return result or WorkerDispatchResult(worker_id, None, "WorkerResultMissing")

    results: dict[str, WorkerDispatchResult] = {}
    with ThreadPoolExecutor(
        max_workers=max_parallel_workers, thread_name_prefix="furniture-worker"
    ) as executor:
        futures = {executor.submit(run_one, worker_id): worker_id for worker_id in ids}
        for future in as_completed(futures):
            worker_id = futures[future]
            try:
                results[worker_id] = future.result()
            except Exception as exc:
                results[worker_id] = WorkerDispatchResult(
                    worker_id, None, type(exc).__name__
                )

    ordered = tuple(results[worker_id] for worker_id in ids)
    reports = [item.report for item in ordered if item.report is not None]
    return FleetDispatchReport(
        workers_requested=len(ids),
        workers_started=len(reports),
        workers_succeeded=sum(
            item.report is not None and item.error_code is None and item.cleanup_error_code is None
            for item in ordered
        ),
        workers_failed=sum(
            item.error_code is not None or item.cleanup_error_code is not None
            for item in ordered
        ),
        iterations=sum(report.iterations for report in reports),
        executed=sum(report.executed for report in reports),
        idle=sum(report.idle for report in reports),
        blocked=sum(report.blocked for report in reports),
        results=ordered,
        retry_scheduled=sum(report.retry_scheduled for report in reports),
    )
