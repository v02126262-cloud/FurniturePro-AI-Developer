"""Cross-platform process-backed worker fleet dispatcher.

The POSIX and Windows paths use fixed trusted launchers with bounded
concurrency, per-worker result isolation, and no automatic retries.
"""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor, as_completed
import os
from dataclasses import dataclass
from pathlib import Path
from threading import Event, Lock, Thread

# A permanently blocked caller callback must not create an unbounded number of
# daemon threads across repeated fleet dispatches in one parent process.
_STOP_CALLBACK_WATCHER_SLOT = Lock()
from time import monotonic
from typing import Callable

from .postgresql_worker_process_slots import (
    PostgreSQLWorkerProcessSlotRegistry,
    WorkerProcessSlotReservation,
)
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


# Per-dispatch safety ceiling; the optional coordinator adds a shared fleet cap.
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
    slot_registry: PostgreSQLWorkerProcessSlotRegistry | None = None,
    slot_scope_id: str | None = None,
    global_capacity: int | None = None,
    slot_lease_seconds: int = 30,
) -> SupervisedFleetReport:
    """Run a bounded fleet using fixed, trusted child launchers.

    The optional process-slot coordinator is explicit and opt-in. The parent
    reserves a slot before resolving provider credentials or starting an OS
    child, renews while that child runs, and releases only after the trusted
    launcher confirms complete process-group/Job Object cleanup. If cleanup
    cannot be confirmed, the lease is deliberately left to expire.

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
    slot_requested = any(value is not None for value in (
        slot_registry, slot_scope_id, global_capacity,
    ))
    if slot_requested:
        if not isinstance(slot_registry, PostgreSQLWorkerProcessSlotRegistry):
            raise SupervisedFleetDispatchError("A trusted PostgreSQL process-slot registry is required.")
        if not isinstance(slot_scope_id, str) or not slot_scope_id:
            raise SupervisedFleetDispatchError("A shared process-slot scope ID is required.")
        if (
            isinstance(global_capacity, bool)
            or not isinstance(global_capacity, int)
            or not 1 <= global_capacity <= 256
        ):
            raise SupervisedFleetDispatchError("global_capacity must be between 1 and 256.")
        if (
            isinstance(slot_lease_seconds, bool)
            or not isinstance(slot_lease_seconds, int)
            or not 5 <= slot_lease_seconds <= 900
        ):
            raise SupervisedFleetDispatchError("slot_lease_seconds must be between 5 and 900.")
    elif slot_lease_seconds != 30:
        raise SupervisedFleetDispatchError(
            "slot_lease_seconds requires an explicitly configured process-slot registry."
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
    stop_watcher_stop = Event()
    stop_callback_lock = Lock()
    stop_callback_running_since: list[float | None] = [None]
    stop_callback_timeout_seconds = 1.0

    def watch_stop_callback() -> None:
        # Never execute caller code on a process-supervision thread. A blocked
        # callback must not prevent the supervisor from observing lease loss,
        # deadlines, or cancellation. A callback that takes too long fails closed.
        while not stop_watcher_stop.is_set() and not stop_event.is_set():
            callback_started_at = monotonic()
            with stop_callback_lock:
                stop_callback_running_since[0] = callback_started_at
            try:
                requested = should_stop()
            except BaseException:
                stop_event.set()
                return
            finally:
                callback_elapsed = monotonic() - callback_started_at
                with stop_callback_lock:
                    stop_callback_running_since[0] = None
                # Also enforce the deadline when the callback returns between
                # supervisor polls; otherwise a slow callback could evade the
                # timeout simply by finishing before the next cancellation check.
                if callback_elapsed >= stop_callback_timeout_seconds:
                    stop_event.set()
            if not isinstance(requested, bool):
                stop_event.set()
                return
            if requested:
                stop_event.set()
                return
            stop_watcher_stop.wait(0.05)

    stop_watcher: Thread | None = None
    if should_stop is not None:
        # A caller callback can block forever and Python cannot safely kill a
        # thread. Permit only one such watcher per parent process. If it is
        # already occupied, fail this dispatch closed rather than leaking an
        # unbounded number of daemon threads under repeated stuck callbacks.
        if not _STOP_CALLBACK_WATCHER_SLOT.acquire(blocking=False):
            stop_event.set()
        else:
            def watch_stop_callback_with_slot() -> None:
                try:
                    watch_stop_callback()
                finally:
                    _STOP_CALLBACK_WATCHER_SLOT.release()

            stop_watcher = Thread(
                target=watch_stop_callback_with_slot,
                name="supervised-worker-stop-watcher",
                daemon=True,
            )
            try:
                stop_watcher.start()
            except BaseException:
                _STOP_CALLBACK_WATCHER_SLOT.release()
                stop_event.set()

    def cancellation_requested() -> bool:
        if stop_event.is_set():
            return True
        if should_stop is None:
            return False
        with stop_callback_lock:
            callback_started = stop_callback_running_since[0]
        if (
            callback_started is not None
            and monotonic() - callback_started >= stop_callback_timeout_seconds
        ):
            stop_event.set()
        return stop_event.is_set()

    def run_one(worker_id: str) -> SupervisedWorkerResult:
        if cancellation_requested():
            return SupervisedWorkerResult(worker_id, None, "ProcessCancelled")
        spec = specs[worker_id]
        reservation: WorkerProcessSlotReservation | None = None
        heartbeat_stop = Event()
        lease_lost = Event()
        heartbeat_thread: Thread | None = None
        heartbeat_started = False
        lease_deadline: list[float] | None = None
        launcher_invoked = False
        safe_to_release = False
        outcome: WorkerProcessRun | None = None
        error_code: str | None = None

        def worker_cancelled() -> bool:
            # The heartbeat network call may stall without reporting failure.
            # Enforce the last confirmed lease deadline from the supervisor's
            # regular cancellation polls, independently of that thread.
            if lease_deadline is not None and monotonic() >= lease_deadline[0]:
                lease_lost.set()
            if lease_lost.is_set():
                stop_event.set()
                return True
            return cancellation_requested()

        try:
            if slot_registry is not None:
                reserve_started_at = monotonic()
                reservation = slot_registry.reserve(
                    slot_scope_id, worker_id,
                    capacity=global_capacity,
                    lease_seconds=slot_lease_seconds,
                )
                if reservation is None:
                    error_code = "GlobalProcessCapacityReached"

            if error_code is None and reservation is not None:
                # Credential resolution is caller-controlled and may stall. Do
                # not renew a process slot until credentials are ready and a
                # child is about to launch; otherwise a stuck resolver can hold
                # global capacity indefinitely without owning an OS process.
                lease_deadline = [reserve_started_at + slot_lease_seconds]

            if error_code is None and worker_cancelled():
                safe_to_release = reservation is not None
                error_code = "ProcessCancelled"

            credentials = None
            if error_code is None:
                try:
                    credentials = credential_resolver(worker_id)
                except Exception as exc:
                    safe_to_release = reservation is not None
                    error_code = type(exc).__name__

            if error_code is None and (
                not isinstance(credentials, tuple) or len(credentials) != 2
                or not isinstance(credentials[0], str)
            ):
                safe_to_release = reservation is not None
                error_code = "SupervisedFleetDispatchError"

            if error_code is None:
                api_key, database_url = credentials
                if worker_cancelled():
                    safe_to_release = reservation is not None
                    error_code = "ProcessCancelled"
                elif spec.backend == "sqlite" and database_url is not None:
                    safe_to_release = reservation is not None
                    error_code = "SupervisedFleetDispatchError"
                elif spec.backend == "postgresql" and not isinstance(database_url, str):
                    safe_to_release = reservation is not None
                    error_code = "SupervisedFleetDispatchError"
                elif spec.backend not in {"sqlite", "postgresql"}:
                    safe_to_release = reservation is not None
                    error_code = "SupervisedFleetDispatchError"
                else:
                    if reservation is not None:
                        # Revalidate and extend the reservation after credential
                        # resolution. A slot that expired while resolving secrets
                        # must never be used to launch a child.
                        renew_started_at = monotonic()
                        try:
                            renewed = slot_registry.renew(
                                reservation.reservation_id,
                                reservation.generation,
                                lease_seconds=slot_lease_seconds,
                            )
                        except Exception as exc:
                            lease_lost.set()
                            error_code = type(exc).__name__
                        else:
                            if not renewed:
                                lease_lost.set()
                                error_code = "ProcessSlotLeaseLost"
                            else:
                                lease_deadline[0] = renew_started_at + slot_lease_seconds

                                def renew_while_running() -> None:
                                    interval = max(1.0, slot_lease_seconds / 3.0)
                                    while not heartbeat_stop.wait(interval):
                                        try:
                                            heartbeat_started_at = monotonic()
                                            renewed_heartbeat = slot_registry.renew(
                                                reservation.reservation_id,
                                                reservation.generation,
                                                lease_seconds=slot_lease_seconds,
                                            )
                                        except Exception:
                                            lease_lost.set()
                                            return
                                        if not renewed_heartbeat:
                                            lease_lost.set()
                                            return
                                        # Anchor to call start, not response time.
                                        lease_deadline[0] = heartbeat_started_at + slot_lease_seconds

                                heartbeat_thread = Thread(
                                    target=renew_while_running,
                                    name=f"worker-slot-heartbeat-{worker_id}",
                                    daemon=True,
                                )
                                heartbeat_thread.start()
                                heartbeat_started = True
                                if worker_cancelled():
                                    safe_to_release = True
                                    error_code = "ProcessCancelled"

                    if error_code is None:
                        if spec.backend == "sqlite":
                            launcher = (
                                run_trusted_sqlite_openrouter_windows_child
                                if os.name == "nt" else run_trusted_sqlite_openrouter_child
                            )
                            launcher_args = (spec, api_key)
                        else:
                            launcher = (
                                run_trusted_postgresql_openrouter_windows_child
                                if os.name == "nt" else run_trusted_postgresql_openrouter_child
                            )
                            launcher_args = (spec, api_key, database_url)
                        launcher_invoked = True
                        outcome = launcher(
                            *launcher_args, cwd=code_root,
                            cancel_check=worker_cancelled,
                        )
                        # A normal launcher return proves the complete process group/job stopped.
                        safe_to_release = reservation is not None
        except ProcessCancelled:
            # The trusted supervisor raises this only after cancellation cleanup
            # confirms that the complete process group/job has stopped.
            safe_to_release = reservation is not None
            stop_event.set()
            error_code = "ProcessCancelled"
        except Exception as exc:
            # Before launch, no OS child exists and a reservation can be released.
            # After launch, an arbitrary error is not proof of process cleanup.
            safe_to_release = reservation is not None and not launcher_invoked
            outcome = None
            error_code = type(exc).__name__
        finally:
            heartbeat_stop.set()
            if heartbeat_started and heartbeat_thread is not None:
                # A coordinator call can stall independently of the child process.
                # Never let an unbounded join hang the dispatcher forever. If the
                # heartbeat cannot stop promptly, leave the reservation to expire;
                # an in-flight renewal may extend it once, but no further renewals
                # are scheduled after heartbeat_stop is set.
                heartbeat_thread.join(timeout=5.0)
                if heartbeat_thread.is_alive():
                    safe_to_release = False
                    outcome = None
                    error_code = "ProcessSlotHeartbeatShutdownUnconfirmed"
            if reservation is not None and safe_to_release:
                try:
                    if not slot_registry.release(
                        reservation.reservation_id, reservation.generation,
                    ):
                        outcome = None
                        error_code = "ProcessSlotReleaseNotConfirmed"
                except Exception as exc:
                    outcome = None
                    error_code = type(exc).__name__

        return SupervisedWorkerResult(worker_id, outcome, error_code)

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

    stop_watcher_stop.set()
    if stop_watcher is not None:
        # A caller callback may be permanently blocked. It runs on a daemon
        # watcher, so it cannot hold the dispatcher or process cleanup open.
        stop_watcher.join(timeout=0.1)

    ordered = tuple(results[worker_id] for worker_id in ids)
    # Counts non-cancelled dispatch attempts; capacity rejections are attempts
    # to reserve but do not imply that an OS child was launched.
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
