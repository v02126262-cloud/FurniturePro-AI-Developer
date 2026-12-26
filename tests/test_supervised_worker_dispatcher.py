import os
from datetime import datetime, timezone
from uuid import uuid4
import unittest
from contextlib import contextmanager
from threading import Event, Lock, Thread
from time import monotonic, sleep
from unittest.mock import patch

from orchestrator.worker_process_spec import WorkerProcessSpec
from orchestrator.process_supervisor import ProcessCancelled
from orchestrator.postgresql_worker_process_slots import (
    PostgreSQLWorkerProcessSlotRegistry,
    WorkerProcessSlotReservation,
)
from orchestrator.supervised_worker_dispatcher import (
    _STOP_CALLBACK_WATCHER_SLOT,
    SupervisedFleetDispatchError,
    run_supervised_worker_fleet,
)



@contextmanager
def patch_sqlite_launcher(**kwargs):
    with patch(
        "orchestrator.supervised_worker_dispatcher.run_trusted_sqlite_openrouter_child",
        **kwargs,
    ) as posix_launcher, patch(
        "orchestrator.supervised_worker_dispatcher.run_trusted_sqlite_openrouter_windows_child",
        **kwargs,
    ) as windows_launcher:
        yield windows_launcher if os.name == "nt" else posix_launcher


@contextmanager
def patch_postgresql_launcher(**kwargs):
    with patch(
        "orchestrator.supervised_worker_dispatcher.run_trusted_postgresql_openrouter_child",
        **kwargs,
    ) as posix_launcher, patch(
        "orchestrator.supervised_worker_dispatcher.run_trusted_postgresql_openrouter_windows_child",
        **kwargs,
    ) as windows_launcher:
        yield windows_launcher if os.name == "nt" else posix_launcher


class SupervisedWorkerFleetDispatcherTests(unittest.TestCase):
    def spec(self, worker_id, backend="sqlite"):
        values = {
            "worker_id": worker_id,
            "backend": backend,
            "provider_id": "openrouter",
            "model_id": "openai/gpt-oss-120b:free",
            "api_key_env": "OPENROUTER_API_KEY",
            "max_iterations": 1,
            "execution_timeout_seconds": 10,
            "output_limit_bytes": 4096,
        }
        if backend == "sqlite":
            values["sqlite_database_path"] = os.path.abspath("furniture-worker-test.sqlite")
        else:
            values["database_url_env"] = "WORKER_DATABASE_URL"
        return WorkerProcessSpec(**values)

    def test_dispatches_sqlite_workers_through_fixed_supervised_launcher(self):
        completed = object()
        with patch_sqlite_launcher(return_value=completed) as launch:
            report = run_supervised_worker_fleet(
                ["worker-a", "worker-b"],
                lambda worker_id: self.spec(worker_id),
                lambda worker_id: ("test-api-key", None),
                max_parallel_workers=2,
            )
        self.assertEqual(report.workers_requested, 2)
        self.assertEqual(report.workers_attempted, 2)
        self.assertEqual(report.workers_succeeded, 2)
        self.assertEqual(report.workers_failed, 0)
        self.assertFalse(report.cancelled)
        self.assertEqual([item.run for item in report.results], [completed, completed])
        self.assertEqual(launch.call_count, 2)
        self.assertTrue(all(call.kwargs["cwd"] for call in launch.call_args_list))

    def test_parallelism_never_exceeds_configured_worker_limit(self):
        lock = Lock()
        active = 0
        maximum_active = 0

        def launch(*args, **kwargs):
            nonlocal active, maximum_active
            with lock:
                active += 1
                maximum_active = max(maximum_active, active)
            sleep(0.03)
            with lock:
                active -= 1
            return object()

        with patch_sqlite_launcher(side_effect=launch):
            report = run_supervised_worker_fleet(
                ["worker-a", "worker-b", "worker-c", "worker-d", "worker-e"],
                lambda worker_id: self.spec(worker_id),
                lambda worker_id: ("test-api-key", None),
                max_parallel_workers=2,
            )

        self.assertEqual(report.workers_succeeded, 5)
        self.assertEqual(maximum_active, 2)
        self.assertEqual(report.workers_attempted, 5)

    def test_rejects_parallelism_above_per_dispatch_safety_ceiling(self):
        with patch_sqlite_launcher() as launch:
            with self.assertRaises(SupervisedFleetDispatchError):
                run_supervised_worker_fleet(
                    [f"worker-{index}" for index in range(5)],
                    lambda worker_id: self.spec(worker_id),
                    lambda worker_id: ("test-api-key", None),
                    max_parallel_workers=5,
                )
        launch.assert_not_called()

    def test_dispatches_postgresql_worker_without_putting_dsn_in_spec(self):
        completed = object()
        dsn = "postgresql://worker:secret@db.example/app"
        with patch_postgresql_launcher(return_value=completed) as launch:
            report = run_supervised_worker_fleet(
                ["worker-pg"],
                lambda worker_id: self.spec(worker_id, "postgresql"),
                lambda worker_id: ("test-api-key", dsn),
                max_parallel_workers=1,
            )
        self.assertEqual(report.workers_succeeded, 1)
        self.assertEqual(launch.call_args.args[2], dsn)
        self.assertNotIn("secret", launch.call_args.args[0].to_json())

    def test_cancellation_prevents_launch_and_secret_resolution(self):
        with patch_sqlite_launcher() as launch:
            report = run_supervised_worker_fleet(
                ["worker-a"],
                lambda worker_id: self.spec(worker_id),
                lambda worker_id: self.fail("credentials must not be resolved"),
                max_parallel_workers=1,
                should_stop=lambda: True,
            )
        launch.assert_not_called()
        self.assertTrue(report.cancelled)
        self.assertEqual(report.workers_attempted, 0)
        self.assertEqual(report.results[0].error_code, "ProcessCancelled")

    def test_credential_errors_are_redacted_to_exception_type(self):
        with patch_sqlite_launcher() as launch:
            report = run_supervised_worker_fleet(
                ["worker-a"],
                lambda worker_id: self.spec(worker_id),
                lambda worker_id: (_ for _ in ()).throw(RuntimeError("private-secret-value")),
                max_parallel_workers=1,
            )
        launch.assert_not_called()
        self.assertEqual(report.workers_failed, 1)
        self.assertEqual(report.results[0].error_code, "RuntimeError")
        self.assertNotIn("private-secret-value", repr(report))


    def test_global_slot_is_reserved_before_credentials_and_released_after_child_exit(self):
        events = []

        class FakeRegistry(PostgreSQLWorkerProcessSlotRegistry):
            def __init__(self):
                self.released = []

            def reserve(self, scope_id, worker_id, *, capacity, lease_seconds):
                events.append(("reserve", worker_id, capacity, lease_seconds))
                return WorkerProcessSlotReservation(
                    scope_id, worker_id, uuid4(), 1, datetime.now(timezone.utc),
                )

            def renew(self, reservation_id, generation, *, lease_seconds):
                events.append(("renew", generation, lease_seconds))
                return True

            def release(self, reservation_id, generation):
                events.append(("release", generation))
                self.released.append((reservation_id, generation))
                return True

        registry = FakeRegistry()

        def resolve(worker_id):
            events.append(("credentials", worker_id))
            return ("test-api-key", None)

        def launch(*args, **kwargs):
            events.append(("launch", args[0].worker_id))
            return object()

        with patch_sqlite_launcher(side_effect=launch):
            report = run_supervised_worker_fleet(
                ["worker-slot"], lambda worker_id: self.spec(worker_id),
                resolve, max_parallel_workers=1, slot_registry=registry,
                slot_scope_id="shared-fleet", global_capacity=2,
                slot_lease_seconds=30,
            )

        self.assertEqual(report.workers_succeeded, 1)
        self.assertEqual(
            [event[0] for event in events],
            ["reserve", "credentials", "renew", "launch", "release"],
        )
        self.assertEqual(events[0], ("reserve", "worker-slot", 2, 30))
        self.assertEqual(len(registry.released), 1)


    def test_slot_heartbeat_does_not_renew_while_credentials_are_resolving(self):
        resolver_started = Event()
        finish_resolver = Event()
        dispatch_finished = Event()
        events = []

        class TrackingRegistry(PostgreSQLWorkerProcessSlotRegistry):
            def __init__(self):
                self.renew_calls = 0

            def reserve(self, scope_id, worker_id, *, capacity, lease_seconds):
                events.append("reserve")
                return WorkerProcessSlotReservation(
                    scope_id, worker_id, uuid4(), 1, datetime.now(timezone.utc),
                )

            def renew(self, reservation_id, generation, *, lease_seconds):
                self.renew_calls += 1
                events.append("renew")
                return True

            def release(self, reservation_id, generation):
                events.append("release")
                return True

        registry = TrackingRegistry()
        result = []

        def resolve(worker_id):
            events.append("credentials-start")
            resolver_started.set()
            finish_resolver.wait(timeout=3)
            events.append("credentials-finish")
            return ("test-api-key", None)

        def dispatch():
            try:
                def launch(*args, **kwargs):
                    events.append("launch")
                    return object()
                with patch_sqlite_launcher(side_effect=launch):
                    result.append(run_supervised_worker_fleet(
                        ["worker-resolver-stall"], lambda worker_id: self.spec(worker_id),
                        resolve, max_parallel_workers=1, slot_registry=registry,
                        slot_scope_id="shared-fleet", global_capacity=1,
                        slot_lease_seconds=5,
                    ))
            finally:
                dispatch_finished.set()

        thread = Thread(target=dispatch)
        thread.start()
        try:
            self.assertTrue(resolver_started.wait(timeout=2))
            sleep(0.2)
            self.assertEqual(registry.renew_calls, 0)
            self.assertNotIn("launch", events)
        finally:
            finish_resolver.set()
            thread.join(timeout=3)

        self.assertTrue(dispatch_finished.is_set())
        self.assertEqual(registry.renew_calls, 1)
        self.assertEqual(events, [
            "reserve", "credentials-start", "credentials-finish",
            "renew", "launch", "release",
        ])
        self.assertEqual(result[0].workers_succeeded, 1)


    def test_expired_slot_after_credential_resolution_prevents_child_launch(self):
        class ExpiredRegistry(PostgreSQLWorkerProcessSlotRegistry):
            def __init__(self):
                self.release_calls = 0

            def reserve(self, scope_id, worker_id, *, capacity, lease_seconds):
                return WorkerProcessSlotReservation(
                    scope_id, worker_id, uuid4(), 1, datetime.now(timezone.utc),
                )

            def renew(self, reservation_id, generation, *, lease_seconds):
                return False

            def release(self, reservation_id, generation):
                self.release_calls += 1
                return True

        registry = ExpiredRegistry()
        with patch_sqlite_launcher() as launch:
            report = run_supervised_worker_fleet(
                ["worker-expired-slot"], lambda worker_id: self.spec(worker_id),
                lambda worker_id: ("test-api-key", None),
                max_parallel_workers=1, slot_registry=registry,
                slot_scope_id="shared-fleet", global_capacity=1,
            )

        launch.assert_not_called()
        self.assertEqual(report.workers_failed, 1)
        self.assertEqual(report.results[0].error_code, "ProcessSlotLeaseLost")
        self.assertEqual(registry.release_calls, 0)

    def test_global_capacity_rejection_prevents_credentials_and_child_launch(self):
        class FullRegistry(PostgreSQLWorkerProcessSlotRegistry):
            def __init__(self):
                pass

            def reserve(self, *args, **kwargs):
                return None

        with patch_sqlite_launcher() as launch:
            report = run_supervised_worker_fleet(
                ["worker-full"], lambda worker_id: self.spec(worker_id),
                lambda worker_id: self.fail("credentials must not be resolved"),
                max_parallel_workers=1, slot_registry=FullRegistry(),
                slot_scope_id="shared-fleet", global_capacity=1,
            )
        launch.assert_not_called()
        self.assertEqual(report.workers_failed, 1)
        self.assertEqual(report.results[0].error_code, "GlobalProcessCapacityReached")

    def test_stalled_heartbeat_cancels_child_at_last_confirmed_lease_deadline(self):
        renew_started = Event()
        allow_renew_to_finish = Event()
        cancellation_observed = Event()

        class StalledRegistry(PostgreSQLWorkerProcessSlotRegistry):
            def __init__(self):
                self.released = 0
                self.renew_calls = 0

            def reserve(self, scope_id, worker_id, *, capacity, lease_seconds):
                return WorkerProcessSlotReservation(
                    scope_id, worker_id, uuid4(), 1, datetime.now(timezone.utc),
                )

            def renew(self, reservation_id, generation, *, lease_seconds):
                self.renew_calls += 1
                if self.renew_calls == 1:
                    # Initial renewal happens after credentials resolve and
                    # before the child starts; stall only the live heartbeat.
                    return True
                renew_started.set()
                allow_renew_to_finish.wait(timeout=12)
                return True

            def release(self, reservation_id, generation):
                self.released += 1
                return True

        registry = StalledRegistry()

        def launch(*args, **kwargs):
            cancel_check = kwargs["cancel_check"]
            self.assertTrue(renew_started.wait(timeout=4))
            deadline = monotonic() + 8
            while monotonic() < deadline:
                if cancel_check():
                    cancellation_observed.set()
                    allow_renew_to_finish.set()
                    raise ProcessCancelled("cancelled after slot lease deadline")
                sleep(0.05)
            self.fail("child supervisor was not cancelled when the confirmed lease expired")

        try:
            with patch_sqlite_launcher(side_effect=launch):
                report = run_supervised_worker_fleet(
                    ["worker-heartbeat-stall"], lambda worker_id: self.spec(worker_id),
                    lambda worker_id: ("test-api-key", None),
                    max_parallel_workers=1, slot_registry=registry,
                    slot_scope_id="shared-fleet", global_capacity=1,
                    slot_lease_seconds=5,
                )
            self.assertTrue(cancellation_observed.is_set())
            # Cooperative cancellation is tracked separately from worker failures.
            self.assertEqual(report.workers_failed, 0)
            self.assertEqual(report.workers_attempted, 0)
            self.assertTrue(report.cancelled)
            self.assertEqual(report.results[0].error_code, "ProcessCancelled")
            self.assertEqual(registry.released, 1)
        finally:
            allow_renew_to_finish.set()

    def test_uncertain_child_cleanup_keeps_global_slot_for_ttl_recovery(self):
        class TrackingRegistry(PostgreSQLWorkerProcessSlotRegistry):
            def __init__(self):
                self.released = 0

            def reserve(self, scope_id, worker_id, *, capacity, lease_seconds):
                return WorkerProcessSlotReservation(
                    scope_id, worker_id, uuid4(), 1, datetime.now(timezone.utc),
                )

            def renew(self, reservation_id, generation, *, lease_seconds):
                return True

            def release(self, reservation_id, generation):
                self.released += 1
                return True

        registry = TrackingRegistry()
        with patch_sqlite_launcher(side_effect=RuntimeError("cleanup not confirmed")):
            report = run_supervised_worker_fleet(
                ["worker-uncertain"], lambda worker_id: self.spec(worker_id),
                lambda worker_id: ("test-api-key", None),
                max_parallel_workers=1, slot_registry=registry,
                slot_scope_id="shared-fleet", global_capacity=1,
            )
        self.assertEqual(report.workers_failed, 1)
        self.assertEqual(report.results[0].error_code, "RuntimeError")
        self.assertEqual(registry.released, 0)

    def test_rejects_unhashable_worker_ids_as_dispatch_validation_error(self):
        with self.assertRaises(SupervisedFleetDispatchError):
            run_supervised_worker_fleet(
                [{"not": "hashable"}],
                lambda worker_id: self.spec("worker-a"),
                lambda worker_id: ("test-api-key", None),
                max_parallel_workers=1,
            )

    def test_rejects_mismatched_worker_spec_before_any_launch(self):
        with patch_sqlite_launcher() as launch:
            with self.assertRaises(SupervisedFleetDispatchError):
                run_supervised_worker_fleet(
                    ["worker-a"],
                    lambda worker_id: self.spec("different-worker"),
                    lambda worker_id: ("test-api-key", None),
                    max_parallel_workers=1,
                )
        launch.assert_not_called()


    def test_blocking_stop_callback_cannot_block_process_cancellation(self):
        callback_started = Event()
        release_callback = Event()

        def blocking_stop_callback():
            callback_started.set()
            release_callback.wait(timeout=5)
            return False

        def launch(*args, **kwargs):
            cancel_check = kwargs["cancel_check"]
            self.assertTrue(callback_started.wait(timeout=2))
            deadline = monotonic() + 3
            while monotonic() < deadline:
                if cancel_check():
                    raise ProcessCancelled("stop callback exceeded its deadline")
                sleep(0.01)
            self.fail("A blocked stop callback prevented fail-closed cancellation.")

        try:
            with patch_sqlite_launcher(side_effect=launch):
                report = run_supervised_worker_fleet(
                    ["worker-blocked-stop-callback"],
                    lambda worker_id: self.spec(worker_id),
                    lambda worker_id: ("test-api-key", None),
                    max_parallel_workers=1,
                    should_stop=blocking_stop_callback,
                )
        finally:
            release_callback.set()

        self.assertTrue(report.cancelled)
        self.assertEqual(report.workers_failed, 0)
        self.assertEqual(report.results[0].error_code, "ProcessCancelled")

    def test_permanently_blocked_stop_callback_cannot_leak_watcher_threads(self):
        callback_started = Event()
        release_callback = Event()
        second_callback_called = Event()

        def blocking_stop_callback():
            callback_started.set()
            release_callback.wait(timeout=5)
            return False

        def launch(*args, **kwargs):
            cancel_check = kwargs["cancel_check"]
            self.assertTrue(callback_started.wait(timeout=2))
            deadline = monotonic() + 3
            while monotonic() < deadline:
                if cancel_check():
                    raise ProcessCancelled("stop callback exceeded its deadline")
                sleep(0.01)
            self.fail("A blocked stop callback prevented fail-closed cancellation.")

        try:
            with patch_sqlite_launcher(side_effect=launch) as launcher:
                first = run_supervised_worker_fleet(
                    ["worker-first-blocked-callback"],
                    lambda worker_id: self.spec(worker_id),
                    lambda worker_id: ("test-api-key", None),
                    max_parallel_workers=1,
                    should_stop=blocking_stop_callback,
                )
                second = run_supervised_worker_fleet(
                    ["worker-second-blocked-callback"],
                    lambda worker_id: self.spec(worker_id),
                    lambda worker_id: ("test-api-key", None),
                    max_parallel_workers=1,
                    should_stop=lambda: second_callback_called.set() or False,
                )
                launcher.assert_called_once()
        finally:
            release_callback.set()
            deadline = monotonic() + 2
            while monotonic() < deadline:
                if _STOP_CALLBACK_WATCHER_SLOT.acquire(blocking=False):
                    _STOP_CALLBACK_WATCHER_SLOT.release()
                    break
                sleep(0.01)
            else:
                self.fail("Blocked callback watcher did not release its bounded slot.")

        self.assertTrue(first.cancelled)
        self.assertTrue(second.cancelled)
        self.assertFalse(second_callback_called.is_set())
        self.assertEqual(second.workers_failed, 0)
        self.assertEqual(second.results[0].error_code, "ProcessCancelled")

    def test_slow_stop_callback_return_still_sets_fail_closed_cancellation(self):
        callback_finished = Event()

        def slow_stop_callback():
            sleep(1.1)
            callback_finished.set()
            return False

        def launch(*args, **kwargs):
            self.assertTrue(callback_finished.wait(timeout=3))
            if kwargs["cancel_check"]():
                raise ProcessCancelled("slow stop callback exceeded its deadline")
            return object()

        with patch_sqlite_launcher(side_effect=launch):
            report = run_supervised_worker_fleet(
                ["worker-slow-stop-callback"],
                lambda worker_id: self.spec(worker_id),
                lambda worker_id: ("test-api-key", None),
                max_parallel_workers=1,
                should_stop=slow_stop_callback,
            )

        self.assertTrue(report.cancelled)
        self.assertEqual(report.workers_succeeded, 0)
        self.assertEqual(report.results[0].error_code, "ProcessCancelled")

if __name__ == "__main__":
    unittest.main()
