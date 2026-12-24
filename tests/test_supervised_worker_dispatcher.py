import os
import unittest
from contextlib import contextmanager
from threading import Lock
from time import sleep
from unittest.mock import patch

from orchestrator.worker_process_spec import WorkerProcessSpec
from orchestrator.supervised_worker_dispatcher import (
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


if __name__ == "__main__":
    unittest.main()
