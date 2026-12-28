from __future__ import annotations

import unittest
from unittest.mock import patch

from orchestrator.postgresql_worker import run_parent_owned_postgresql_worker_loop
from orchestrator.worker import WorkerError, WorkerIteration


class ParentOwnedPostgreSQLWorkerLoopTests(unittest.TestCase):
    def setUp(self):
        self.connection_factory = lambda: None
        self.gateway = object()
        self.queue = object()
        self.store = object()
        self.approvals = object()

    def run_loop(self, **kwargs):
        return run_parent_owned_postgresql_worker_loop(
            "parent-worker",
            self.gateway,
            self.queue,
            self.store,
            self.approvals,
            connection_factory=self.connection_factory,
            max_iterations=kwargs.pop("max_iterations", 3),
            sleeper=kwargs.pop("sleeper", lambda _seconds: None),
            jitter_source=kwargs.pop("jitter_source", lambda: 0.5),
            **kwargs,
        )

    @patch("orchestrator.postgresql_worker.run_one_parent_owned_postgresql_iteration")
    def test_runs_parent_owned_iteration_and_counts_each_outcome(self, iteration):
        iteration.side_effect = [
            WorkerIteration(None, "parent-worker", "IDLE"),
            WorkerIteration("task-a", "parent-worker", "PHASE_EXECUTED"),
            WorkerIteration("task-b", "parent-worker", "BLOCKED"),
        ]
        sleeps = []
        report = self.run_loop(sleeper=sleeps.append, idle_jitter_ratio=0.0)

        self.assertEqual(
            (report.worker_id, report.iterations, report.executed,
             report.idle, report.blocked, report.retry_scheduled,
             report.stop_reason),
            ("parent-worker", 3, 1, 1, 1, 0, "iteration_limit"),
        )
        self.assertEqual(sleeps, [1.0])
        self.assertEqual(iteration.call_count, 3)
        for call in iteration.call_args_list:
            self.assertIs(call.kwargs["connection_factory"], self.connection_factory)
            self.assertEqual(call.kwargs["lease_seconds"], 900)

    @patch("orchestrator.postgresql_worker.run_one_parent_owned_postgresql_iteration")
    def test_stop_request_prevents_claim_or_iteration(self, iteration):
        report = self.run_loop(should_stop=lambda: True)
        self.assertEqual(report.iterations, 0)
        self.assertEqual(report.stop_reason, "stop_requested")
        iteration.assert_not_called()

    @patch("orchestrator.postgresql_worker.run_one_parent_owned_postgresql_iteration")
    def test_idle_backoff_is_capped(self, iteration):
        iteration.side_effect = [
            WorkerIteration(None, "parent-worker", "IDLE"),
            WorkerIteration(None, "parent-worker", "IDLE"),
            WorkerIteration(None, "parent-worker", "IDLE"),
        ]
        sleeps = []
        self.run_loop(
            sleeper=sleeps.append,
            idle_sleep_seconds=2.0,
            max_idle_sleep_seconds=5.0,
            idle_jitter_ratio=0.0,
        )
        self.assertEqual(sleeps, [2.0, 4.0, 5.0])

    def test_invalid_iteration_limit_is_rejected(self):
        with self.assertRaises(WorkerError):
            self.run_loop(max_iterations=0)

    @patch("orchestrator.postgresql_worker.run_one_parent_owned_postgresql_iteration")
    def test_invalid_iteration_result_fails_closed(self, iteration):
        iteration.return_value = WorkerIteration(None, "parent-worker", "UNEXPECTED")
        with self.assertRaisesRegex(WorkerError, "unknown outcome"):
            self.run_loop(max_iterations=1)


if __name__ == "__main__":
    unittest.main()
