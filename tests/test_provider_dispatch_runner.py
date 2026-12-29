"""Tests for the journal-bound isolated provider dispatch runner."""
from __future__ import annotations

from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import patch

from orchestrator.provider_dispatch_runner import (
    ProviderDispatchExecutionError,
    run_committed_provider_dispatch,
)
from orchestrator.provider_dispatch import ProviderDispatchPreparationError
from orchestrator.provider_invocation_client import (
    ProviderInvocationProcessMetadata,
    ProviderInvocationRun,
)
from orchestrator.provider_invocation_envelope import ProviderInvocationResult
from orchestrator.provider_invocation_journal import SQLiteProviderInvocationJournal
from orchestrator.provider_request_revision import compute_request_revision
from orchestrator.providers import GenerationRequest
from orchestrator.task_queue import LeaseClaim


class ProviderDispatchRunnerTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.path = Path(self.temp.name) / "journal.sqlite3"
        self.journal = SQLiteProviderInvocationJournal(self.path)
        self.claim = LeaseClaim(
            task_id="task-001", worker_id="worker-01", lease_generation=3,
            lease_until="2026-12-29T03:00:00+00:00",
        )
        self.request = self._request()

    def tearDown(self):
        self.journal.close()
        self.temp.cleanup()

    def _request(self):
        fields = {
            "execution_id": "execution-001", "task_id": "task-001",
            "phase": "implementation", "role": "engineer",
            "provider_id": "openrouter", "model_id": "openai/gpt-oss-120b:free",
            "prompt": "Implement safely.", "max_output_chars": 2048,
        }
        revision = compute_request_revision(**fields)
        return GenerationRequest(
            role=fields["role"], prompt=fields["prompt"], task_id=fields["task_id"],
            phase=fields["phase"], lease_claim=self.claim,
            execution_id=fields["execution_id"], request_revision=revision,
        )

    def _run(self, envelope, outcome="success"):
        result = ProviderInvocationResult(
            task_id=envelope.task_id, worker_id=envelope.worker_id,
            lease_generation=envelope.lease_generation, attempt_id=envelope.attempt_id,
            phase=envelope.phase, request_revision=envelope.request_revision,
            execution_id=envelope.execution_id, request_digest=envelope.request_digest,
            outcome=outcome, text="done" if outcome == "success" else None,
            error_code=None if outcome == "success" else "PROVIDER_OUTCOME_UNKNOWN",
        )
        return ProviderInvocationRun(
            result=result,
            process=ProviderInvocationProcessMetadata(
                exit_code=0, output_bytes=10, timed_out=False,
                output_limited=False, terminated=False,
            ),
        )

    def _invoke(self, *, lease_is_current=lambda claim: True, outcome="success", started=True):
        def fake_launch(envelope, api_key, **kwargs):
            if started:
                kwargs["on_started"]()
            return self._run(envelope, outcome=outcome)

        with patch(
            "orchestrator.provider_dispatch_runner.launch_provider_invocation",
            side_effect=fake_launch,
        ) as launch:
            result = run_committed_provider_dispatch(
                self.request, attempt_id="attempt-001",
                provider_id="openrouter", model_id="openai/gpt-oss-120b:free",
                max_output_chars=2048, journal=self.journal,
                api_key="fixture-secret", cwd="/trusted/project",
                lease_is_current=lease_is_current,
            )
        return result, launch

    def test_success_records_commit_start_and_response_in_order(self):
        result, launch = self._invoke()
        self.assertEqual(result.result.outcome, "success")
        self.assertEqual(
            [e["event_type"] for e in self.journal.list_events("attempt-001")],
            ["dispatch_committed", "child_started", "response_received"],
        )
        self.assertEqual(launch.call_count, 1)

    def test_unknown_child_result_is_terminal_and_not_retried(self):
        _, launch = self._invoke(outcome="unknown")
        self.assertEqual(
            [e["event_type"] for e in self.journal.list_events("attempt-001")],
            ["dispatch_committed", "child_started", "transport_error_unknown"],
        )
        self.assertEqual(launch.call_count, 1)

    def test_stale_lease_prevents_child_and_leaves_commit_unresolved(self):
        with patch("orchestrator.provider_dispatch_runner.launch_provider_invocation") as launch:
            with self.assertRaises(ProviderDispatchExecutionError):
                run_committed_provider_dispatch(
                    self.request, attempt_id="attempt-001",
                    provider_id="openrouter", model_id="openai/gpt-oss-120b:free",
                    max_output_chars=2048, journal=self.journal,
                    api_key="fixture-secret", cwd="/trusted/project",
                    lease_is_current=lambda claim: False,
                )
        launch.assert_not_called()
        self.assertEqual(
            [e["event_type"] for e in self.journal.list_events("attempt-001")],
            ["dispatch_committed"],
        )

    def test_launcher_without_start_confirmation_is_not_accepted(self):
        with self.assertRaises(ProviderDispatchExecutionError):
            self._invoke(started=False)
        self.assertEqual(
            [e["event_type"] for e in self.journal.list_events("attempt-001")],
            ["dispatch_committed"],
        )

    def test_sqlite_writer_lock_prevents_dispatch_commit_and_child_launch(self):
        blocker = sqlite3.connect(
            str(self.path), timeout=1, isolation_level=None,
        )
        try:
            blocker.execute("BEGIN IMMEDIATE")
            self.journal._connection.execute("PRAGMA busy_timeout=25")
            with patch(
                "orchestrator.provider_dispatch_runner.launch_provider_invocation"
            ) as launch:
                with self.assertRaises(ProviderDispatchPreparationError):
                    run_committed_provider_dispatch(
                        self.request, attempt_id="attempt-locked",
                        provider_id="openrouter", model_id="openai/gpt-oss-120b:free",
                        max_output_chars=2048, journal=self.journal,
                        api_key="fixture-secret", cwd="/trusted/project",
                        lease_is_current=lambda claim: True,
                    )
            launch.assert_not_called()
            self.assertEqual(self.journal.list_events("attempt-locked"), [])
        finally:
            if blocker.in_transaction:
                blocker.rollback()
            blocker.close()

    def test_start_callback_failure_prevents_provider_launch_handoff(self):
        # A journal write failure is injected before child_started can be persisted.
        with patch.object(self.journal, "record_event", side_effect=RuntimeError("disk unavailable")):
            with patch(
                "orchestrator.provider_dispatch_runner.launch_provider_invocation",
                side_effect=lambda envelope, api_key, **kwargs: kwargs["on_started"](),
            ):
                with self.assertRaises(ProviderDispatchExecutionError):
                    run_committed_provider_dispatch(
                        self.request, attempt_id="attempt-001",
                        provider_id="openrouter", model_id="openai/gpt-oss-120b:free",
                        max_output_chars=2048, journal=self.journal,
                        api_key="fixture-secret", cwd="/trusted/project",
                        lease_is_current=lambda claim: True,
                    )


if __name__ == "__main__":
    unittest.main()
