from __future__ import annotations

from types import SimpleNamespace
import unittest

from orchestrator.parent_owned_provider_invocation import (
    ParentOwnedProviderInvocationError,
    ParentOwnedProviderInvocationService,
    ProviderInvocationAmbiguousError,
    ProviderInvocationLeaseLost,
    provider_attempt_id_for,
)
from orchestrator.provider_invocation_envelope import (
    ProviderInvocationRequest,
    ProviderInvocationResult,
)
from orchestrator.task_queue import LeaseClaim


class FakeLease:
    def __init__(self, fail_on_call: int | None = None):
        self.claim = LeaseClaim("task-1", "worker-1", 7, "2030-01-01T00:15:00+00:00")
        self.calls = 0
        self.fail_on_call = fail_on_call

    def require_live(self):
        self.calls += 1
        if self.calls == self.fail_on_call:
            raise RuntimeError("lease lost")
        return self.claim


class FakeCoordinator:
    def __init__(self, *, dispatch_error: Exception | None = None):
        self.calls = []
        self.dispatch_error = dispatch_error

    @staticmethod
    def record(kwargs, state):
        return SimpleNamespace(
            state=state, attempt_id=kwargs["attempt_id"],
            task_id=kwargs["task_id"], worker_id=kwargs["worker_id"],
            lease_generation=kwargs["lease_generation"],
            provider_id=kwargs["provider_id"], model_id=kwargs["model_id"],
        )

    def prepare_attempt(self, **kwargs):
        self.calls.append(("prepare", kwargs))
        return self.record(kwargs, "prepared")

    def mark_dispatch_intent(self, attempt_id):
        self.calls.append(("dispatch", attempt_id))
        if self.dispatch_error:
            raise self.dispatch_error
        return self.record(self.calls[0][1], "dispatch_intent")

    def finalize_attempt(self, attempt_id, outcome, **kwargs):
        self.calls.append(("finalize", attempt_id, outcome, kwargs))
        return self.record(self.calls[0][1], outcome)

    def recover_pre_dispatch_attempt(self, attempt_id):
        self.calls.append(("recover", attempt_id))
        return SimpleNamespace(state="not_sent")


class ParentOwnedProviderInvocationTests(unittest.TestCase):
    def make_request(self):
        attempt_id = provider_attempt_id_for(
            task_id="task-1", worker_id="worker-1", lease_generation=7,
            phase="implementation", request_revision="rev-3", execution_id="exec-9",
        )
        return ProviderInvocationRequest(
            task_id="task-1",
            worker_id="worker-1",
            lease_generation=7,
            attempt_id=attempt_id,
            phase="implementation",
            request_revision="rev-3",
            execution_id="exec-9",
            provider_id="openrouter",
            model_id="test-model:free",
            role="engineer",
            prompt="Implement the approved change.",
            max_output_chars=512,
        )

    def make_result(self, request, *, outcome="success", input_tokens=12, output_tokens=8):
        return ProviderInvocationResult(
            task_id=request.task_id,
            worker_id=request.worker_id,
            lease_generation=request.lease_generation,
            attempt_id=request.attempt_id,
            phase=request.phase,
            request_revision=request.request_revision,
            execution_id=request.execution_id,
            request_digest=request.request_digest,
            outcome=outcome,
            text="completed" if outcome == "success" else None,
            input_tokens=input_tokens,
            output_tokens=output_tokens,
            error_code=None if outcome == "success" else "provider_rejected",
        )

    def service(self, coordinator, launcher):
        return ParentOwnedProviderInvocationService(coordinator, launcher=launcher)

    def invoke(self, service, request, lease):
        return service.invoke(
            request, "test-secret", cwd="/trusted/project", lease=lease,
            daily_limit=20, token_daily_limit=1000, max_tokens_per_request=200,
        )

    def test_success_is_finalized_before_text_is_returned(self):
        request = self.make_request()
        coordinator = FakeCoordinator()
        lease = FakeLease()
        result = self.make_result(request)
        launch_calls = []

        def launcher(received, api_key, **kwargs):
            launch_calls.append((received, api_key, kwargs))
            return SimpleNamespace(result=result)

        outcome = self.invoke(self.service(coordinator, launcher), request, lease)
        self.assertEqual(outcome.outcome, "success")
        self.assertEqual(outcome.text, "completed")
        self.assertEqual([call[0] for call in coordinator.calls], [
            "prepare", "dispatch", "finalize",
        ])
        self.assertEqual(coordinator.calls[-1][2], "success")
        self.assertIs(coordinator.calls[0][1]["require_verified_free_tier"], True)
        self.assertEqual(len(launch_calls), 1)
        self.assertEqual(launch_calls[0][1], "test-secret")
        self.assertEqual(lease.calls, 3)

    def test_dispatch_replay_fails_closed_without_launch_or_finalization(self):
        request = self.make_request()
        coordinator = FakeCoordinator(
            dispatch_error=RuntimeError("dispatch already marked"),
        )
        launches = []

        def launcher(*args, **kwargs):
            launches.append(args)
            raise AssertionError("must not launch on dispatch replay")

        with self.assertRaises(ProviderInvocationAmbiguousError):
            self.invoke(self.service(coordinator, launcher), request, FakeLease())
        self.assertEqual(launches, [])
        self.assertEqual([call[0] for call in coordinator.calls], ["prepare", "dispatch"])

    def test_missing_exact_token_usage_is_finalized_unknown_and_suppressed(self):
        request = self.make_request()
        coordinator = FakeCoordinator()
        result = self.make_result(request, input_tokens=None, output_tokens=None)
        launcher = lambda *args, **kwargs: SimpleNamespace(result=result)

        with self.assertRaises(ProviderInvocationAmbiguousError):
            self.invoke(self.service(coordinator, launcher), request, FakeLease())
        final = coordinator.calls[-1]
        self.assertEqual(final[0:3], ("finalize", request.attempt_id, "unknown"))
        self.assertIsNone(final[3]["input_tokens"])
        self.assertIsNone(final[3]["output_tokens"])

    def test_launcher_failure_is_finalized_unknown_without_retry(self):
        request = self.make_request()
        coordinator = FakeCoordinator()
        launches = []

        def launcher(*args, **kwargs):
            launches.append(args)
            raise TimeoutError("child timed out")

        with self.assertRaises(ProviderInvocationAmbiguousError):
            self.invoke(self.service(coordinator, launcher), request, FakeLease())
        self.assertEqual(len(launches), 1)
        self.assertEqual(coordinator.calls[-1][2], "unknown")

    def test_lease_loss_before_dispatch_recovers_prepared_attempt_as_not_sent(self):
        request = self.make_request()
        coordinator = FakeCoordinator()
        launches = []

        def launcher(*args, **kwargs):
            launches.append(args)
            raise AssertionError("must not launch after lease loss")

        with self.assertRaises(ParentOwnedProviderInvocationError):
            self.invoke(self.service(coordinator, launcher), request, FakeLease(fail_on_call=2))
        self.assertEqual([call[0] for call in coordinator.calls], ["prepare", "recover"])
        self.assertEqual(launches, [])

    def test_lease_loss_after_durable_result_suppresses_continuation(self):
        request = self.make_request()
        coordinator = FakeCoordinator()
        result = self.make_result(request)
        launcher = lambda *args, **kwargs: SimpleNamespace(result=result)

        with self.assertRaises(ProviderInvocationLeaseLost):
            self.invoke(
                self.service(coordinator, launcher),
                request,
                FakeLease(fail_on_call=3),
            )
        self.assertEqual(coordinator.calls[-1][2], "success")


    def test_invalid_provider_profile_is_rejected_before_quota_reservation(self):
        request = self.make_request()
        altered = ProviderInvocationRequest(
            task_id=request.task_id, worker_id=request.worker_id,
            lease_generation=request.lease_generation, attempt_id=request.attempt_id,
            phase=request.phase, request_revision=request.request_revision,
            execution_id=request.execution_id, provider_id="other",
            model_id=request.model_id, role=request.role, prompt=request.prompt,
            max_output_chars=request.max_output_chars,
        )
        coordinator = FakeCoordinator()
        service = self.service(coordinator, lambda *args, **kwargs: None)
        with self.assertRaises(ParentOwnedProviderInvocationError):
            self.invoke(service, altered, FakeLease())
        self.assertEqual(coordinator.calls, [])

    def test_invalid_credential_is_rejected_before_quota_reservation(self):
        request = self.make_request()
        coordinator = FakeCoordinator()
        service = self.service(coordinator, lambda *args, **kwargs: None)
        with self.assertRaises(ParentOwnedProviderInvocationError):
            service.invoke(
                request, "bad\ncredential", cwd="/trusted/project",
                lease=FakeLease(), daily_limit=20,
            )
        self.assertEqual(coordinator.calls, [])

    def test_coordinator_record_identity_mismatch_fails_closed(self):
        request = self.make_request()
        coordinator = FakeCoordinator()
        original = coordinator.prepare_attempt
        def mismatched(**kwargs):
            record = original(**kwargs)
            return SimpleNamespace(
                state=record.state, attempt_id=record.attempt_id,
                task_id=record.task_id, worker_id="other-worker",
                lease_generation=record.lease_generation,
                provider_id=record.provider_id, model_id=record.model_id,
            )
        coordinator.prepare_attempt = mismatched
        launches = []
        service = self.service(coordinator, lambda *args, **kwargs: launches.append(args))
        with self.assertRaises(ProviderInvocationAmbiguousError):
            self.invoke(service, request, FakeLease())
        self.assertEqual(launches, [])
        self.assertEqual([call[0] for call in coordinator.calls], ["prepare"])

    def test_attempt_id_is_bound_to_all_execution_identity_dimensions(self):
        request = self.make_request()
        other = provider_attempt_id_for(
            task_id="task-1", worker_id="worker-1", lease_generation=8,
            phase="implementation", request_revision="rev-3", execution_id="exec-9",
        )
        self.assertEqual(
            request.attempt_id,
            provider_attempt_id_for(
                task_id="task-1", worker_id="worker-1", lease_generation=7,
                phase="implementation", request_revision="rev-3", execution_id="exec-9",
            ),
        )
        self.assertNotEqual(request.attempt_id, other)

    def test_request_with_non_deterministic_attempt_id_is_rejected_before_prepare(self):
        request = self.make_request()
        altered = ProviderInvocationRequest(
            task_id=request.task_id,
            worker_id=request.worker_id,
            lease_generation=request.lease_generation,
            attempt_id="arbitrary-attempt",
            phase=request.phase,
            request_revision=request.request_revision,
            execution_id=request.execution_id,
            provider_id=request.provider_id,
            model_id=request.model_id,
            role=request.role,
            prompt=request.prompt,
            max_output_chars=request.max_output_chars,
        )
        coordinator = FakeCoordinator()
        service = self.service(coordinator, lambda *args, **kwargs: None)
        with self.assertRaises(ParentOwnedProviderInvocationError):
            self.invoke(service, altered, FakeLease())
        self.assertEqual(coordinator.calls, [])


if __name__ == "__main__":
    unittest.main()
