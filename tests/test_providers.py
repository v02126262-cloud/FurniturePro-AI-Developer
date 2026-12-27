import tempfile
import threading
import unittest
from datetime import datetime, timezone
from pathlib import Path

from orchestrator.quota_ledger import DailyUsageLedger
from orchestrator.token_quota import DailyTokenUsageLedger
from orchestrator.free_tier_registry import SQLiteFreeTierRegistry

from orchestrator.provider_usage import ProviderUsageLedgerError

from orchestrator.providers import (
    AdapterResponse, GenerationRequest, ProviderConfig, ProviderError, ProviderGateway,
)
from orchestrator.task_queue import LeaseClaim


class FakeAdapter:
    provider_id = "offline-test"
    model_id = "deterministic-v1"

    def __init__(self, output="test result", error=None):
        self.output = output
        self.error = error
        self.calls = 0

    def generate(self, request):
        self.calls += 1
        if self.error:
            raise self.error
        return self.output


class FakeRequestQuotaStore:
    def __init__(self, error=None):
        self.error = error
        self.reservations = 0

    def reserve(self, provider_id, daily_limit, now=None):
        if self.error:
            raise self.error
        self.reservations += 1
        return self.reservations


class FakeTokenBudgetStore:
    def __init__(self, error=None):
        self.error = error
        self.configured = []
        self.reservations = 0
        self.settlements = []
        self.dispatches = []
        self.releases = []
        self.confirmed_releases = []

    def configure_limit(self, provider_id, model_id, daily_limit, now=None):
        self.configured.append((provider_id, model_id, daily_limit))

    def reserve(self, provider_id, model_id, daily_limit, max_tokens_per_request, now=None, *, attempt_id=None):
        if self.error:
            raise self.error
        self.reservations += 1
        self.last_attempt_id = attempt_id
        return f"reservation-{self.reservations}"

    def mark_dispatch_intent(self, reservation_id, now=None):
        self.dispatches.append(reservation_id)

    def release_not_dispatched(self, reservation_id, now=None):
        self.releases.append(reservation_id)
        return True

    def release_confirmed_not_sent(self, reservation_id, now=None):
        self.confirmed_releases.append(reservation_id)
        return True

    def recover_not_dispatched(self, older_than):
        return ()

    def settle(self, reservation_id, input_tokens, output_tokens, now=None):
        self.settlements.append((reservation_id, input_tokens, output_tokens))
        if input_tokens is None or output_tokens is None:
            return {"unmetered_attempts": 1, "total_tokens": 0}
        return {
            "unmetered_attempts": 0,
            "total_tokens": input_tokens + output_tokens,
        }


class FakeFreeTierRegistry:
    def __init__(self, error=None):
        self.error = error
        self.checks = 0

    def require_current_free(self, provider_id, model_id, now=None):
        self.checks += 1
        if self.error:
            raise self.error
        return {"provider_id": provider_id, "model_id": model_id, "status": "free"}


class FakeProviderUsageStore:
    def __init__(self, begin_error=None):
        self.begin_error = begin_error
        self.attempts = []
        self.requests = []

    def record_attempt(self, **kwargs):
        self.attempts.append(kwargs)
        return len(self.attempts)

    def begin_request(self, **kwargs):
        if self.begin_error:
            raise self.begin_error
        self.requests.append(("started", kwargs))
        return f"attempt-{len(self.requests)}"

    def finish_request(self, attempt_id, event_type, **kwargs):
        self.requests.append((event_type, attempt_id))
        return len(self.requests)


class FencedFakeProviderUsageStore(FakeProviderUsageStore):
    def begin_request_fenced(self, **kwargs):
        self.fenced_start = dict(kwargs)
        kwargs.pop("lease_claim")
        return self.begin_request(**kwargs)


class ProviderGatewayTests(unittest.TestCase):
    def config(self, **kwargs):
        return ProviderConfig("offline-test", "deterministic-v1", free_tier_only=False, **kwargs)

    def test_bounded_gateway_requires_cooperative_adapter_before_dispatch(self):
        adapter = FakeAdapter()
        with self.assertRaises(ProviderError):
            ProviderGateway(self.config(max_execution_seconds=5), adapter)
        self.assertEqual(adapter.calls, 0)

    def test_cancelled_before_dispatch_is_journaled_as_ambiguous_after_dispatch_intent(self):
        class ControlledAdapter(FakeAdapter):
            def generate_with_context(self, request, execution):
                execution.raise_if_cancelled()
                self.calls += 1
                return "answer"

        cancelled = threading.Event()
        cancelled.set()
        adapter = ControlledAdapter()
        telemetry = FakeProviderUsageStore()
        gateway = ProviderGateway(
            self.config(), adapter, telemetry_ledger=telemetry,
        )
        with self.assertRaises(ProviderError):
            gateway.generate(GenerationRequest("qa", "task", cancel_event=cancelled))
        self.assertEqual(adapter.calls, 0)
        self.assertEqual([event[0] for event in telemetry.requests],
                         ["started", "transport_error_unknown"])

    def test_cancellation_without_deadline_uses_cooperative_adapter(self):
        class ControlledAdapter(FakeAdapter):
            def generate_with_context(self, request, execution):
                self.calls += 1
                self.asserted_cancel_event = execution.cancel_event
                execution.raise_if_cancelled()
                self.remaining = execution.remaining_seconds()
                return "cancel-aware answer"

        cancelled = threading.Event()
        adapter = ControlledAdapter()
        gateway = ProviderGateway(self.config(), adapter)
        result = gateway.generate(GenerationRequest("qa", "task", cancel_event=cancelled))
        self.assertEqual(result.text, "cancel-aware answer")
        self.assertIs(adapter.asserted_cancel_event, cancelled)
        self.assertEqual(adapter.remaining, float("inf"))
        self.assertEqual(adapter.calls, 1)

    def test_cancellation_request_rejects_legacy_adapter_before_reserving_budget(self):
        adapter = FakeAdapter()
        gateway = ProviderGateway(self.config(), adapter)
        cancelled = threading.Event()
        with self.assertRaises(ProviderError):
            gateway.generate(GenerationRequest("qa", "task", cancel_event=cancelled))
        self.assertEqual(adapter.calls, 0)
        self.assertEqual(gateway.budget.requests, 0)

    def test_cooperative_adapter_receives_deadline_context(self):
        class ControlledAdapter(FakeAdapter):
            def generate_with_context(self, request, execution):
                self.calls += 1
                execution.raise_if_cancelled()
                self.remaining = execution.remaining_seconds()
                return "bounded answer"

        adapter = ControlledAdapter()
        gateway = ProviderGateway(self.config(max_execution_seconds=5), adapter)
        result = gateway.generate(GenerationRequest("qa", "task"))
        self.assertEqual(result.text, "bounded answer")
        self.assertGreater(adapter.remaining, 0)
        self.assertEqual(adapter.calls, 1)

    def test_gateway_rejects_late_response_after_deadline_as_ambiguous(self):
        import time

        class SlowControlledAdapter(FakeAdapter):
            def generate_with_context(self, request, execution):
                self.calls += 1
                time.sleep(0.03)
                return "late answer"

        adapter = SlowControlledAdapter()
        telemetry = FakeProviderUsageStore()
        gateway = ProviderGateway(
            self.config(max_execution_seconds=0.01), adapter,
            telemetry_ledger=telemetry,
        )
        with self.assertRaises(ProviderError):
            gateway.generate(GenerationRequest("qa", "task"))
        self.assertEqual(adapter.calls, 1)
        self.assertEqual([event[0] for event in telemetry.requests],
                         ["started", "transport_error_unknown"])

    def test_gateway_accepts_duck_typed_non_sqlite_stores(self):
        adapter = FakeAdapter(AdapterResponse("answer", 12, 7))
        quota = FakeRequestQuotaStore()
        telemetry = FakeProviderUsageStore()
        tokens = FakeTokenBudgetStore()
        free = FakeFreeTierRegistry()
        config = self.config(
            max_tokens_per_day=100,
            max_tokens_per_request=50,
            require_verified_free_tier=True,
        )
        gateway = ProviderGateway(
            config, adapter, usage_ledger=quota,
            telemetry_ledger=telemetry, token_usage_ledger=tokens,
            free_tier_registry=free,
        )

        result = gateway.generate(GenerationRequest("qa", "task"))

        self.assertEqual(result.text, "answer")
        self.assertEqual(quota.reservations, 1)
        self.assertEqual(free.checks, 1)
        self.assertEqual(tokens.configured, [("offline-test", "deterministic-v1", 100)])
        self.assertEqual(tokens.settlements, [("reservation-1", 12, 7)])
        self.assertEqual(tokens.last_attempt_id, "attempt-1")
        self.assertEqual(tokens.dispatches, ["reservation-1"])
        self.assertEqual([event[0] for event in telemetry.requests],
                         ["started", "response_received"])
        self.assertEqual(len(telemetry.attempts), 1)

    def test_token_settlement_failure_keeps_provider_request_reconcilable(self):
        class FailingTokenStore(FakeTokenBudgetStore):
            def settle(self, reservation_id, input_tokens, output_tokens, now=None):
                raise RuntimeError("injected token settlement failure")

        adapter = FakeAdapter(AdapterResponse("answer", 12, 7))
        telemetry = FakeProviderUsageStore()
        gateway = ProviderGateway(
            self.config(max_tokens_per_day=100, max_tokens_per_request=50),
            adapter, telemetry_ledger=telemetry,
            token_usage_ledger=FailingTokenStore(),
        )

        with self.assertRaisesRegex(ProviderError, "manual reconciliation"):
            gateway.generate(GenerationRequest("qa", "task"))

        self.assertEqual(adapter.calls, 1)
        self.assertEqual([event[0] for event in telemetry.requests], ["started"])

    def test_adapter_not_sent_failure_is_conservatively_journaled_as_unknown(self):
        from orchestrator.providers import ProviderFailure

        adapter = FakeAdapter(error=ProviderFailure(
            "local preflight rejected request",
            failure_class="validation", request_outcome="not_sent",
        ))
        telemetry = FakeProviderUsageStore()
        tokens = FakeTokenBudgetStore()
        gateway = ProviderGateway(
            self.config(max_tokens_per_day=100, max_tokens_per_request=50),
            adapter, telemetry_ledger=telemetry, token_usage_ledger=tokens,
        )

        with self.assertRaises(ProviderError):
            gateway.generate(GenerationRequest("qa", "task"))

        self.assertEqual(adapter.calls, 1)
        self.assertEqual([event[0] for event in telemetry.requests], ["started", "transport_error_unknown"])
        self.assertEqual(tokens.settlements, [("reservation-1", None, None)])

    def test_provider_failure_token_settlement_error_keeps_request_open(self):
        from orchestrator.providers import ProviderFailure

        class FailingTokenStore(FakeTokenBudgetStore):
            def settle(self, reservation_id, input_tokens, output_tokens, now=None):
                raise RuntimeError("injected token settlement failure")

        adapter = FakeAdapter(error=ProviderFailure(
            "transport outcome unknown",
            failure_class="unknown", request_outcome="ambiguous",
        ))
        telemetry = FakeProviderUsageStore()
        gateway = ProviderGateway(
            self.config(max_tokens_per_day=100, max_tokens_per_request=50),
            adapter, telemetry_ledger=telemetry, token_usage_ledger=FailingTokenStore(),
        )

        with self.assertRaisesRegex(ProviderError, "manual reconciliation"):
            gateway.generate(GenerationRequest("qa", "task"))

        self.assertEqual([event[0] for event in telemetry.requests], ["started"])

    def test_non_sqlite_free_tier_store_failure_blocks_provider_call(self):
        adapter = FakeAdapter()
        gateway = ProviderGateway(
            self.config(require_verified_free_tier=True), adapter,
            free_tier_registry=FakeFreeTierRegistry(RuntimeError("registry unavailable")),
        )
        with self.assertRaises(ProviderError):
            gateway.generate(GenerationRequest("qa", "task"))
        self.assertEqual(adapter.calls, 0)

    def test_non_sqlite_quota_store_failure_blocks_provider_call(self):
        adapter = FakeAdapter()
        gateway = ProviderGateway(
            self.config(), adapter,
            usage_ledger=FakeRequestQuotaStore(RuntimeError("quota unavailable")),
        )
        with self.assertRaises(ProviderError):
            gateway.generate(GenerationRequest("qa", "task"))
        self.assertEqual(adapter.calls, 0)

    def test_journal_start_failure_consumes_no_durable_quotas(self):
        adapter = FakeAdapter()
        quota = FakeRequestQuotaStore()
        telemetry = FakeProviderUsageStore(ProviderUsageLedgerError("journal unavailable"))
        tokens = FakeTokenBudgetStore()
        gateway = ProviderGateway(
            self.config(max_tokens_per_day=100, max_tokens_per_request=50),
            adapter, usage_ledger=quota, telemetry_ledger=telemetry,
            token_usage_ledger=tokens,
        )

        with self.assertRaises(ProviderError):
            gateway.generate(GenerationRequest("qa", "task"))

        self.assertEqual(adapter.calls, 0)
        self.assertEqual(quota.reservations, 0)
        self.assertEqual(tokens.reservations, 0)
        self.assertEqual(tokens.settlements, [])

    def test_dispatch_intent_failure_releases_only_after_not_sent_journal_commit(self):
        class FailingDispatchStore(FakeTokenBudgetStore):
            def mark_dispatch_intent(self, reservation_id, now=None):
                self.dispatches.append(reservation_id)
                raise RuntimeError("commit acknowledgement lost")

        class LostJournalAck(FakeProviderUsageStore):
            def finish_request(self, attempt_id, event_type, **kwargs):
                super().finish_request(attempt_id, event_type, **kwargs)
                raise ProviderUsageLedgerError("commit acknowledgement lost")

        adapter = FakeAdapter()
        telemetry = LostJournalAck()
        tokens = FailingDispatchStore()
        gateway = ProviderGateway(
            self.config(max_tokens_per_day=100, max_tokens_per_request=50),
            adapter, telemetry_ledger=telemetry, token_usage_ledger=tokens,
        )

        with self.assertRaisesRegex(ProviderError, "adapter was not invoked"):
            gateway.generate(GenerationRequest("qa", "task"))

        self.assertEqual(adapter.calls, 0)
        self.assertEqual([event[0] for event in telemetry.requests],
                         ["started", "not_sent"])
        self.assertEqual(tokens.confirmed_releases, ["reservation-1"])

    def test_token_reservation_failure_is_journaled_as_not_sent(self):
        adapter = FakeAdapter()
        quota = FakeRequestQuotaStore()
        telemetry = FakeProviderUsageStore()
        tokens = FakeTokenBudgetStore(RuntimeError("token ledger unavailable"))
        gateway = ProviderGateway(
            self.config(max_tokens_per_day=100, max_tokens_per_request=50),
            adapter, usage_ledger=quota, telemetry_ledger=telemetry,
            token_usage_ledger=tokens,
        )

        with self.assertRaises(ProviderError):
            gateway.generate(GenerationRequest("qa", "task"))

        self.assertEqual(adapter.calls, 0)
        self.assertEqual(quota.reservations, 1)
        self.assertEqual(tokens.settlements, [])
        self.assertEqual([event[0] for event in telemetry.requests],
                         ["started", "not_sent"])

    def test_request_quota_failure_is_journaled_as_not_sent_before_token_reservation(self):
        adapter = FakeAdapter()
        telemetry = FakeProviderUsageStore()
        tokens = FakeTokenBudgetStore()
        gateway = ProviderGateway(
            self.config(max_tokens_per_day=100, max_tokens_per_request=50),
            adapter, usage_ledger=FakeRequestQuotaStore(RuntimeError("quota unavailable")),
            telemetry_ledger=telemetry, token_usage_ledger=tokens,
        )

        with self.assertRaises(ProviderError):
            gateway.generate(GenerationRequest("qa", "task"))

        self.assertEqual(adapter.calls, 0)
        self.assertEqual(tokens.reservations, 0)
        self.assertEqual([event[0] for event in telemetry.requests],
                         ["started", "not_sent"])

    def test_explicit_adapter_identity_and_result_metadata(self):
        adapter = FakeAdapter()
        gateway = ProviderGateway(self.config(), adapter)
        result = gateway.generate(GenerationRequest("qa", "run tests"))
        self.assertEqual(result.provider_id, "offline-test")
        self.assertEqual(result.model_id, "deterministic-v1")
        self.assertEqual(result.text, "test result")

    def test_gateway_exposes_provider_token_counts(self):
        gateway = ProviderGateway(self.config(), FakeAdapter(
            AdapterResponse("answer", 12, 7)
        ))
        result = gateway.generate(GenerationRequest("qa", "task"))
        self.assertEqual(result.input_tokens, 12)
        self.assertEqual(result.output_tokens, 7)

    def test_rejects_adapter_identity_mismatch(self):
        adapter = FakeAdapter()
        adapter.model_id = "other-model"
        with self.assertRaises(ProviderError):
            ProviderGateway(self.config(), adapter)

    def test_enforces_request_limit(self):
        adapter = FakeAdapter()
        gateway = ProviderGateway(self.config(max_requests_per_run=1), adapter)
        gateway.generate(GenerationRequest("qa", "first"))
        with self.assertRaises(ProviderError):
            gateway.generate(GenerationRequest("qa", "second"))
        self.assertEqual(adapter.calls, 1)

    def test_enforces_input_limit_before_call(self):
        adapter = FakeAdapter()
        gateway = ProviderGateway(self.config(max_input_chars=3), adapter)
        with self.assertRaises(ProviderError):
            gateway.generate(GenerationRequest("qa", "four"))
        self.assertEqual(adapter.calls, 0)

    def test_enforces_output_limit(self):
        adapter = FakeAdapter(output="12345")
        gateway = ProviderGateway(self.config(max_output_chars=4), adapter)
        with self.assertRaises(ProviderError):
            gateway.generate(GenerationRequest("qa", "ok"))

    def test_total_character_budget_counts_input_and_output(self):
        adapter = FakeAdapter(output="1234")
        gateway = ProviderGateway(self.config(max_total_chars_per_run=7), adapter)
        with self.assertRaises(ProviderError):
            gateway.generate(GenerationRequest("qa", "four"))
        self.assertEqual(adapter.calls, 1)

    def test_provider_failure_does_not_trigger_fallback(self):
        adapter = FakeAdapter(error=TimeoutError())
        gateway = ProviderGateway(self.config(), adapter)
        with self.assertRaises(ProviderError):
            gateway.generate(GenerationRequest("qa", "task"))
        self.assertEqual(adapter.calls, 1)

    def test_rejects_invalid_budget_configuration(self):
        with self.assertRaises(ValueError):
            self.config(max_requests_per_run=0)

    def test_persistent_daily_limit_blocks_calls_across_gateway_instances(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "quota.sqlite"
            first_adapter = FakeAdapter()
            with DailyUsageLedger(path) as first_ledger:
                first = ProviderGateway(
                    self.config(max_requests_per_day=1), first_adapter, first_ledger
                )
                first.generate(GenerationRequest("qa", "first"))
            second_adapter = FakeAdapter()
            with DailyUsageLedger(path) as second_ledger:
                second = ProviderGateway(
                    self.config(max_requests_per_day=1), second_adapter, second_ledger
                )
                with self.assertRaises(ProviderError):
                    second.generate(GenerationRequest("qa", "second"))
            self.assertEqual(first_adapter.calls, 1)
            self.assertEqual(second_adapter.calls, 0)

    def test_failed_provider_call_still_consumes_persistent_daily_slot(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "quota.sqlite"
            with DailyUsageLedger(path) as ledger:
                failing = ProviderGateway(
                    self.config(max_requests_per_day=1),
                    FakeAdapter(error=TimeoutError()), ledger,
                )
                with self.assertRaises(ProviderError):
                    failing.generate(GenerationRequest("qa", "first"))
                next_gateway = ProviderGateway(
                    self.config(max_requests_per_day=1), FakeAdapter(), ledger,
                )
                with self.assertRaises(ProviderError):
                    next_gateway.generate(GenerationRequest("qa", "second"))

    def test_exact_daily_token_budget_blocks_after_limit(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "tokens.sqlite"
            adapter = FakeAdapter(AdapterResponse("answer", 60, 40))
            with DailyTokenUsageLedger(path) as ledger:
                gateway = ProviderGateway(
                    self.config(max_tokens_per_day=100, max_tokens_per_request=100), adapter,
                    token_usage_ledger=ledger,
                )
                gateway.generate(GenerationRequest("qa", "first"))
                with self.assertRaises(ProviderError):
                    gateway.generate(GenerationRequest("qa", "second"))
            self.assertEqual(adapter.calls, 1)

    def test_token_budget_requires_exact_usage_metadata(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "tokens.sqlite"
            adapter = FakeAdapter("unmetered answer")
            with DailyTokenUsageLedger(path) as ledger:
                gateway = ProviderGateway(
                    self.config(max_tokens_per_day=100, max_tokens_per_request=100), adapter,
                    token_usage_ledger=ledger,
                )
                with self.assertRaises(ProviderError):
                    gateway.generate(GenerationRequest("qa", "first"))
                with self.assertRaises(ProviderError):
                    gateway.generate(GenerationRequest("qa", "second"))
            self.assertEqual(adapter.calls, 1)

    def test_token_budget_requires_ledger(self):
        with self.assertRaises(ProviderError):
            ProviderGateway(self.config(max_tokens_per_day=100, max_tokens_per_request=100), FakeAdapter())


    def test_verified_free_tier_mode_blocks_unverified_model(self):
        from datetime import datetime, timedelta, timezone
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "free.sqlite"
            adapter = FakeAdapter()
            with SQLiteFreeTierRegistry(path) as registry:
                gateway = ProviderGateway(
                    self.config(require_verified_free_tier=True), adapter,
                    free_tier_registry=registry,
                )
                with self.assertRaises(ProviderError):
                    gateway.generate(GenerationRequest("qa", "task"))
                registry.record_verification(
                    provider_id="offline-test", model_id="deterministic-v1",
                    status="free", verified_at=datetime.now(timezone.utc),
                    recheck_after=datetime.now(timezone.utc) + timedelta(days=1),
                    source_name="official provider pricing",
                    source_url="https://provider.example/pricing",
                )
                gateway.generate(GenerationRequest("qa", "task"))
            self.assertEqual(adapter.calls, 1)


    def test_generation_request_uses_claim_fenced_provider_journal_start(self):
        claim = LeaseClaim(
            "fenced-provider-task", "worker-a", 1,
            datetime.now(timezone.utc).isoformat(),
        )
        telemetry = FencedFakeProviderUsageStore()
        gateway = ProviderGateway(
            self.config(), FakeAdapter("fenced response"),
            telemetry_ledger=telemetry,
        )
        result = gateway.generate(GenerationRequest(
            "specialist", "bounded prompt",
            task_id="fenced-provider-task", phase="planning",
            lease_claim=claim,
        ))
        self.assertEqual(result.text, "fenced response")
        self.assertIs(telemetry.fenced_start["lease_claim"], claim)
        self.assertEqual(telemetry.fenced_start["task_id"], "fenced-provider-task")
        self.assertEqual(telemetry.requests[0][0], "started")

    def test_free_tier_only_is_fail_closed_by_default(self):
        config = ProviderConfig("offline-test", "deterministic-v1")
        with self.assertRaises(ProviderError):
            ProviderGateway(config, FakeAdapter())

    def test_expired_lease_context_blocks_provider_before_quota_reservation(self):
        class LostLease:
            current_claim = type("Claim", (), {
                "task_id": "task-1", "worker_id": "worker-1", "lease_generation": 3,
            })()

            def require_live(self):
                raise RuntimeError("lease expired")

        adapter = FakeAdapter()
        quota = FakeRequestQuotaStore()
        telemetry = FakeProviderUsageStore()
        gateway = ProviderGateway(
            self.config(), adapter, usage_ledger=quota,
            telemetry_ledger=telemetry,
        )
        request = GenerationRequest(
            "qa", "prompt", task_id="task-1", phase="qa",
            lease_context=LostLease(),
        )

        with self.assertRaisesRegex(ProviderError, "lease is no longer live"):
            gateway.generate(request)

        self.assertEqual(adapter.calls, 0)
        self.assertEqual(quota.reservations, 0)
        self.assertEqual(telemetry.requests, [])

    def test_lease_lost_during_provider_call_suppresses_late_output(self):
        class MutableLease:
            def __init__(self):
                self.live = True
                self.current_claim = type("Claim", (), {
                    "task_id": "task-1", "worker_id": "worker-1",
                    "lease_generation": 3,
                })()

            def require_live(self):
                if not self.live:
                    raise RuntimeError("lease expired")

        class LeaseLosingAdapter(FakeAdapter):
            def generate(self, request):
                self.calls += 1
                request.lease_context.live = False
                return "must not reach engine"

        lease = MutableLease()
        adapter = LeaseLosingAdapter()
        telemetry = FakeProviderUsageStore()
        gateway = ProviderGateway(
            self.config(), adapter, telemetry_ledger=telemetry,
        )
        request = GenerationRequest(
            "qa", "prompt", task_id="task-1", phase="qa",
            lease_context=lease,
        )

        with self.assertRaises(ProviderError):
            gateway.generate(request)

        self.assertEqual(adapter.calls, 1)
        self.assertEqual([event[0] for event in telemetry.requests],
                         ["started", "transport_error_unknown"])
        self.assertEqual(telemetry.attempts[-1]["outcome"], "provider_error")

    def test_lease_lost_after_metered_response_records_unknown_once(self):
        class MutableLease:
            def __init__(self):
                self.live = True
                self.current_claim = type("Claim", (), {
                    "task_id": "task-1", "worker_id": "worker-1",
                    "lease_generation": 3,
                })()

            def require_live(self):
                if not self.live:
                    raise RuntimeError("lease expired")

        class LeaseLosingMeteredAdapter(FakeAdapter):
            def generate(self, request):
                self.calls += 1
                request.lease_context.live = False
                return AdapterResponse("late answer", 12, 7)

        lease = MutableLease()
        adapter = LeaseLosingMeteredAdapter()
        quota = FakeRequestQuotaStore()
        telemetry = FakeProviderUsageStore()
        tokens = FakeTokenBudgetStore()
        gateway = ProviderGateway(
            self.config(max_tokens_per_day=100, max_tokens_per_request=50),
            adapter, usage_ledger=quota, telemetry_ledger=telemetry,
            token_usage_ledger=tokens,
        )
        request = GenerationRequest(
            "qa", "prompt", task_id="task-1", phase="qa",
            lease_context=lease,
        )

        with self.assertRaises(ProviderError):
            gateway.generate(request)

        self.assertEqual(adapter.calls, 1)
        self.assertEqual(quota.reservations, 1)
        self.assertEqual(tokens.reservations, 1)
        self.assertEqual(tokens.settlements, [("reservation-1", None, None)])
        self.assertEqual([event[0] for event in telemetry.requests],
                         ["started", "transport_error_unknown"])
        self.assertEqual(telemetry.attempts[-1]["outcome"], "provider_error")

if __name__ == "__main__":
    unittest.main()
