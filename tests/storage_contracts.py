"""Reusable behavioral contract shared by SQLite and PostgreSQL queue adapters."""
from datetime import timedelta
import uuid

from orchestrator.task_queue import QueueError


TASK = {
    "task": "Verify portable fenced queue behavior",
    "project": "Storage Contract",
    "allowed_paths": ["orchestrator/storage_contract.py"],
}


def assert_fenced_queue_contract(testcase, queue, *, now):
    """Exercise lifecycle invariants against any FencedTaskQueueStore adapter."""
    task_id = "contract-" + uuid.uuid4().hex[:24]
    queue.enqueue(task_id, TASK, now=now)

    first = queue.claim_next_fenced(
        "contract-worker-a", lease_seconds=30, now=now,
    )
    testcase.assertIsNotNone(first)
    testcase.assertEqual(first.task_id, task_id)
    testcase.assertEqual(first.lease_generation, 1)

    renewed = queue.renew_claim(
        first, lease_seconds=30, now=now + timedelta(seconds=5),
    )
    testcase.assertEqual(renewed.lease_generation, first.lease_generation)

    reclaimed_at = now + timedelta(seconds=36)
    second = queue.claim_next_fenced(
        "contract-worker-b", lease_seconds=30, now=reclaimed_at,
    )
    testcase.assertIsNotNone(second)
    testcase.assertEqual(second.task_id, task_id)
    testcase.assertEqual(second.lease_generation, first.lease_generation + 1)

    with testcase.assertRaises(QueueError):
        queue.complete_claim(renewed, now=reclaimed_at + timedelta(seconds=1))

    completed = queue.complete_claim(
        second, now=reclaimed_at + timedelta(seconds=2),
    )
    testcase.assertEqual(completed.status.value, "completed")

    events = queue.events_for(task_id)
    testcase.assertEqual(
        [event.event_type for event in events],
        ["enqueued", "claimed", "lease_renewed", "reclaimed", "completed"],
    )
    testcase.assertEqual(
        [event.lease_generation for event in events],
        [0, 1, 1, 2, 2],
    )


def assert_request_quota_contract(testcase, ledger, *, now):
    """Exercise daily request quota semantics against any RequestQuotaStore."""
    provider_id = "contract-provider-" + uuid.uuid4().hex
    testcase.assertEqual(ledger.reserve(provider_id, 2, now=now), 1)
    testcase.assertEqual(ledger.reserve(provider_id, 2, now=now), 2)
    from orchestrator.quota_ledger import DailyQuotaExceeded
    with testcase.assertRaises(DailyQuotaExceeded):
        ledger.reserve(provider_id, 2, now=now)

    # UTC rollover must reset only the date bucket, not provider identity.
    next_day = now + timedelta(days=1)
    testcase.assertEqual(ledger.reserve(provider_id, 2, now=next_day), 1)
    testcase.assertEqual(ledger.reserve(provider_id + "-other", 1, now=now), 1)


def assert_token_budget_contract(testcase, ledger, *, now):
    """Exercise exact-token reservations, settlement, isolation and fail-closed behavior."""
    from orchestrator.token_quota import DailyTokenBudgetExceeded, TokenUsageUnavailable

    provider_id = "contract-token-provider-" + uuid.uuid4().hex
    model_id = "contract-token-model"

    reservation = ledger.reserve(provider_id, model_id, 100, 80, now=now)
    with testcase.assertRaises(DailyTokenBudgetExceeded):
        ledger.reserve(provider_id, model_id, 100, 21, now=now)

    usage = ledger.settle(reservation, 12, 8, now=now)
    testcase.assertEqual(usage["attempts"], 1)
    testcase.assertEqual(usage["total_tokens"], 20)
    testcase.assertEqual(usage["unmetered_attempts"], 0)

    # The released reservation is replaced by exact observed usage.
    second = ledger.reserve(provider_id, model_id, 100, 80, now=now)
    settled = ledger.settle(second, 40, 40, now=now)
    testcase.assertEqual(settled["total_tokens"], 100)
    with testcase.assertRaises(DailyTokenBudgetExceeded):
        ledger.reserve(provider_id, model_id, 100, 1, now=now)

    # UTC day rollover and model identity are independent budget buckets.
    next_day = now + timedelta(days=1)
    rollover = ledger.reserve(provider_id, model_id, 100, 100, now=next_day)
    ledger.settle(rollover, 0, 0, now=next_day)
    other_model = ledger.reserve(provider_id, model_id + "-other", 100, 100, now=now)
    ledger.settle(other_model, 0, 0, now=now)

    # Missing provider usage is never guessed: enforcement pauses for that bucket.
    unknown_model = model_id + "-unknown"
    unknown = ledger.reserve(provider_id, unknown_model, 100, 50, now=now)
    unknown_usage = ledger.settle(unknown, None, None, now=now)
    testcase.assertEqual(unknown_usage["unmetered_attempts"], 1)
    with testcase.assertRaises(TokenUsageUnavailable):
        ledger.reserve(provider_id, unknown_model, 100, 1, now=now)
    next_unknown_day = ledger.reserve(
        provider_id, unknown_model, 100, 100, now=next_day,
    )
    ledger.settle(next_unknown_day, 0, 0, now=next_day)
