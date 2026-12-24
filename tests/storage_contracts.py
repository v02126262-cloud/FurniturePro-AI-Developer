"""Reusable behavioral contract shared by SQLite and PostgreSQL queue adapters."""
from datetime import timedelta
import uuid

from orchestrator.task_queue import QueueError
from orchestrator.agents import Role
from orchestrator.dispatcher import create_run, record_role_outputs
from orchestrator.storage import RunStoreError
from orchestrator.task_contract import TaskSpec


TASK = {
    "task": "Verify portable fenced queue behavior",
    "project": "Storage Contract",
    "allowed_paths": ["orchestrator/storage_contract.py"],
}



def assert_issue_intake_contract(testcase, intake, queue, *, now):
    """Verify repository identity, idempotency, conflicts and metadata across intake adapters."""
    from orchestrator.github_issue_source import IssueBatch, IssueTask
    from orchestrator.issue_ingestion import repository_task_id
    from orchestrator.task_contract import parse_task

    suffix = uuid.uuid4().hex[:10]
    first_repository = f"contract-{suffix}/primary"
    second_repository = f"contract-{suffix}/secondary"
    issue_number = 42_424

    spec = parse_task({
        "project": "Shared Issue Intake Contract",
        "task": "Preserve repository-scoped issue identity and scheduling metadata",
        "allowed_paths": ["orchestrator/issue_intake_contract.py"],
        "required_capabilities": ["python"],
        "required_roles": ["specialist-engineer"],
        "priority": 37,
    })

    def make_batch(repository, task_spec, number=issue_number, url_repository=None):
        url_owner = url_repository or repository
        issue = IssueTask(
            issue_number=number,
            title="AI task: shared intake contract",
            html_url=f"https://github.com/{url_owner}/issues/{number}",
            task=task_spec,
        )
        return IssueBatch((issue,), ())

    first_batch = make_batch(first_repository, spec)
    first_id = repository_task_id(first_repository, issue_number)
    inserted = intake(first_batch, first_repository, now)
    testcase.assertEqual(inserted.added, (issue_number,))
    testcase.assertEqual(inserted.already_present, ())
    testcase.assertEqual(inserted.conflicts, ())

    stored = queue.get(first_id)
    testcase.assertIsNotNone(stored)
    testcase.assertEqual(stored.spec, spec)
    testcase.assertEqual(stored.spec.required_capabilities, ("python",))
    testcase.assertEqual(stored.spec.required_roles, ("specialist-engineer",))
    testcase.assertEqual(stored.spec.priority, 37)
    testcase.assertEqual(
        [event.event_type for event in queue.events_for(first_id)],
        ["enqueued"],
    )

    repeated = intake(first_batch, first_repository, now)
    testcase.assertEqual(repeated.added, ())
    testcase.assertEqual(repeated.already_present, (issue_number,))
    testcase.assertEqual(repeated.conflicts, ())
    testcase.assertEqual(
        [event.event_type for event in queue.events_for(first_id)],
        ["enqueued"],
        "Repeated intake must not append a second enqueue event.",
    )

    changed_spec = parse_task({
        "project": "Shared Issue Intake Contract",
        "task": "A changed task body must never overwrite the existing task",
        "allowed_paths": ["orchestrator/changed_issue.py"],
    })
    changed = intake(
        make_batch(first_repository, changed_spec),
        first_repository,
        now,
    )
    testcase.assertEqual(changed.added, ())
    testcase.assertEqual(changed.already_present, ())
    testcase.assertEqual(len(changed.conflicts), 1)
    testcase.assertEqual(queue.get(first_id).spec, spec)

    # The same issue number in another repository is a different source task.
    second_id = repository_task_id(second_repository, issue_number)
    second = intake(
        make_batch(second_repository, spec),
        second_repository,
        now,
    )
    testcase.assertEqual(second.added, (issue_number,))
    testcase.assertNotEqual(first_id, second_id)
    testcase.assertEqual(queue.get(second_id).spec, spec)
    testcase.assertEqual(
        [event.event_type for event in queue.events_for(second_id)],
        ["enqueued"],
    )

    # A source URL that does not match the configured repository is rejected.
    invalid_number = issue_number + 1
    invalid_url = intake(
        make_batch(
            first_repository,
            spec,
            number=invalid_number,
            url_repository=second_repository,
        ),
        first_repository,
        now,
    )
    testcase.assertEqual(invalid_url.added, ())
    testcase.assertEqual(invalid_url.already_present, ())
    testcase.assertEqual(len(invalid_url.conflicts), 1)
    testcase.assertIsNone(
        queue.get(repository_task_id(first_repository, invalid_number))
    )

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

    # A stale worker must not extend its old lease after another worker has
    # reclaimed the task, even when the stale claim still carries a valid
    # worker identity and an earlier successful renewal.
    with testcase.assertRaises(QueueError):
        queue.renew_claim(
            renewed, lease_seconds=30, now=reclaimed_at + timedelta(seconds=1),
        )

    with testcase.assertRaises(QueueError):
        queue.complete_claim(renewed, now=reclaimed_at + timedelta(seconds=1))

    # A stale worker must not block or reschedule the replacement worker's
    # claim. These mutations must be fenced by the same exact generation.
    with testcase.assertRaises(QueueError):
        queue.block_claim(
            renewed, reason="stale worker attempted to block",
            now=reclaimed_at + timedelta(seconds=1),
        )
    with testcase.assertRaises(QueueError):
        queue.schedule_retry(
            renewed, failure_class="rate_limited",
            now=reclaimed_at + timedelta(seconds=1),
        )

    still_owned = queue.get(task_id)
    testcase.assertEqual(still_owned.status.value, "claimed")
    testcase.assertEqual(still_owned.worker_id, "contract-worker-b")
    testcase.assertEqual(still_owned.lease_generation, second.lease_generation)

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

    # Blocking and audited requeue are part of the portable queue contract.
    blocked_id = "contract-block-" + uuid.uuid4().hex[:20]
    queue.enqueue(blocked_id, TASK, now=now + timedelta(seconds=100))
    blocked_claim = queue.claim_next_fenced(
        "contract-worker-block", lease_seconds=30,
        now=now + timedelta(seconds=101),
    )
    testcase.assertIsNotNone(blocked_claim)
    blocked = queue.block_claim(
        blocked_claim, reason="operator review required",
        now=now + timedelta(seconds=102),
    )
    testcase.assertEqual(blocked.status.value, "blocked")
    testcase.assertIsNone(blocked.worker_id)
    testcase.assertIsNone(blocked.lease_until)

    requeued = queue.requeue(
        blocked_id, "contract-operator",
        reason="review completed", now=now + timedelta(seconds=103),
    )
    testcase.assertEqual(requeued.status.value, "pending")
    testcase.assertEqual(requeued.lease_generation, blocked_claim.lease_generation)

    final_claim = queue.claim_next_fenced(
        "contract-worker-final", lease_seconds=30,
        now=now + timedelta(seconds=104),
    )
    testcase.assertIsNotNone(final_claim)
    testcase.assertEqual(final_claim.task_id, blocked_id)
    testcase.assertEqual(
        final_claim.lease_generation, blocked_claim.lease_generation + 1,
    )
    queue.complete_claim(final_claim, now=now + timedelta(seconds=105))

    lifecycle = queue.events_for(blocked_id)
    testcase.assertEqual(
        [event.event_type for event in lifecycle],
        ["enqueued", "claimed", "blocked", "requeued", "claimed", "completed"],
    )
    testcase.assertEqual(
        [event.lease_generation for event in lifecycle],
        [0, 1, 1, 1, 2, 2],
    )
    testcase.assertEqual(lifecycle[2].reason, "operator review required")
    testcase.assertEqual(lifecycle[3].actor_id, "contract-operator")
    testcase.assertEqual(lifecycle[3].reason, "review completed")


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
    reserved_snapshot = ledger.check_available(
        provider_id, model_id, 100, now=now,
    )
    testcase.assertEqual(reserved_snapshot["reserved_tokens"], 80)
    testcase.assertEqual(reserved_snapshot["remaining_tokens"], 20)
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

    # Actual provider usage is authoritative even when it exceeds the
    # conservative pre-call reservation. Never discard the overrun: record
    # exact usage and fail closed for subsequent requests in this bucket.
    overrun_provider = provider_id + "-overrun"
    overrun = ledger.reserve(
        overrun_provider, model_id, 100, 60, now=now,
    )
    overrun_usage = ledger.settle(overrun, 90, 30, now=now)
    testcase.assertEqual(overrun_usage["total_tokens"], 120)
    testcase.assertEqual(overrun_usage["unmetered_attempts"], 0)
    with testcase.assertRaises(DailyTokenBudgetExceeded):
        ledger.reserve(overrun_provider, model_id, 100, 1, now=now)
    with testcase.assertRaises(DailyTokenBudgetExceeded):
        ledger.check_available(overrun_provider, model_id, 100, now=now)

    # UTC day rollover and model identity are independent budget buckets.
    next_day = now + timedelta(days=1)
    rollover = ledger.reserve(provider_id, model_id, 100, 100, now=next_day)
    ledger.settle(rollover, 0, 0, now=next_day)
    other_model = ledger.reserve(provider_id, model_id + "-other", 100, 100, now=now)
    ledger.settle(other_model, 0, 0, now=now)

    # A stale caller cannot bypass a newer, lower persisted policy.
    policy_provider = provider_id + "-lowered-policy"
    ledger.configure_limit(policy_provider, model_id, 80, now=now)
    ledger.record(policy_provider, model_id, 60, 0, now=now)
    available = ledger.check_available(policy_provider, model_id, 100, now=now)
    testcase.assertEqual(available["daily_limit"], 80)
    testcase.assertEqual(available["remaining_tokens"], 20)
    with testcase.assertRaises(DailyTokenBudgetExceeded):
        ledger.reserve(policy_provider, model_id, 100, 30, now=now)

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



def _save_run_if_claim_owned(store, queue, run, claim, *, now):
    """Call the adapter's fenced save API without leaking SQLite details."""
    # The portable adapter hides SQLite's database-path parameter; the
    # raw SQLite store still needs it to verify same-file atomic fencing.
    if hasattr(store, "_run_store") and hasattr(store, "_queue_database"):
        return store.save_if_claim_owned(run, claim, now=now)
    queue_database = getattr(queue, "db_path", None)
    if queue_database is not None:
        return store.save_if_claim_owned(run, queue_database, claim, now=now)
    return store.save_if_claim_owned(run, claim, now=now)


def assert_fenced_run_store_contract(testcase, queue, store, *, now):
    """Verify stale-claim rejection and atomic run/artifact round-trip."""
    task_id = "contract-run-" + uuid.uuid4().hex[:16]
    spec = TaskSpec(
        "Verify fenced run persistence", "Storage Contract",
        ("orchestrator/storage.py",),
    )
    run = create_run(spec, task_id)
    run = record_role_outputs(run, Role.COORDINATOR, {
        "task_record": "Contract task accepted",
        "status_report": "Ready for planning",
    })
    queue.enqueue(task_id, {
        "task": spec.task, "project": spec.project,
        "allowed_paths": list(spec.allowed_paths),
        "priority": 1000,
    }, now=now)

    stale = queue.claim_next_fenced(
        "contract-run-worker-a", lease_seconds=30, now=now,
    )
    testcase.assertIsNotNone(stale)
    current = queue.claim_next_fenced(
        "contract-run-worker-b", lease_seconds=300,
        now=now + timedelta(seconds=31),
    )
    testcase.assertIsNotNone(current)
    testcase.assertGreater(current.lease_generation, stale.lease_generation)

    with testcase.assertRaises(RunStoreError):
        _save_run_if_claim_owned(
            store, queue, run, stale, now=now + timedelta(seconds=32),
        )
    testcase.assertIsNone(store.load(task_id))

    _save_run_if_claim_owned(
        store, queue, run, current, now=now + timedelta(seconds=33),
    )
    restored = store.load(task_id)
    testcase.assertEqual(restored, run)
    testcase.assertEqual(restored.artifacts, run.artifacts)


def assert_approval_ledger_contract(testcase, ledger, *, now):
    """Exercise approval scope, latest-decision and append-only ordering semantics."""
    from datetime import timedelta
    from orchestrator.approvals import ApprovalError, ApprovalStage

    task_id = "contract-approval-" + uuid.uuid4().hex[:16]
    digest = "a" * 64
    changed_digest = "b" * 64
    stage = ApprovalStage.PLAN

    first = ledger.record_decision(
        task_id, stage, "contract-reviewer-a", digest, True, now=now,
    )
    testcase.assertTrue(first.approved)
    testcase.assertTrue(ledger.require_approved(task_id, stage, digest).approved)

    # A decision is bound to the exact digest and stage.
    testcase.assertFalse(ledger.is_approved(task_id, stage, changed_digest))
    testcase.assertFalse(
        ledger.is_approved(task_id, ApprovalStage.IMPLEMENTATION, digest)
    )

    denied = ledger.record_decision(
        task_id, stage, "contract-reviewer-b", digest, False,
        now=now + timedelta(seconds=1),
    )
    testcase.assertGreater(denied.approval_id, first.approval_id)
    testcase.assertFalse(ledger.is_approved(task_id, stage, digest))
    with testcase.assertRaises(ApprovalError):
        ledger.require_approved(task_id, stage, digest)

    # A later approval for a changed scope does not authorize the old scope.
    changed = ledger.record_decision(
        task_id, stage, "contract-reviewer-c", changed_digest, True,
        now=now + timedelta(seconds=2),
    )
    testcase.assertGreater(changed.approval_id, denied.approval_id)
    testcase.assertTrue(ledger.is_approved(task_id, stage, changed_digest))
    testcase.assertFalse(ledger.is_approved(task_id, stage, digest))
    latest = ledger.latest(task_id, stage)
    testcase.assertEqual(latest.approval_id, changed.approval_id)
    testcase.assertEqual(latest.actor_id, "contract-reviewer-c")
    testcase.assertEqual(latest.scope_digest, changed_digest)



def assert_provider_request_journal_contract(testcase, ledger, *, now):
    """Exercise request lifecycle, ambiguity, reconciliation and immutable history."""
    from orchestrator.provider_usage import ProviderUsageLedgerError

    task_id = "contract-provider-task-" + uuid.uuid4().hex[:12]
    attempt_id = ledger.begin_request(
        provider_id="contract-provider",
        model_id="contract-model",
        role="SPECIALIST_ENGINEER",
        task_id=task_id,
        phase="IMPLEMENTATION",
        now=now,
    )
    started = ledger.request_attempt(attempt_id)
    testcase.assertEqual(len(started), 1)
    testcase.assertEqual(started[0]["event_type"], "started")
    testcase.assertEqual(started[0]["task_id"], task_id)
    testcase.assertEqual(started[0]["phase"], "IMPLEMENTATION")

    ledger.finish_request(
        attempt_id, "transport_error_unknown",
        now=now + timedelta(seconds=1),
    )
    history = ledger.request_attempt(attempt_id)
    testcase.assertEqual(
        [event["event_type"] for event in history],
        ["started", "transport_error_unknown"],
    )
    with testcase.assertRaises(ValueError):
        ledger.finish_request(
            attempt_id, "response_received",
            now=now + timedelta(seconds=2),
        )

    unresolved = [row for row in ledger.unresolved_requests()
                  if row["attempt_id"] == attempt_id]
    testcase.assertEqual(len(unresolved), 1)
    testcase.assertEqual(unresolved[0]["terminal_event_type"], "transport_error_unknown")

    # Reconciliation is an operator attestation, not a provider retry or rewrite.
    record = ledger.reconcile_request(
        attempt_id,
        actor_id="contract-operator",
        resolution="confirmed_not_received",
        evidence_ref="provider-ticket-123",
        now=now + timedelta(seconds=3),
    )
    testcase.assertEqual(record["attempt_id"], attempt_id)
    testcase.assertEqual(record["actor_id"], "contract-operator")
    testcase.assertEqual(record["resolution"], "confirmed_not_received")
    testcase.assertEqual(record["evidence_ref"], "provider-ticket-123")
    testcase.assertEqual(ledger.request_attempt(attempt_id), history)
    testcase.assertFalse(any(
        row["attempt_id"] == attempt_id for row in ledger.unresolved_requests()
    ))
    with testcase.assertRaises(ValueError):
        ledger.reconcile_request(
            attempt_id,
            actor_id="contract-operator-2",
            resolution="confirmed_received",
            evidence_ref="provider-ticket-124",
            now=now + timedelta(seconds=4),
        )

    # A reconciliation closes an attempt even when its outcome remains
    # indeterminate. A late worker response must not rewrite the attestation.
    reconciled_only_id = ledger.begin_request(
        provider_id="contract-provider",
        model_id="contract-model",
        role="SPECIALIST_ENGINEER",
        task_id=task_id,
        phase="IMPLEMENTATION",
        now=now + timedelta(seconds=5),
    )
    ledger.reconcile_request(
        reconciled_only_id,
        actor_id="contract-operator",
        resolution="indeterminate",
        evidence_ref="provider-ticket-indeterminate",
        now=now + timedelta(seconds=6),
    )
    reconciled_history = ledger.request_attempt(reconciled_only_id)
    testcase.assertEqual(
        [event["event_type"] for event in reconciled_history], ["started"],
    )
    with testcase.assertRaises(ValueError):
        ledger.finish_request(
            reconciled_only_id, "response_received",
            now=now + timedelta(seconds=7),
        )
    testcase.assertEqual(
        ledger.request_attempt(reconciled_only_id), reconciled_history,
    )

    # A failed preflight is conclusive evidence that no provider network call began.
    not_sent_id = ledger.begin_request(
        provider_id="contract-provider",
        model_id="contract-model",
        role="SPECIALIST_ENGINEER",
        now=now + timedelta(seconds=8),
    )
    ledger.finish_request(
        not_sent_id, "not_sent", now=now + timedelta(seconds=9),
    )
    testcase.assertEqual(
        [event["event_type"] for event in ledger.request_attempt(not_sent_id)],
        ["started", "not_sent"],
    )
    testcase.assertFalse(any(
        row["attempt_id"] == not_sent_id for row in ledger.unresolved_requests()
    ))
    with testcase.assertRaises(ValueError):
        ledger.reconcile_request(
            not_sent_id, actor_id="contract-operator",
            resolution="confirmed_not_received",
            evidence_ref="preflight-not-sent",
            now=now + timedelta(seconds=10),
        )

    # A process crash after durable begin remains discoverable after reopening.
    crashed_id = ledger.begin_request(
        provider_id="contract-provider",
        model_id="contract-model",
        role="TECHNICAL_LEAD",
        now=now + timedelta(seconds=11),
    )
    crashed = [row for row in ledger.unresolved_requests()
               if row["attempt_id"] == crashed_id]
    testcase.assertEqual(len(crashed), 1)
    testcase.assertIsNone(crashed[0]["terminal_event_type"])


def assert_free_tier_registry_contract(testcase, registry, *, now):
    """Ensure latest evidence, expiry and provider/model identity fail closed."""
    from orchestrator.free_tier_registry import FreeTierVerificationError

    suffix = uuid.uuid4().hex[:12]
    provider = "contract-provider-" + suffix
    model = "contract-model-" + suffix
    other_model = model + "-other"
    source = "https://provider.example/pricing"

    registry.record_verification(
        provider_id=provider, model_id=model, status="free",
        verified_at=now, recheck_after=now + timedelta(days=2),
        source_name="official pricing", source_url=source,
    )
    testcase.assertEqual(
        registry.require_current_free(provider, model, now=now)["status"], "free",
    )
    # A newer unknown observation supersedes a previously free record.
    registry.record_verification(
        provider_id=provider, model_id=model, status="unknown",
        verified_at=now + timedelta(seconds=1),
        recheck_after=now + timedelta(days=3),
        source_name="recheck", source_url=source,
    )
    with testcase.assertRaises(FreeTierVerificationError):
        registry.require_current_free(provider, model, now=now + timedelta(seconds=2))

    # Provider/model pairs are isolated; a different model needs its own evidence.
    registry.record_verification(
        provider_id=provider, model_id=other_model, status="free",
        verified_at=now, recheck_after=now + timedelta(days=2),
        source_name="other model pricing", source_url=source,
    )
    testcase.assertEqual(
        registry.require_current_free(provider, other_model, now=now)["status"],
        "free",
    )
    with testcase.assertRaises(FreeTierVerificationError):
        registry.require_current_free(provider + "-missing", other_model, now=now)

    # Expired evidence must fail closed even if its status says free.
    expired_provider = provider + "-expired"
    registry.record_verification(
        provider_id=expired_provider, model_id=model, status="free",
        verified_at=now - timedelta(days=3),
        recheck_after=now - timedelta(days=1),
        source_name="expired pricing", source_url=source,
    )
    with testcase.assertRaises(FreeTierVerificationError):
        registry.require_current_free(expired_provider, model, now=now)
