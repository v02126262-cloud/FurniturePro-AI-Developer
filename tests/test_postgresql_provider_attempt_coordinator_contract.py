from pathlib import Path
import unittest


SOURCE = (
    Path(__file__).resolve().parents[1]
    / "orchestrator"
    / "postgresql_provider_attempt_coordinator.py"
)


class PostgreSQLProviderAttemptCoordinatorContractTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.source = SOURCE.read_text(encoding="utf-8")
        cls.normalized = " ".join(cls.source.lower().split())

    def test_coordinator_uses_one_connection_and_owns_transaction(self):
        self.assertIn("class postgresqlproviderattemptcoordinator", self.normalized)
        self.assertIn("connection = self._connect()", self.normalized)
        self.assertIn("connection.commit()", self.normalized)
        self.assertIn("connection.rollback()", self.normalized)
        self.assertNotIn("postgresqldailyusageledger(", self.normalized)
        self.assertNotIn("postgresqldailytokenusageledger(", self.normalized)

    def test_prepare_serializes_attempt_before_fenced_queue_lock(self):
        prepare = self.normalized.split("def prepare_attempt", 1)[1]
        lock = prepare.index("pg_advisory_xact_lock(hashtextextended")
        queue = prepare.index("from queued_tasks where task_id=%s for update")
        self.assertLess(lock, queue)
        self.assertIn("lease_generation", prepare)
        self.assertIn("lease_until", prepare)

    def test_request_quota_is_reserved_with_conditional_upsert(self):
        self.assertIn("insert into provider_daily_usage(provider_id,utc_date,requests)", self.normalized)
        self.assertIn("where provider_daily_usage.requests < %s", self.normalized)
        self.assertIn("returning requests", self.normalized)

    def test_token_quota_is_optional_and_serialized_on_guard_row(self):
        self.assertIn("if token_daily_limit is not none", self.normalized)
        self.assertIn("insert into provider_token_budget_guard", self.normalized)
        self.assertIn("from provider_token_budget_guard", self.normalized)
        self.assertIn("for update", self.normalized)
        self.assertIn("insert into provider_token_reservations", self.normalized)
        self.assertIn("insert into provider_token_reservation_events", self.normalized)

    def test_attempt_and_both_provider_journals_share_prepare_transaction(self):
        self.assertIn("insert into provider_attempt_states", self.normalized)
        self.assertIn("insert into provider_attempt_state_events", self.normalized)
        self.assertIn("insert into provider_request_events", self.normalized)
        self.assertIn("values (%s,'prepared',%s)", self.normalized)
        self.assertIn("values (%s,%s,%s,%s,%s,%s,%s,'started')", self.normalized)

    def test_dispatch_intent_is_fenced_and_committed_before_provider_io(self):
        method = self.normalized.split("def mark_dispatch_intent", 1)[1].split(
            "def prepare_attempt", 1
        )[0]
        self.assertIn("for update", method)
        self.assertIn("from queued_tasks where task_id=%s for update", method)
        self.assertIn("the exact queue lease is no longer live", method)
        self.assertIn("update provider_attempt_states", method)
        self.assertIn("set state='dispatch_intent'", method)
        self.assertIn("insert into provider_attempt_state_events", method)
        self.assertIn("insert into provider_token_reservation_events", method)
        self.assertIn("event_type='dispatch_intent'", method)
        self.assertIn("connection.commit()", method)
        self.assertIn('state == "dispatch_intent"', method)
        self.assertIn("missing its immutable transition evidence", method)
        self.assertIn("the provider call must not be repeated", method)
        self.assertIn("fail closed on replay", method)

    def test_recovery_only_closes_pre_dispatch_attempt_and_never_retries(self):
        method = self.normalized.split("def recover_pre_dispatch_attempt", 1)[1].split(
            "def prepare_attempt", 1
        )[0]
        self.assertIn('return self.finalize_attempt(attempt_id, "not_sent")', method)
        self.assertIn("dispatch_intent attempt is deliberately left ambiguous", method)
        self.assertIn("never releases its reservation or retries the provider call", method)

    def test_terminal_finalization_is_atomic_and_does_not_mutate_queue(self):
        method = self.normalized.split("def finalize_attempt", 1)[1].split(
            "def prepare_attempt", 1
        )[0]
        self.assertIn("for update", method)
        self.assertIn("update provider_attempt_states", method)
        self.assertIn("terminal_digest", method)
        self.assertIn("insert into provider_attempt_state_events", method)
        self.assertIn("insert into provider_request_events", method)
        self.assertIn("insert into provider_daily_token_events", method)
        self.assertIn("insert into provider_token_reservation_events", method)
        self.assertIn("delete from provider_token_reservations", method)
        self.assertIn("connection.commit()", method)
        self.assertIn("connection.rollback()", method)
        self.assertNotIn("update queued_tasks", method)
        self.assertNotIn("from queued_tasks", method)

    def test_terminal_replay_checks_exact_state_request_and_token_evidence(self):
        method = self.normalized.split("def finalize_attempt", 1)[1].split(
            "def prepare_attempt", 1
        )[0]
        self.assertIn("stored_digest != terminal_digest", method)
        self.assertIn("stored_input != input_tokens", method)
        self.assertIn("stored_output != output_tokens", method)
        self.assertIn("response_received", method)
        self.assertIn("provider_rejected", method)
        self.assertIn("transport_error_unknown", method)
        self.assertIn("not_sent", method)
        self.assertIn("missing or conflicts with immutable state evidence", method)
        self.assertIn("missing its unique, correctly linked token-reservation terminal event", method)

    def test_token_usage_is_recorded_and_linked_even_without_a_reservation(self):
        method = self.normalized.split("def finalize_attempt", 1)[1].split(
            "def prepare_attempt", 1
        )[0]
        write_path = method.split("usage_event_id = none", 1)[1]
        self.assertLess(
            write_path.index('if outcome != "not_sent"'),
            write_path.index("if reservation_id is not none"),
        )
        self.assertIn("usage_event_id=%s", method)
        self.assertIn("request_digest,usage_event_id", method)
        self.assertIn("stored_usage_event_id", method)
        self.assertIn("terminal attempt is missing its immutable token-usage link", method)
        self.assertIn("the terminal attempt does not match exact immutable token-usage evidence", method)

    def test_attempt_replay_rejects_identity_and_policy_changes(self):
        self.assertIn("from provider_attempt_states where attempt_id=%s", self.normalized)
        self.assertIn("attempt_id is already bound to a different request identity", self.normalized)
        self.assertIn("attempt_id is already bound to a different token reservation policy", self.normalized)
        self.assertIn('events.count("started") != 1', self.normalized)

    def test_parent_owned_attempt_persists_and_rechecks_free_tier_policy(self):
        prepare = self.normalized.split("def prepare_attempt", 1)[1]
        dispatch = self.normalized.split("def mark_dispatch_intent", 1)[1].split(
            "def finalize_attempt", 1
        )[0]
        self.assertIn("require_verified_free_tier: bool = false", self.normalized)
        self.assertIn("if require_verified_free_tier:", prepare)
        self.assertIn("self._require_current_free_tier(cursor, provider_id, model_id)", prepare)
        self.assertLess(
            prepare.index("self._require_current_free_tier(cursor, provider_id, model_id)"),
            prepare.index("insert into provider_daily_usage"),
        )
        self.assertIn("require_verified_free_tier", prepare)
        self.assertIn("require_verified_free_tier", dispatch)
        self.assertIn("self._require_current_free_tier(cursor, provider_id, model_id)", dispatch)
        self.assertLess(
            dispatch.index("self._require_current_free_tier(cursor, provider_id, model_id)"),
            dispatch.index("update provider_attempt_states"),
        )
        self.assertIn("free_tier_verifications", self.normalized)
        self.assertIn("pg_advisory_xact_lock(%s, hashtext(%s))", self.normalized)
        self.assertIn("latest provider/model free-tier verification is absent, non-free, or expired", self.normalized)


if __name__ == "__main__":
    unittest.main()
