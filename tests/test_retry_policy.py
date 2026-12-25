import unittest
from datetime import datetime, timezone

from orchestrator.retry_policy import RetryPolicy, decide_retry


class RetryPolicyTests(unittest.TestCase):
    def setUp(self):
        self.now = datetime(2026, 12, 19, 12, 0, tzinfo=timezone.utc)

    def test_transient_failure_gets_bounded_deterministic_backoff(self):
        first = decide_retry("task-a", attempts=1, failure_class="timeout", now=self.now)
        second = decide_retry("task-a", attempts=1, failure_class="timeout", now=self.now)
        self.assertEqual(first, second)
        self.assertEqual(first.action, "retry_recommended")
        self.assertGreaterEqual(first.delay_seconds, 1)
        self.assertLessEqual(first.delay_seconds, 900)
        self.assertIsNotNone(first.next_attempt_at)

    def test_backoff_grows_and_caps(self):
        policy = RetryPolicy(initial_delay_seconds=10, multiplier=2, max_delay_seconds=30, jitter_fraction=0)
        delays = [
            decide_retry("task-a", attempts=n, failure_class="worker_lost", now=self.now, policy=policy).delay_seconds
            for n in (1, 2, 3, 4)
        ]
        self.assertEqual(delays, [10, 20, 30, 30])

    def test_manual_failures_never_recommend_retry(self):
        for failure in ("validation", "security", "approval_rejected", "budget_exhausted", "unknown"):
            result = decide_retry("task-a", attempts=1, failure_class=failure, now=self.now)
            self.assertEqual(result.action, "manual_review")
            self.assertFalse(result.retryable)
            self.assertIsNone(result.next_attempt_at)

    def test_attempt_limit_is_enforced(self):
        result = decide_retry("task-a", attempts=5, failure_class="timeout", now=self.now)
        self.assertEqual(result.action, "exhausted")
        self.assertIsNone(result.delay_seconds)

    def test_rejects_invalid_identifiers_counters_time_and_failure_classes(self):
        cases = [
            lambda: decide_retry("../bad", attempts=0, failure_class="timeout", now=self.now),
            lambda: decide_retry("task-a", attempts=True, failure_class="timeout", now=self.now),
            lambda: decide_retry("task-a", attempts=0, failure_class="mystery", now=self.now),
            lambda: decide_retry("task-a", attempts=0, failure_class="timeout", now=datetime(2026, 12, 19)),
        ]
        for call in cases:
            with self.assertRaises(ValueError):
                call()

    def test_retry_policy_rejects_unbounded_or_non_finite_settings(self):
        for kwargs in (
            {"max_attempts": 0}, {"max_attempts": 1000},
            {"multiplier": float("inf")}, {"jitter_fraction": 0.9},
            {"max_delay_seconds": 0},
        ):
            with self.assertRaises(ValueError):
                RetryPolicy(**kwargs)


if __name__ == "__main__":
    unittest.main()
