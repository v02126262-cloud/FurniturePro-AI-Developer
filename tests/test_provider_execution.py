import threading
import time
import unittest

from orchestrator.provider_execution import (
    ProviderExecutionCancelled, ProviderExecutionContext,
)


class ProviderExecutionContextTests(unittest.TestCase):
    def test_remaining_time_and_transport_timeouts_are_bounded(self):
        context = ProviderExecutionContext.start(2.0)
        connect, read = context.transport_timeout(connect_cap=0.25)
        self.assertLessEqual(connect, 0.25)
        self.assertLessEqual(read, 2.0)
        self.assertGreater(context.remaining_seconds(), 0)

    def test_caller_cancellation_is_observed(self):
        cancelled = threading.Event()
        context = ProviderExecutionContext.start(10.0, cancelled)
        context.raise_if_cancelled()
        cancelled.set()
        with self.assertRaises(ProviderExecutionCancelled):
            context.raise_if_cancelled()

    def test_cancellation_only_context_has_no_deadline(self):
        cancelled = threading.Event()
        context = ProviderExecutionContext.start(None, cancelled)
        self.assertEqual(context.remaining_seconds(), float("inf"))
        connect, read = context.transport_timeout(connect_cap=0.5)
        self.assertEqual(connect, 0.5)
        self.assertEqual(read, float("inf"))
        context.raise_if_cancelled()
        cancelled.set()
        with self.assertRaises(ProviderExecutionCancelled):
            context.raise_if_cancelled()

    def test_rejects_context_without_deadline_or_cancellation(self):
        with self.assertRaises(ValueError):
            ProviderExecutionContext.start(None)

    def test_expired_deadline_is_observed(self):
        context = ProviderExecutionContext.start(0.01)
        time.sleep(0.02)
        with self.assertRaises(ProviderExecutionCancelled):
            context.raise_if_cancelled()

    def test_rejects_invalid_timeouts_and_cancellation_objects(self):
        for value in (True, 0, -1, 86401, "5"):
            with self.subTest(value=value), self.assertRaises(ValueError):
                ProviderExecutionContext.start(value)
        with self.assertRaises(ValueError):
            ProviderExecutionContext.start(1, object())


if __name__ == "__main__":
    unittest.main()
