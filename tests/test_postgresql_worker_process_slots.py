import unittest
from unittest.mock import Mock

from orchestrator.postgresql_worker_process_slots import (
    PostgreSQLWorkerProcessSlotRegistry,
    PostgreSQLWorkerSlotError,
)


class PostgreSQLWorkerProcessSlotValidationTests(unittest.TestCase):
    def test_invalid_reservation_inputs_fail_before_opening_connection(self):
        factory = Mock(side_effect=AssertionError("connection must not be opened"))
        registry = PostgreSQLWorkerProcessSlotRegistry(factory)
        invalid_calls = (
            lambda: registry.reserve("", "worker-a", capacity=1, lease_seconds=30),
            lambda: registry.reserve("fleet", "worker/a", capacity=1, lease_seconds=30),
            lambda: registry.reserve("fleet", "worker-a", capacity=True, lease_seconds=30),
            lambda: registry.reserve("fleet", "worker-a", capacity=0, lease_seconds=30),
            lambda: registry.reserve("fleet", "worker-a", capacity=1, lease_seconds=4),
            lambda: registry.reserve("fleet", "worker-a", capacity=1, lease_seconds=901),
        )
        for operation in invalid_calls:
            with self.subTest(operation=operation):
                with self.assertRaises(ValueError):
                    operation()
        factory.assert_not_called()

    def test_missing_connection_factory_is_rejected(self):
        with self.assertRaises(ValueError):
            PostgreSQLWorkerProcessSlotRegistry(None)

    def test_database_error_text_is_not_exposed(self):
        factory = Mock(side_effect=RuntimeError("postgres://private-password"))
        registry = PostgreSQLWorkerProcessSlotRegistry(factory)
        with self.assertRaises(PostgreSQLWorkerSlotError) as raised:
            registry.reserve("fleet", "worker-a", capacity=1, lease_seconds=30)
        self.assertIn("RuntimeError", str(raised.exception))
        self.assertNotIn("private-password", str(raised.exception))


if __name__ == "__main__":
    unittest.main()
