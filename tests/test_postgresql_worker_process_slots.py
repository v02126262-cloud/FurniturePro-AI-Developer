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

    def test_invalid_operation_timeout_settings_are_rejected_before_connecting(self):
        factory = Mock(side_effect=AssertionError("connection must not be opened"))
        invalid_settings = (
            {"lock_timeout_ms": 0},
            {"lock_timeout_ms": True},
            {"statement_timeout_ms": 120001},
            {"lock_timeout_ms": 5001, "statement_timeout_ms": 5000},
        )
        for settings in invalid_settings:
            with self.subTest(settings=settings):
                with self.assertRaises(ValueError):
                    PostgreSQLWorkerProcessSlotRegistry(factory, **settings)
        factory.assert_not_called()

    def test_operation_timeouts_are_transaction_local_and_parameterized(self):
        cursor = Mock()
        registry = PostgreSQLWorkerProcessSlotRegistry(
            Mock(), lock_timeout_ms=125, statement_timeout_ms=750,
        )
        registry._configure_operation_timeouts(cursor)
        cursor.execute.assert_called_once_with(
            "SELECT set_config('lock_timeout', %s, true), "
            "set_config('statement_timeout', %s, true)",
            ("125ms", "750ms"),
        )

    def test_database_error_text_is_not_exposed(self):
        factory = Mock(side_effect=RuntimeError("postgres://private-password"))
        registry = PostgreSQLWorkerProcessSlotRegistry(factory)
        with self.assertRaises(PostgreSQLWorkerSlotError) as raised:
            registry.reserve("fleet", "worker-a", capacity=1, lease_seconds=30)
        self.assertIn("RuntimeError", str(raised.exception))
        self.assertNotIn("private-password", str(raised.exception))


if __name__ == "__main__":
    unittest.main()
