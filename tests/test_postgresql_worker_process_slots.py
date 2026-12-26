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


    def test_ambiguous_reserve_commit_fails_closed_without_returning_a_slot(self):
        from datetime import datetime, timezone
        from uuid import uuid4

        class Cursor:
            rowcount = 1

            def __init__(self):
                self.fetchone_values = iter((None, (0,), (uuid4(), 1, datetime.now(timezone.utc))))

            def execute(self, *_args):
                pass

            def fetchall(self):
                return []

            def fetchone(self):
                return next(self.fetchone_values)

            def close(self):
                pass

        cursor = Cursor()
        connection = Mock(autocommit=False)
        connection.cursor.return_value = cursor
        connection.commit.side_effect = OSError("connection lost after server commit")
        registry = PostgreSQLWorkerProcessSlotRegistry(Mock(return_value=connection))

        with self.assertRaisesRegex(PostgreSQLWorkerSlotError, "reservation failed: OSError"):
            registry.reserve("fleet", "worker-a", capacity=1, lease_seconds=30)

        connection.rollback.assert_called_once()
        connection.close.assert_called_once()

    def test_ambiguous_renew_and_release_commits_are_errors_not_success(self):
        from uuid import uuid4

        for operation in ("renew", "release"):
            with self.subTest(operation=operation):
                cursor = Mock(rowcount=1)
                connection = Mock(autocommit=False)
                connection.cursor.return_value = cursor
                connection.commit.side_effect = OSError("connection lost after server commit")
                registry = PostgreSQLWorkerProcessSlotRegistry(
                    Mock(return_value=connection)
                )

                with self.assertRaisesRegex(PostgreSQLWorkerSlotError, "update failed: OSError"):
                    if operation == "renew":
                        registry.renew(uuid4(), 1, lease_seconds=30)
                    else:
                        registry.release(uuid4(), 1)

                connection.rollback.assert_called_once()
                connection.close.assert_called_once()


if __name__ == "__main__":
    unittest.main()
