import unittest

from orchestrator.execution_recovery_journal import RecoveryJournalError
from orchestrator.postgresql_docker_recovery_journal import (
    PostgreSQLDockerRecoveryJournal,
)


class PostgreSQLDockerRecoveryJournalUnitTests(unittest.TestCase):
    def test_connection_factory_failure_does_not_expose_credentials_or_chain(self):
        secret_dsn = "postgresql://worker:private-password@db.example.test/recovery"

        def fail_connection():
            raise RuntimeError(secret_dsn)

        journal = PostgreSQLDockerRecoveryJournal(fail_connection)
        with self.assertRaises(RecoveryJournalError) as raised:
            journal.claim("safe-execution", "a" * 64, "worker-a")

        self.assertIn("RuntimeError", str(raised.exception))
        self.assertNotIn("private-password", str(raised.exception))
        self.assertNotIn(secret_dsn, str(raised.exception))
        self.assertIsNone(raised.exception.__cause__)

    def test_invalid_lease_duration_fails_before_opening_connection(self):
        def forbidden_connection():
            raise AssertionError("connection must not be opened")

        journal = PostgreSQLDockerRecoveryJournal(forbidden_connection)
        for lease_seconds in (True, 0, 29, 3601, 1.5):
            with self.subTest(lease_seconds=lease_seconds):
                with self.assertRaises(RecoveryJournalError):
                    journal.claim(
                        "safe-execution", "b" * 64, "worker-a",
                        lease_seconds=lease_seconds,
                    )


if __name__ == "__main__":
    unittest.main()
