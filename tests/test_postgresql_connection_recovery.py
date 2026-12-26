import unittest

from orchestrator.approvals import ApprovalError
from orchestrator.handoff_journal import HandoffJournalError
from orchestrator.postgresql_approvals import PostgreSQLApprovalLedger
from orchestrator.postgresql_fenced_run_store import PostgreSQLFencedRunStore
from orchestrator.postgresql_free_tier_registry import PostgreSQLFreeTierRegistry
from orchestrator.postgresql_handoff_journal import PostgreSQLHandoffJournal
from orchestrator.postgresql_provider_usage import PostgreSQLProviderUsageLedger
from orchestrator.postgresql_quota_ledger import PostgreSQLDailyUsageLedger
from orchestrator.postgresql_task_queue import PostgreSQLTaskQueue
from orchestrator.postgresql_token_quota import PostgreSQLDailyTokenUsageLedger
from orchestrator.provider_usage import ProviderUsageLedgerError
from orchestrator.storage import RunStoreError
from orchestrator.task_queue import QueueError


class FakeConnection:
    def __init__(self):
        self.closed = False

    def cursor(self):
        return object()

    def close(self):
        self.closed = True


class DisconnectedDuringValidation(FakeConnection):
    @property
    def autocommit(self):
        raise RuntimeError("database session has already disconnected")


class AutocommitConnection(FakeConnection):
    autocommit = True


class PostgreSQLConnectionRecoveryTests(unittest.TestCase):
    def adapter_factories(self):
        return (
            ("task queue", PostgreSQLTaskQueue, QueueError),
            ("fenced run store", PostgreSQLFencedRunStore, RunStoreError),
            ("approval ledger", PostgreSQLApprovalLedger, ApprovalError),
            ("daily request quota", PostgreSQLDailyUsageLedger, RuntimeError),
            ("daily token quota", PostgreSQLDailyTokenUsageLedger, RuntimeError),
            ("provider journal", PostgreSQLProviderUsageLedger, ProviderUsageLedgerError),
            ("free-tier registry", PostgreSQLFreeTierRegistry, RuntimeError),
            ("handoff journal", PostgreSQLHandoffJournal, HandoffJournalError),
        )

    def test_validation_disconnect_closes_session_and_next_call_reconnects(self):
        for name, adapter_class, error_type in self.adapter_factories():
            with self.subTest(adapter=name):
                disconnected = DisconnectedDuringValidation()
                recovered = FakeConnection()
                connections = iter((disconnected, recovered))
                adapter = adapter_class(lambda: next(connections))

                with self.assertRaisesRegex(error_type, "Could not validate PostgreSQL"):
                    adapter._connect()

                self.assertTrue(disconnected.closed)
                self.assertFalse(recovered.closed)
                self.assertIs(adapter._connect(), recovered)
                self.assertFalse(recovered.closed)
                recovered.close()

    def test_autocommit_is_rejected_and_session_is_closed_by_every_adapter(self):
        for name, adapter_class, error_type in self.adapter_factories():
            with self.subTest(adapter=name):
                connection = AutocommitConnection()
                adapter = adapter_class(lambda: connection)

                with self.assertRaisesRegex(error_type, "autocommit disabled"):
                    adapter._connect()

                self.assertTrue(connection.closed)


if __name__ == "__main__":
    unittest.main()
