import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

from orchestrator.approvals import SQLiteApprovalLedger
from orchestrator.provider_usage import SQLiteProviderUsageLedger
from orchestrator.free_tier_registry import SQLiteFreeTierRegistry
from orchestrator.quota_ledger import DailyUsageLedger
from orchestrator.storage import SQLiteRunStore
from orchestrator.fenced_run_store import SQLiteFencedRunStoreAdapter
from orchestrator.task_queue import QueueError, SQLiteTaskQueue
from orchestrator.token_quota import DailyTokenBudgetExceeded, DailyTokenUsageLedger, TokenUsageUnavailable
from orchestrator.storage_interfaces import (
    ApprovalStore, ProviderRequestJournal, RequestQuotaStore, RunStore,
    TaskQueueStore, FencedTaskQueueStore, TokenBudgetStore, FreeTierRegistry, ProviderUsageStore, SQLiteLeaseFencedRunStore, FencedRunStore,
)
from orchestrator.postgresql_approvals import PostgreSQLApprovalLedger
from orchestrator.postgresql_fenced_run_store import PostgreSQLFencedRunStore
from orchestrator.postgresql_free_tier_registry import PostgreSQLFreeTierRegistry
from orchestrator.postgresql_provider_usage import PostgreSQLProviderUsageLedger
from orchestrator.postgresql_quota_ledger import PostgreSQLDailyUsageLedger
from orchestrator.postgresql_task_queue import PostgreSQLTaskQueue
from orchestrator.postgresql_token_quota import PostgreSQLDailyTokenUsageLedger
from storage_contracts import (assert_fenced_queue_contract, assert_request_quota_contract, assert_token_budget_contract, assert_fenced_run_store_contract)


class SQLiteStorageProtocolTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.db = Path(self.temp.name) / "shared.sqlite"

    def tearDown(self):
        self.temp.cleanup()

    def test_postgresql_adapters_implement_portable_storage_contracts(self):
        # Structural checks require no live server and complement real-server
        # behavioral integration tests in the dedicated PostgreSQL CI job.
        connect = lambda: None
        queue = PostgreSQLTaskQueue(connect)
        run_store = PostgreSQLFencedRunStore(connect)
        approvals = PostgreSQLApprovalLedger(connect)
        requests = PostgreSQLDailyUsageLedger(connect)
        tokens = PostgreSQLDailyTokenUsageLedger(connect)
        provider_usage = PostgreSQLProviderUsageLedger(connect)
        free_tier = PostgreSQLFreeTierRegistry(connect)

        self.assertIsInstance(queue, FencedTaskQueueStore)
        self.assertIsInstance(run_store, FencedRunStore)
        self.assertIsInstance(approvals, ApprovalStore)
        self.assertIsInstance(requests, RequestQuotaStore)
        self.assertIsInstance(tokens, TokenBudgetStore)
        self.assertIsInstance(provider_usage, ProviderRequestJournal)
        self.assertIsInstance(provider_usage, ProviderUsageStore)
        self.assertIsInstance(free_tier, FreeTierRegistry)

    def test_sqlite_run_store_implements_run_store_contract(self):
        with SQLiteRunStore(self.db) as store:
            self.assertIsInstance(store, RunStore)
            self.assertIsInstance(store, SQLiteLeaseFencedRunStore)


    def test_sqlite_fenced_run_adapter_implements_portable_contract(self):
        with SQLiteRunStore(self.db) as store:
            adapter = SQLiteFencedRunStoreAdapter(store, self.db)
            self.assertIsInstance(adapter, FencedRunStore)

    def test_shared_fenced_run_store_behavior_contract(self):
        now = datetime.now(timezone.utc)
        with SQLiteRunStore(self.db) as run_store, SQLiteTaskQueue(self.db) as queue:
            adapter = SQLiteFencedRunStoreAdapter(run_store, self.db)
            assert_fenced_run_store_contract(self, queue, adapter, now=now)

    def test_sqlite_fenced_run_adapter_rejects_split_database(self):
        other = Path(self.temp.name) / "other.sqlite"
        with SQLiteRunStore(self.db) as store:
            with self.assertRaises(ValueError):
                SQLiteFencedRunStoreAdapter(store, other)

    def test_sqlite_queue_implements_queue_contract(self):
        with SQLiteTaskQueue(self.db) as queue:
            self.assertIsInstance(queue, TaskQueueStore)

    def test_sqlite_queue_implements_fenced_claim_contract(self):
        with SQLiteTaskQueue(self.db) as queue:
            self.assertIsInstance(queue, FencedTaskQueueStore)


    def test_fenced_queue_contract_preserves_and_advances_generations(self):
        now = datetime(2026, 12, 20, 12, 0, tzinfo=timezone.utc)
        task = {
            "task": "Implement a bounded feature",
            "project": "AI Developer",
            "allowed_paths": ["orchestrator/feature.py", "tests/test_feature.py"],
        }
        with SQLiteTaskQueue(self.db) as queue:
            self.assertIsInstance(queue, FencedTaskQueueStore)
            queue.enqueue("portable-fence", task, now=now)
            first = queue.claim_next_fenced(
                "worker-a", lease_seconds=30, now=now,
            )
            self.assertIsNotNone(first)
            self.assertEqual(first.lease_generation, 1)
            renewed = queue.renew_claim(
                first, lease_seconds=30, now=now + timedelta(seconds=10),
            )
            self.assertEqual(renewed.lease_generation, first.lease_generation)
            second = queue.claim_next_fenced(
                "worker-b", lease_seconds=30, now=now + timedelta(seconds=41),
            )
            self.assertIsNotNone(second)
            self.assertGreater(second.lease_generation, renewed.lease_generation)
            with self.assertRaises(QueueError):
                queue.complete_claim(renewed, now=now + timedelta(seconds=42))
            self.assertEqual(
                queue.complete_claim(second, now=now + timedelta(seconds=43)).status.value,
                "completed",
            )


    def test_shared_fenced_queue_behavior_contract(self):
        now = datetime(2026, 12, 20, 12, 0, tzinfo=timezone.utc)
        with SQLiteTaskQueue(self.db) as queue:
            assert_fenced_queue_contract(self, queue, now=now)

    def test_sqlite_approval_ledger_implements_approval_contract(self):
        with SQLiteApprovalLedger(self.db) as ledger:
            self.assertIsInstance(ledger, ApprovalStore)

    def test_sqlite_request_quota_implements_request_quota_contract(self):
        with DailyUsageLedger(self.db) as ledger:
            self.assertIsInstance(ledger, RequestQuotaStore)
    def test_shared_request_quota_behavior_contract(self):
        now = datetime(2026, 12, 20, 12, 0, tzinfo=timezone.utc)
        with DailyUsageLedger(self.db) as ledger:
            assert_request_quota_contract(self, ledger, now=now)

    def test_sqlite_token_ledger_implements_token_budget_contract(self):
        with DailyTokenUsageLedger(self.db) as ledger:
            self.assertIsInstance(ledger, TokenBudgetStore)

    def test_shared_token_budget_behavior_contract(self):
        now = datetime(2026, 12, 20, 12, 0, tzinfo=timezone.utc)
        with DailyTokenUsageLedger(self.db) as ledger:
            assert_token_budget_contract(self, ledger, now=now)

    def test_sqlite_provider_journal_implements_request_journal_contract(self):
        with SQLiteProviderUsageLedger(self.db) as ledger:
            self.assertIsInstance(ledger, ProviderRequestJournal)

    def test_sqlite_free_tier_registry_implements_free_tier_contract(self):
        with SQLiteFreeTierRegistry(self.db) as registry:
            self.assertIsInstance(registry, FreeTierRegistry)

    def test_sqlite_provider_usage_implements_telemetry_contract(self):
        with SQLiteProviderUsageLedger(self.db) as ledger:
            self.assertIsInstance(ledger, ProviderUsageStore)


if __name__ == "__main__":
    unittest.main()
