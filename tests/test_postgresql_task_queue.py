import json
import unittest
from datetime import datetime, timezone

from orchestrator.postgresql_task_queue import PostgreSQLTaskQueue
from orchestrator.storage_interfaces import FencedTaskQueueStore
from orchestrator.task_queue import LeaseClaim, QueueError


STAMP = datetime(2026, 12, 20, 12, 0, tzinfo=timezone.utc)
SPEC = json.dumps({
    "task": "Implement a bounded feature",
    "project": "AI Developer",
    "allowed_paths": ["orchestrator/feature.py"],
    "required_capabilities": [],
    "required_roles": [],
    "priority": 5,
}, sort_keys=True, separators=(",", ":"))


class FakeCursor:
    def __init__(self, connection):
        self.connection = connection
        self.rowcount = -1
        self.one = None
        self.many = []

    def execute(self, sql, params=()):
        self.connection.statements.append((" ".join(sql.split()), params))
        normalized = " ".join(sql.lower().split())
        if normalized.startswith("select task_id,spec_json,status"):
            if "for update skip locked" in normalized:
                self.one = (
                    "task-1", SPEC, "pending", STAMP, STAMP, None, None,
                    0, 0, None,
                )
            else:
                self.one = self.connection.claim_row
        elif normalized.startswith("update queued_tasks"):
            self.rowcount = 1
        else:
            self.rowcount = 1

    def fetchone(self):
        return self.one

    def fetchall(self):
        return self.many

    def close(self):
        pass


class FakeConnection:
    def __init__(self, claim_row=None):
        self.claim_row = claim_row
        self.statements = []
        self.commits = 0
        self.rollbacks = 0
        self.closed = False

    def cursor(self):
        return FakeCursor(self)

    def commit(self):
        self.commits += 1

    def rollback(self):
        self.rollbacks += 1

    def close(self):
        self.closed = True


class PostgreSQLTaskQueueContractTests(unittest.TestCase):
    def test_autocommit_connection_is_rejected_before_queue_sql(self):
        class AutocommitConnection(FakeConnection):
            autocommit = True

            def __init__(self):
                super().__init__()
                self.cursor_calls = 0

            def cursor(self):
                self.cursor_calls += 1
                return super().cursor()

        connection = AutocommitConnection()
        queue = PostgreSQLTaskQueue(lambda: connection)

        with self.assertRaisesRegex(QueueError, "autocommit disabled"):
            queue.enqueue("task-1", json.loads(SPEC), now=STAMP)

        self.assertEqual(connection.cursor_calls, 0)
        self.assertEqual(connection.statements, [])
        self.assertEqual(connection.rollbacks, 0)
        self.assertTrue(connection.closed)

    def test_adapter_implements_portable_fenced_queue_protocol(self):
        connection = FakeConnection()
        queue = PostgreSQLTaskQueue(lambda: connection)
        self.assertIsInstance(queue, FencedTaskQueueStore)

    def test_enqueue_returns_inserted_task_using_same_transaction_connection(self):
        row = (
            "task-1", SPEC, "pending", STAMP, STAMP, None, None,
            0, 0, None,
        )
        connection = FakeConnection(claim_row=row)
        connections = []

        def connect():
            connections.append(True)
            return connection

        queue = PostgreSQLTaskQueue(connect)
        queued = queue.enqueue("task-1", json.loads(SPEC), now=STAMP)

        self.assertEqual(len(connections), 1)
        self.assertEqual(queued.task_id, "task-1")
        self.assertEqual(queued.status.value, "pending")
        self.assertEqual(queued.spec.task, json.loads(SPEC)["task"])
        statements = [statement.lower() for statement, _ in connection.statements]
        self.assertTrue(any("insert into queue_events" in item for item in statements))
        self.assertTrue(any(item.startswith("select task_id,spec_json,status") for item in statements))
        self.assertEqual(connection.commits, 1)
        self.assertEqual(connection.rollbacks, 0)
        self.assertTrue(connection.closed)

    def test_claim_uses_skip_locked_and_increments_generation_atomically(self):
        connection = FakeConnection()
        queue = PostgreSQLTaskQueue(lambda: connection)
        claim = queue.claim_next_fenced("worker-a", lease_seconds=60, now=STAMP)
        self.assertEqual(claim, LeaseClaim(
            "task-1", "worker-a", 1,
            "2026-12-20T12:01:00+00:00",
        ))
        sql = [statement.lower() for statement, _ in connection.statements]
        claim_sql = next(statement for statement in sql if "for update skip locked" in statement)
        self.assertIn("order by", claim_sql)
        self.assertIn("limit 1 for update skip locked", claim_sql)
        self.assertIn("required_capabilities", claim_sql)
        self.assertIn("required_roles", claim_sql)
        self.assertIn("lease_generation=lease_generation+1", " ".join(sql))
        self.assertIn("queue_events", " ".join(sql))
        self.assertEqual(connection.commits, 1)
        self.assertEqual(connection.rollbacks, 0)
        self.assertTrue(connection.closed)

    def test_claim_rejects_bad_worker_and_invalid_lease_before_connecting(self):
        calls = []
        queue = PostgreSQLTaskQueue(lambda: calls.append(True))
        with self.assertRaises(QueueError):
            queue.claim_next_fenced("", now=STAMP)
        with self.assertRaises(QueueError):
            queue.claim_next_fenced("worker-a", lease_seconds=1, now=STAMP)
        self.assertEqual(calls, [])

    def test_renewal_preserves_generation_and_uses_row_lock(self):
        row = (
            "task-1", SPEC, "claimed", STAMP, STAMP, "worker-a",
            datetime(2026, 12, 20, 12, 5, tzinfo=timezone.utc),
            1, 7, None,
        )
        connection = FakeConnection(claim_row=row)
        queue = PostgreSQLTaskQueue(lambda: connection)
        claim = LeaseClaim("task-1", "worker-a", 7, "2026-12-20T12:05:00+00:00")
        renewed = queue.renew_claim(claim, lease_seconds=90, now=STAMP)
        self.assertEqual(renewed.lease_generation, 7)
        sql = " ".join(statement.lower() for statement, _ in connection.statements)
        self.assertIn("for update", sql)
        self.assertIn("lease_generation=%s", sql)
        self.assertEqual(connection.commits, 1)

    def test_expired_claim_is_rejected_and_transaction_rolled_back(self):
        expired = datetime(2026, 12, 20, 11, 59, tzinfo=timezone.utc)
        row = (
            "task-1", SPEC, "claimed", STAMP, STAMP, "worker-a",
            expired, 1, 7, None,
        )
        connection = FakeConnection(claim_row=row)
        queue = PostgreSQLTaskQueue(lambda: connection)
        claim = LeaseClaim("task-1", "worker-a", 7, expired.isoformat())
        with self.assertRaises(QueueError):
            queue.renew_claim(claim, now=STAMP)
        self.assertEqual(connection.commits, 0)
        self.assertEqual(connection.rollbacks, 1)
        self.assertTrue(connection.closed)


if __name__ == "__main__":
    unittest.main()
