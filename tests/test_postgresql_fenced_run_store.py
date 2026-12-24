import json
from dataclasses import replace
import unittest
from datetime import datetime, timezone

from orchestrator.agents import Phase, Role
from orchestrator.dispatcher import advance_run, create_run, record_role_outputs
from orchestrator.postgresql_fenced_run_store import PostgreSQLFencedRunStore
from orchestrator.storage_interfaces import FencedRunStore
from orchestrator.task_contract import TaskSpec
from orchestrator.task_queue import LeaseClaim
from orchestrator.storage import RunStoreError, _artifact_data, _assignments_data, _spec_data, _workflow_data


STAMP = datetime(2026, 12, 20, 12, 0, tzinfo=timezone.utc)


def make_run():
    run = create_run(
        TaskSpec(
            "Build safe storage", "Demo", ("src/storage.py",),
            required_capabilities=("postgresql",),
            required_roles=("technical_lead",), priority=17,
        ),
        "persist-001",
    )
    run = record_role_outputs(run, Role.COORDINATOR, {
        "task_record": "Task accepted",
        "status_report": "Ready for planning",
    })
    run = advance_run(run, Phase.PLANNING)
    return record_role_outputs(run, Role.TECHNICAL_LEAD, {
        "technical_plan": "Use transactional storage",
        "acceptance_criteria": "Round-trip and immutability tests pass",
    })


class FakeCursor:
    def __init__(self, connection):
        self.connection = connection
        self.last_sql = ""
        self.rowcount = 1

    def execute(self, sql, params=()):
        normalized = " ".join(sql.lower().split())
        self.last_sql = normalized
        self.connection.statements.append((normalized, params))

    def fetchone(self):
        if self.last_sql.startswith("select task_id,spec_json,workflow_json,assignments_json"):
            return self.connection.run_row
        if self.last_sql.startswith("select status,worker_id,lease_until"):
            return self.connection.queue_row
        if self.last_sql.startswith("select lease_until > clock_timestamp()"):
            return (self.connection.lease_live,)
        if self.last_sql.startswith("select spec_json,assignments_json"):
            return self.connection.existing_run
        return None

    def fetchall(self):
        if self.last_sql.startswith("select artifact_id,task_id,role,kind,content,phase"):
            return self.connection.artifacts
        return []

    def close(self):
        pass


class FakeConnection:
    def __init__(self, queue_row):
        self.queue_row = queue_row
        self.existing_run = None
        self.artifacts = []
        self.run_row = None
        self.lease_live = True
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


class PostgreSQLFencedRunStoreTests(unittest.TestCase):
    def _connection(self, *, generation=4, worker="worker-a", lease=None):
        expiry = lease or datetime(2026, 12, 20, 12, 5, tzinfo=timezone.utc)
        return FakeConnection(("claimed", worker, expiry, generation))

    def test_autocommit_connection_is_rejected_before_run_sql(self):
        class AutocommitConnection(FakeConnection):
            autocommit = True

            def __init__(self):
                super().__init__(("claimed", "worker-a", STAMP, 4))
                self.cursor_calls = 0

            def cursor(self):
                self.cursor_calls += 1
                return super().cursor()

        connection = AutocommitConnection()
        adapter = PostgreSQLFencedRunStore(lambda: connection)
        run = make_run()
        claim = LeaseClaim(run.task_id, "worker-a", 4, "2026-12-20T12:05:00+00:00")

        with self.assertRaisesRegex(RunStoreError, "autocommit disabled"):
            adapter.save_if_claim_owned(run, claim, now=STAMP)

        self.assertEqual(connection.cursor_calls, 0)
        self.assertEqual(connection.statements, [])
        self.assertTrue(connection.closed)

    def test_lost_connection_during_validation_is_closed_and_next_call_reconnects(self):
        class DisconnectedConnection(FakeConnection):
            @property
            def autocommit(self):
                raise RuntimeError("socket is already closed")

        disconnected = DisconnectedConnection(
            ("claimed", "worker-a", STAMP, 4)
        )
        recovered = self._connection()
        connections = iter((disconnected, recovered))
        adapter = PostgreSQLFencedRunStore(lambda: next(connections))

        with self.assertRaisesRegex(RunStoreError, "validate PostgreSQL run-store connection"):
            adapter.load("missing-task")

        self.assertTrue(disconnected.closed)
        self.assertEqual(disconnected.statements, [])

        self.assertIsNone(adapter.load("missing-task"))
        self.assertTrue(recovered.closed)

    def test_adapter_implements_portable_fenced_run_contract(self):
        connection = self._connection()
        adapter = PostgreSQLFencedRunStore(lambda: connection)
        self.assertIsInstance(adapter, FencedRunStore)

    def test_load_uses_one_read_only_repeatable_read_snapshot(self):
        connection = self._connection()
        adapter = PostgreSQLFencedRunStore(lambda: connection)

        self.assertIsNone(adapter.load("missing-task"))

        statements = [statement for statement, _ in connection.statements]
        self.assertEqual(
            statements[0],
            "set transaction isolation level repeatable read, read only",
        )
        self.assertTrue(statements[1].startswith("select task_id,spec_json"))
        self.assertEqual(connection.commits, 1)
        self.assertEqual(connection.rollbacks, 0)
        self.assertTrue(connection.closed)

    def test_load_restores_full_task_specification_and_artifact_snapshot(self):
        run = make_run()
        connection = self._connection()
        connection.run_row = (
            run.task_id,
            json.dumps(_spec_data(run.spec), sort_keys=True, separators=(',', ':')),
            json.dumps(_workflow_data(run.workflow), sort_keys=True, separators=(',', ':')),
            json.dumps(_assignments_data(run.assignments), sort_keys=True, separators=(',', ':')),
        )
        connection.artifacts = [
            tuple(data[key] for key in ('artifact_id', 'task_id', 'role', 'kind', 'content', 'phase'))
            for data in (_artifact_data(item) for item in run.artifacts)
        ]
        restored = PostgreSQLFencedRunStore(lambda: connection).load(run.task_id)
        self.assertEqual(restored, run)
        self.assertEqual(restored.spec.required_capabilities, ('postgresql',))
        self.assertEqual(restored.spec.required_roles, ('technical_lead',))
        self.assertEqual(restored.spec.priority, 17)
        self.assertEqual(connection.commits, 1)
        self.assertEqual(connection.rollbacks, 0)
        self.assertTrue(connection.closed)

    def test_load_rejects_incomplete_persisted_role_output_set(self):
        run = make_run()
        connection = self._connection()
        connection.run_row = (
            run.task_id,
            json.dumps(_spec_data(run.spec), sort_keys=True, separators=(',', ':')),
            json.dumps(_workflow_data(run.workflow), sort_keys=True, separators=(',', ':')),
            json.dumps(_assignments_data(run.assignments), sort_keys=True, separators=(',', ':')),
        )
        connection.artifacts = [
            tuple(data[key] for key in ('artifact_id', 'task_id', 'role', 'kind', 'content', 'phase'))
            for data in (_artifact_data(item) for item in run.artifacts[:-1])
        ]
        with self.assertRaisesRegex(RunStoreError, 'Could not load PostgreSQL task run'):
            PostgreSQLFencedRunStore(lambda: connection).load(run.task_id)
        self.assertEqual(connection.commits, 0)
        self.assertEqual(connection.rollbacks, 1)
        self.assertTrue(connection.closed)

    def test_save_accepts_legacy_task_spec_with_omitted_default_fields(self):
        current = make_run()
        legacy_spec = TaskSpec(current.spec.task, current.spec.project, current.spec.allowed_paths)
        legacy_run = replace(current, spec=legacy_spec)
        connection = self._connection()
        legacy_json = json.dumps({
            'task': legacy_spec.task,
            'project': legacy_spec.project,
            'allowed_paths': list(legacy_spec.allowed_paths),
        }, sort_keys=True, separators=(',', ':'))
        connection.existing_run = (
            legacy_json,
            json.dumps(_assignments_data(legacy_run.assignments), sort_keys=True, separators=(',', ':')),
        )
        claim = LeaseClaim(legacy_run.task_id, 'worker-a', 4, '2026-12-20T12:05:00+00:00')
        PostgreSQLFencedRunStore(lambda: connection).save_if_claim_owned(legacy_run, claim, now=STAMP)
        statements = [statement for statement, _ in connection.statements]
        self.assertFalse(any(statement.startswith('insert into task_runs') for statement in statements))
        self.assertTrue(any(statement.startswith('update task_runs') for statement in statements))
        self.assertEqual(connection.commits, 1)
        self.assertEqual(connection.rollbacks, 0)

    def test_load_rolls_back_snapshot_when_row_decoding_fails(self):
        connection = self._connection()
        connection.run_row = ("task-1", "{", "{}", "[]")
        adapter = PostgreSQLFencedRunStore(lambda: connection)

        with self.assertRaisesRegex(RunStoreError, "Could not load PostgreSQL task run"):
            adapter.load("task-1")

        self.assertEqual(connection.commits, 0)
        self.assertEqual(connection.rollbacks, 1)
        self.assertTrue(connection.closed)

    def test_default_lease_check_uses_database_clock_before_run_writes(self):
        connection = self._connection()
        adapter = PostgreSQLFencedRunStore(lambda: connection)
        run = make_run()
        claim = LeaseClaim(run.task_id, "worker-a", 4, "2026-12-20T12:05:00+00:00")

        adapter.save_if_claim_owned(run, claim)

        statements = [statement for statement, _ in connection.statements]
        first_clock_check = next(
            i for i, statement in enumerate(statements)
            if "lease_until > clock_timestamp()" in statement
        )
        first_run_write = next(
            i for i, statement in enumerate(statements)
            if statement.startswith("insert into task_runs")
        )
        last_clock_check = max(
            i for i, statement in enumerate(statements)
            if "lease_until > clock_timestamp()" in statement
        )
        self.assertLess(first_clock_check, first_run_write)
        self.assertGreater(last_clock_check, first_run_write)
        self.assertEqual(connection.commits, 1)
        self.assertEqual(connection.rollbacks, 0)

    def test_exact_generation_check_and_run_artifacts_share_one_transaction(self):
        connection = self._connection()
        adapter = PostgreSQLFencedRunStore(lambda: connection)
        run = make_run()
        claim = LeaseClaim(run.task_id, "worker-a", 4, "2026-12-20T12:05:00+00:00")
        adapter.save_if_claim_owned(run, claim, now=STAMP)
        sql = [statement for statement, _ in connection.statements]
        self.assertIn("for update", sql[0])
        self.assertTrue(any(x.startswith("insert into task_runs") for x in sql))
        self.assertEqual(
            sum(x.startswith("insert into artifacts") for x in sql),
            len(run.artifacts),
        )
        self.assertTrue(any("lease_until > clock_timestamp()" in sql for sql, _ in connection.statements))
        artifact_reads = [
            sql.lower() for sql, _ in connection.statements
            if "from artifacts" in sql.lower()
        ]
        self.assertTrue(artifact_reads)
        self.assertTrue(all("for update" not in sql for sql in artifact_reads))
        self.assertEqual(connection.commits, 1)
        self.assertEqual(connection.rollbacks, 0)
        self.assertTrue(connection.closed)

    def test_stale_generation_writes_nothing(self):
        connection = self._connection(generation=5)
        adapter = PostgreSQLFencedRunStore(lambda: connection)
        run = make_run()
        stale = LeaseClaim(run.task_id, "worker-a", 4, "2026-12-20T12:05:00+00:00")
        with self.assertRaises(RunStoreError):
            adapter.save_if_claim_owned(run, stale, now=STAMP)
        sql = " ".join(statement for statement, _ in connection.statements)
        self.assertNotIn("insert into task_runs", sql)
        self.assertNotIn("insert into artifacts", sql)
        self.assertEqual(connection.commits, 0)
        self.assertEqual(connection.rollbacks, 1)

    def test_expired_lease_writes_nothing(self):
        expired = datetime(2026, 12, 20, 11, 59, tzinfo=timezone.utc)
        connection = self._connection(lease=expired)
        adapter = PostgreSQLFencedRunStore(lambda: connection)
        run = make_run()
        claim = LeaseClaim(run.task_id, "worker-a", 4, expired.isoformat())
        with self.assertRaises(RunStoreError):
            adapter.save_if_claim_owned(run, claim, now=STAMP)
        self.assertFalse(any(
            statement.startswith("insert into task_runs")
            for statement, _ in connection.statements
        ))

    def test_lease_expiring_during_persistence_rolls_back_before_commit(self):
        connection = self._connection()
        connection.lease_live = False
        adapter = PostgreSQLFencedRunStore(lambda: connection)
        run = make_run()
        claim = LeaseClaim(run.task_id, "worker-a", 4, "2026-12-20T12:05:00+00:00")
        with self.assertRaises(RunStoreError):
            adapter.save_if_claim_owned(run, claim, now=STAMP)
        self.assertEqual(connection.commits, 0)
        self.assertEqual(connection.rollbacks, 1)

    def test_claim_task_id_must_match_run(self):
        connection = self._connection()
        adapter = PostgreSQLFencedRunStore(lambda: connection)
        run = make_run()
        claim = LeaseClaim("another-task", "worker-a", 4, "2026-12-20T12:05:00+00:00")
        with self.assertRaises(RunStoreError):
            adapter.save_if_claim_owned(run, claim, now=STAMP)
        self.assertEqual(connection.statements, [])


if __name__ == "__main__":
    unittest.main()
