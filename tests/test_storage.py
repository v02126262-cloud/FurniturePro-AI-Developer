from dataclasses import replace
import json
import sqlite3
import tempfile
from datetime import datetime, timedelta, timezone
import unittest
from pathlib import Path
from unittest.mock import patch

from orchestrator.agents import Phase, Role
from orchestrator.dispatcher import advance_run, create_run, record_role_outputs
from orchestrator.storage import RunStoreError, SQLiteRunStore
from orchestrator.task_contract import TaskSpec
from orchestrator.task_queue import SQLiteTaskQueue


def make_run():
    spec = TaskSpec("Build safe storage", "Demo", ("src/storage.py",))
    run = create_run(spec, "persist-001")
    run = record_role_outputs(run, Role.COORDINATOR, {
        "task_record": "Task accepted", "status_report": "Ready for planning",
    })
    run = advance_run(run, Phase.PLANNING)
    run = record_role_outputs(run, Role.TECHNICAL_LEAD, {
        "technical_plan": "Use transactional storage",
        "acceptance_criteria": "Round-trip and immutability tests pass",
    })
    return run


class SQLiteRunStoreTests(unittest.TestCase):
    def test_round_trip_persists_run_and_artifacts(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "runs.sqlite3"
            run = make_run()
            with SQLiteRunStore(path) as store:
                store.save(run)
            with SQLiteRunStore(path) as store:
                restored = store.load("persist-001")
            self.assertEqual(restored, run)

    def test_fenced_save_is_atomic_and_rejects_reclaimed_worker(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "shared.sqlite3"
            run = make_run()
            now = datetime.now(timezone.utc)
            with SQLiteTaskQueue(path) as queue, SQLiteRunStore(path) as store:
                queue.enqueue(run.task_id, {
                    "task": run.spec.task,
                    "project": run.spec.project,
                    "allowed_paths": list(run.spec.allowed_paths),
                }, now=now)
                queue.claim_next("worker-a", lease_seconds=30, now=now)
                store.save_if_lease_owned(run, path, "worker-a", now=now)
                self.assertEqual(store.load(run.task_id), run)
                queue.claim_next("worker-b", now=now + timedelta(seconds=31))
                with self.assertRaises(RunStoreError):
                    store.save_if_lease_owned(
                        run, path, "worker-a", now=now + timedelta(seconds=32)
                    )
                self.assertEqual(store.load(run.task_id), run)

    def test_fenced_save_rejects_stale_generation_with_reused_worker_id(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "shared.sqlite3"
            run = make_run(); now = datetime.now(timezone.utc)
            with SQLiteTaskQueue(path) as queue, SQLiteRunStore(path) as store:
                queue.enqueue(run.task_id, {"task":run.spec.task,"project":run.spec.project,"allowed_paths":list(run.spec.allowed_paths)}, now=now)
                stale = queue.claim_next_fenced("same-worker", lease_seconds=30, now=now)
                queue.claim_next("other-worker", lease_seconds=30, now=now + timedelta(seconds=31))
                current = queue.claim_next_fenced("same-worker", now=now + timedelta(seconds=62))
                store.save_if_claim_owned(run, path, current, now=now + timedelta(seconds=63))
                with self.assertRaises(RunStoreError):
                    store.save_if_claim_owned(run, path, stale, now=now + timedelta(seconds=63))

    def test_fenced_save_requires_same_database_file(self):
        with tempfile.TemporaryDirectory() as directory:
            run = make_run()
            with SQLiteRunStore(Path(directory) / "runs.sqlite3") as store:
                with self.assertRaises(RunStoreError):
                    store.save_if_lease_owned(
                        run, Path(directory) / "queue.sqlite3", "worker-a"
                    )

    def test_load_reads_run_and_artifacts_from_one_wal_snapshot(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "snapshot.sqlite3"
            run = make_run()
            with SQLiteRunStore(path) as store:
                store.save(run)
                with sqlite3.connect(path) as setup:
                    setup.execute("PRAGMA journal_mode = WAL")

                writer = sqlite3.connect(path, timeout=5)
                injected = {"done": False}

                def concurrent_writer(statement):
                    normalized = " ".join(statement.lower().split())
                    if injected["done"] or not normalized.startswith(
                        "select * from artifacts"
                    ):
                        return
                    injected["done"] = True
                    workflow_row = writer.execute(
                        "SELECT workflow_json FROM task_runs WHERE task_id=?",
                        (run.task_id,),
                    ).fetchone()
                    workflow_data = json.loads(workflow_row[0])
                    workflow_data["history"].append("concurrent-writer-commit")
                    writer.execute(
                        "UPDATE task_runs SET workflow_json=? WHERE task_id=?",
                        (json.dumps(workflow_data), run.task_id),
                    )
                    writer.execute(
                        "INSERT INTO artifacts "
                        "(artifact_id,task_id,role,kind,content,phase) "
                        "VALUES(?,?,?,?,?,?)",
                        (
                            "concurrent-artifact", run.task_id, Role.COORDINATOR.value,
                            "concurrent_marker", "committed after first read",
                            Phase.PLANNING.value,
                        ),
                    )
                    writer.commit()

                store._connection.set_trace_callback(concurrent_writer)
                try:
                    loaded = store.load(run.task_id)
                finally:
                    store._connection.set_trace_callback(None)
                    writer.close()

                self.assertTrue(injected["done"])
                self.assertEqual(loaded.workflow, run.workflow)
                self.assertEqual(loaded.artifacts, run.artifacts)

            with SQLiteRunStore(path) as reopened:
                latest = reopened.load(run.task_id)
                self.assertIn("concurrent-writer-commit", latest.workflow.history)
                self.assertIn(
                    "concurrent-artifact",
                    {item.artifact_id for item in latest.artifacts},
                )

    def test_unknown_run_returns_none(self):
        with tempfile.TemporaryDirectory() as directory:
            with SQLiteRunStore(Path(directory) / "runs.sqlite3") as store:
                self.assertIsNone(store.load("missing"))

    def test_existing_artifacts_cannot_be_changed_or_removed(self):
        with tempfile.TemporaryDirectory() as directory:
            with SQLiteRunStore(Path(directory) / "runs.sqlite3") as store:
                run = make_run()
                store.save(run)
                changed = run.artifacts[0]
                altered = replace(run, artifacts=(replace(changed, content="tampered"), run.artifacts[1]))
                with self.assertRaises(RunStoreError):
                    store.save(altered)
                with self.assertRaises(RunStoreError):
                    store.save(replace(run, artifacts=run.artifacts[:1]))

    def test_database_triggers_prevent_artifact_update_and_delete(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "immutable.sqlite3"
            run = make_run()
            with SQLiteRunStore(path) as store:
                store.save(run)
            with sqlite3.connect(path) as connection:
                with self.assertRaises(sqlite3.IntegrityError):
                    connection.execute(
                        "UPDATE artifacts SET content='tampered' WHERE artifact_id=?",
                        (run.artifacts[0].artifact_id,),
                    )
                with self.assertRaises(sqlite3.IntegrityError):
                    connection.execute(
                        "DELETE FROM artifacts WHERE artifact_id=?",
                        (run.artifacts[0].artifact_id,),
                    )
            with SQLiteRunStore(path) as store:
                self.assertEqual(store.load(run.task_id), run)

    def test_replaying_identical_result_is_idempotent(self):
        with tempfile.TemporaryDirectory() as directory:
            with SQLiteRunStore(Path(directory) / "replay.sqlite3") as store:
                run = make_run()
                store.save(run)
                store.save(run)
                self.assertEqual(store.load(run.task_id), run)

    def test_unique_task_role_kind_rejects_duplicate_result_identity(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "unique.sqlite3"
            run = make_run()
            with SQLiteRunStore(path) as store:
                store.save(run)
            with sqlite3.connect(path) as connection:
                with self.assertRaises(sqlite3.IntegrityError):
                    connection.execute(
                        "INSERT INTO artifacts(artifact_id,task_id,role,kind,content,phase) "
                        "VALUES(?,?,?,?,?,?)",
                        ("alternate-id", run.task_id, run.artifacts[0].role.value,
                         run.artifacts[0].kind, "second result", run.artifacts[0].phase.value),
                    )


    def test_specification_is_immutable_after_first_save(self):
        with tempfile.TemporaryDirectory() as directory:
            with SQLiteRunStore(Path(directory) / "runs.sqlite3") as store:
                run = make_run()
                store.save(run)
                altered = replace(run, spec=TaskSpec("Different task", "Demo", ("src/storage.py",)))
                with self.assertRaises(RunStoreError):
                    store.save(altered)

    def test_invalid_run_type_is_rejected(self):
        with tempfile.TemporaryDirectory() as directory:
            with SQLiteRunStore(Path(directory) / "runs.sqlite3") as store:
                with self.assertRaises(RunStoreError):
                    store.save("not a run")

    def test_fresh_database_installs_expected_schema_version_and_tables(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "fresh.sqlite3"
            with SQLiteRunStore(path):
                pass
            with sqlite3.connect(path) as connection:
                version = connection.execute("PRAGMA user_version").fetchone()[0]
                tables = {
                    row[0] for row in connection.execute(
                        "SELECT name FROM sqlite_master WHERE type='table'"
                    )
                }
            self.assertEqual(version, 2)
            self.assertTrue({"task_runs", "artifacts"}.issubset(tables))

    def test_fresh_schema_creation_rolls_back_every_object_when_a_later_step_fails(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "partial-fresh.sqlite3"
            # Simulate an unversioned/partially provisioned file where a later
            # CREATE TABLE collides after task_runs would otherwise be created.
            with sqlite3.connect(path) as connection:
                connection.execute("CREATE TABLE artifacts (legacy_marker TEXT)")
                self.assertEqual(connection.execute("PRAGMA user_version").fetchone()[0], 0)

            with self.assertRaises(RunStoreError):
                SQLiteRunStore(path)

            with sqlite3.connect(path) as connection:
                names = {
                    row[0] for row in connection.execute(
                        "SELECT name FROM sqlite_master WHERE type='table'"
                    )
                }
                self.assertEqual(connection.execute("PRAGMA user_version").fetchone()[0], 0)
            self.assertNotIn("task_runs", names)
            self.assertIn("artifacts", names)

    def test_constructor_closes_connection_when_schema_initialization_fails(self):
        class TrackingConnection(sqlite3.Connection):
            was_closed = False

            def close(self):
                self.was_closed = True
                super().close()

        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "broken.sqlite3"
            connection = sqlite3.connect(path, factory=TrackingConnection)
            connection.execute("CREATE TABLE artifacts (legacy_marker TEXT)")
            connection.commit()
            with patch("orchestrator.storage.sqlite3.connect", return_value=connection):
                with self.assertRaises(RunStoreError):
                    SQLiteRunStore(path)
            self.assertTrue(connection.was_closed)

    def test_schema_v1_is_migrated_to_database_enforced_artifact_immutability(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "legacy-v1.sqlite3"
            run = make_run()
            with SQLiteRunStore(path) as store:
                store.save(run)
            with sqlite3.connect(path) as connection:
                connection.execute("DROP TRIGGER artifacts_no_update")
                connection.execute("DROP TRIGGER artifacts_no_delete")
                connection.execute("DROP INDEX artifacts_task_role_kind_uq")
                connection.execute("PRAGMA user_version = 1")
            with SQLiteRunStore(path) as migrated:
                self.assertEqual(migrated.load(run.task_id), run)
            with sqlite3.connect(path) as connection:
                self.assertEqual(connection.execute("PRAGMA user_version").fetchone()[0], 2)
                with self.assertRaises(sqlite3.IntegrityError):
                    connection.execute(
                        "UPDATE artifacts SET content='tampered' WHERE artifact_id=?",
                        (run.artifacts[0].artifact_id,),
                    )

    def test_schema_v1_migration_rolls_back_all_ddl_when_a_later_step_fails(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "legacy-v1-atomic.sqlite3"
            run = make_run()
            with SQLiteRunStore(path) as store:
                store.save(run)

            with sqlite3.connect(path) as connection:
                connection.execute("DROP TRIGGER artifacts_no_update")
                connection.execute("DROP TRIGGER artifacts_no_delete")
                connection.execute("DROP INDEX artifacts_task_role_kind_uq")
                connection.execute("PRAGMA user_version = 1")
                # Force the second migration step to fail after the unique
                # index has been created. The index must roll back with it.
                connection.execute(
                    """
                    CREATE TRIGGER artifacts_no_delete
                    BEFORE DELETE ON artifacts
                    BEGIN
                        SELECT RAISE(ABORT, 'pre-existing conflicting trigger');
                    END
                    """
                )

            with self.assertRaises(RunStoreError):
                SQLiteRunStore(path)

            with sqlite3.connect(path) as connection:
                version = connection.execute("PRAGMA user_version").fetchone()[0]
                indexes = {
                    row[0] for row in connection.execute(
                        "SELECT name FROM sqlite_master WHERE type='index'"
                    )
                }
            self.assertEqual(version, 1)
            self.assertNotIn("artifacts_task_role_kind_uq", indexes)

            # Once the conflicting object is removed, the untouched v1
            # database can be retried and upgraded normally.
            with sqlite3.connect(path) as connection:
                connection.execute("DROP TRIGGER artifacts_no_delete")
            with SQLiteRunStore(path) as migrated:
                self.assertEqual(migrated.load(run.task_id), run)
            with sqlite3.connect(path) as connection:
                self.assertEqual(
                    connection.execute("PRAGMA user_version").fetchone()[0], 2,
                )

    def test_database_from_newer_schema_is_rejected_without_downgrade(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "future.sqlite3"
            with sqlite3.connect(path) as connection:
                connection.execute("PRAGMA user_version = 99")
            with self.assertRaises(RunStoreError):
                SQLiteRunStore(path)
            with sqlite3.connect(path) as connection:
                self.assertEqual(connection.execute("PRAGMA user_version").fetchone()[0], 99)

    def test_legacy_unversioned_database_is_initialized(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "legacy.sqlite3"
            with sqlite3.connect(path):
                pass
            with SQLiteRunStore(path):
                pass
            with sqlite3.connect(path) as connection:
                self.assertEqual(connection.execute("PRAGMA user_version").fetchone()[0], 2)


    def test_shared_fenced_run_store_behavior_contract(self):
        from storage_contracts import assert_fenced_run_store_contract

        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "shared.sqlite3"
            now = datetime(2026, 12, 20, 12, 0, tzinfo=timezone.utc)
            with SQLiteTaskQueue(path) as queue, SQLiteRunStore(path) as store:
                assert_fenced_run_store_contract(self, queue, store, now=now)


if __name__ == "__main__":
    unittest.main()
