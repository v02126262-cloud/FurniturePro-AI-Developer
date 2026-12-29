from dataclasses import replace
import os
import subprocess
import sys
import textwrap
import sqlite3
import tempfile
from datetime import datetime, timedelta, timezone
import unittest
from pathlib import Path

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

    def test_unknown_run_returns_none(self):
        with tempfile.TemporaryDirectory() as directory:
            with SQLiteRunStore(Path(directory) / "runs.sqlite3") as store:
                self.assertIsNone(store.load("missing"))

    def test_artifact_provider_provenance_round_trips_immutably(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "provenance.sqlite3"
            run = create_run(
                TaskSpec("Build safe storage", "Demo", ("src/storage.py",)),
                "provenance-001",
            )
            run = record_role_outputs(
                run, Role.COORDINATOR,
                {"task_record": "Accepted", "status_report": "Ready"},
                provenance={
                    "execution_id": "execution-001",
                    "request_revision": "a" * 64,
                    "attempt_id": "attempt-001",
                    "provider_id": "offline",
                    "model_id": "fixture",
                },
            )
            with SQLiteRunStore(path) as store:
                store.save(run)
                self.assertEqual(store.load(run.task_id), run)
                altered = replace(
                    run,
                    artifacts=(replace(run.artifacts[0], attempt_id="attempt-other"), run.artifacts[1]),
                )
                with self.assertRaises(RunStoreError):
                    store.save(altered)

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
                columns = {row[1] for row in connection.execute("PRAGMA table_info(artifacts)")}
            self.assertEqual(version, 4)
            self.assertTrue({"task_runs", "artifacts", "task_run_execution_identity"}.issubset(tables))
            self.assertTrue({
                "execution_id", "request_revision", "attempt_id", "provider_id", "model_id",
            }.issubset(columns))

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
                connection.execute("DROP TRIGGER task_run_execution_identity_no_update")
                connection.execute("DROP TRIGGER task_run_execution_identity_no_delete")
                connection.execute("DROP TABLE task_run_execution_identity")
                connection.execute("PRAGMA user_version = 1")
            with SQLiteRunStore(path) as migrated:
                self.assertEqual(migrated.load(run.task_id), run)
            with sqlite3.connect(path) as connection:
                self.assertEqual(connection.execute("PRAGMA user_version").fetchone()[0], 4)
                with self.assertRaises(sqlite3.IntegrityError):
                    connection.execute(
                        "UPDATE artifacts SET content='tampered' WHERE artifact_id=?",
                        (run.artifacts[0].artifact_id,),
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
                self.assertEqual(connection.execute("PRAGMA user_version").fetchone()[0], 4)


    def test_new_run_gets_stable_execution_identity_atomically(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "identity.sqlite3"
            run = make_run()
            with SQLiteRunStore(path) as store:
                self.assertIsNone(store.get_execution_id(run.task_id))
                store.save(run)
                first = store.get_execution_id(run.task_id)
                self.assertIsInstance(first, str)
                self.assertEqual(len(first), 32)
                store.save(run)
                self.assertEqual(store.get_execution_id(run.task_id), first)
            with SQLiteRunStore(path) as reopened:
                self.assertEqual(reopened.get_execution_id(run.task_id), first)

    def test_v2_migration_preserves_legacy_rows_without_inventing_identity(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "legacy-v2.sqlite3"
            run = make_run()
            with SQLiteRunStore(path) as store:
                store.save(run)
            with sqlite3.connect(path) as connection:
                connection.execute("DROP TRIGGER task_run_execution_identity_no_update")
                connection.execute("DROP TRIGGER task_run_execution_identity_no_delete")
                connection.execute("DROP TABLE task_run_execution_identity")
                connection.execute("PRAGMA user_version = 2")
            with SQLiteRunStore(path) as migrated:
                self.assertEqual(migrated.load(run.task_id), run)
                self.assertIsNone(migrated.get_execution_id(run.task_id))
                migrated.save(run)
                self.assertIsNone(migrated.get_execution_id(run.task_id))
            with sqlite3.connect(path) as connection:
                self.assertEqual(connection.execute("PRAGMA user_version").fetchone()[0], 4)

    def test_execution_identity_is_immutable_at_database_level(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "identity-immutable.sqlite3"
            run = make_run()
            with SQLiteRunStore(path) as store:
                store.save(run)
                identity = store.get_execution_id(run.task_id)
            with sqlite3.connect(path) as connection:
                with self.assertRaises(sqlite3.IntegrityError):
                    connection.execute(
                        "UPDATE task_run_execution_identity SET execution_id=? WHERE task_id=?",
                        ("replacement", run.task_id),
                    )
                with self.assertRaises(sqlite3.IntegrityError):
                    connection.execute(
                        "DELETE FROM task_run_execution_identity WHERE task_id=?",
                        (run.task_id,),
                    )
            with SQLiteRunStore(path) as store:
                self.assertEqual(store.get_execution_id(run.task_id), identity)

    def test_v2_migration_is_repeatable(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "repeat-migration.sqlite3"
            with SQLiteRunStore(path):
                pass
            with sqlite3.connect(path) as connection:
                connection.execute("DROP TRIGGER task_run_execution_identity_no_update")
                connection.execute("DROP TRIGGER task_run_execution_identity_no_delete")
                connection.execute("DROP TABLE task_run_execution_identity")
                connection.execute("PRAGMA user_version = 2")
            with SQLiteRunStore(path):
                pass
            with SQLiteRunStore(path) as store:
                self.assertIsNone(store.get_execution_id("not-present"))


    def test_identity_insert_failure_rolls_back_new_task_run(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "atomic-identity.sqlite3"
            run = make_run()
            with SQLiteRunStore(path):
                pass
            with sqlite3.connect(path) as connection:
                connection.execute("""
                    CREATE TRIGGER reject_execution_identity
                    BEFORE INSERT ON task_run_execution_identity
                    BEGIN SELECT RAISE(ABORT, 'injected identity failure'); END
                """)
            with SQLiteRunStore(path) as store:
                with self.assertRaises(RunStoreError):
                    store.save(run)
                self.assertIsNone(store.load(run.task_id))
                self.assertIsNone(store.get_execution_id(run.task_id))

    def test_v2_migration_failure_rolls_back_schema_changes(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "failed-v2-migration.sqlite3"
            with SQLiteRunStore(path):
                pass
            with sqlite3.connect(path) as connection:
                connection.execute("DROP TRIGGER task_run_execution_identity_no_update")
                connection.execute("DROP TRIGGER task_run_execution_identity_no_delete")
                connection.execute("DROP TABLE task_run_execution_identity")
                connection.execute("PRAGMA user_version = 2")
                connection.execute("""
                    CREATE TRIGGER task_run_execution_identity_no_update
                    BEFORE UPDATE ON task_runs
                    BEGIN SELECT RAISE(ABORT, 'injected migration failure'); END
                """)
            with self.assertRaises(RunStoreError):
                SQLiteRunStore(path)
            with sqlite3.connect(path) as connection:
                self.assertEqual(connection.execute("PRAGMA user_version").fetchone()[0], 2)
                table = connection.execute(
                    "SELECT 1 FROM sqlite_master WHERE type='table' AND name='task_run_execution_identity'"
                ).fetchone()
                self.assertIsNone(table)


    def test_abrupt_process_exit_rolls_back_partial_run_and_artifact_save(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "crash-run.sqlite3"
            with SQLiteRunStore(path):
                pass

            script = textwrap.dedent(
                """
                import os
                import sys
                from orchestrator.agents import Phase, Role
                from orchestrator.dispatcher import advance_run, create_run, record_role_outputs
                from orchestrator.storage import SQLiteRunStore
                from orchestrator.task_contract import TaskSpec

                spec = TaskSpec("Build safe storage", "Demo", ("src/storage.py",))
                run = create_run(spec, "crash-run-001")
                run = record_role_outputs(run, Role.COORDINATOR, {
                    "task_record": "Task accepted",
                    "status_report": "Ready for planning",
                })
                run = advance_run(run, Phase.PLANNING)
                run = record_role_outputs(run, Role.TECHNICAL_LEAD, {
                    "technical_plan": "Use transactional storage",
                    "acceptance_criteria": "Crash recovery is atomic",
                })

                store = SQLiteRunStore(sys.argv[1])
                def crash_after_artifact_insert():
                    os._exit(25)

                store._connection.create_function(
                    "crash_after_artifact_insert", 0, crash_after_artifact_insert
                )
                store._connection.execute(
                    "CREATE TEMP TRIGGER crash_after_artifact_insert "
                    "AFTER INSERT ON main.artifacts "
                    "BEGIN SELECT crash_after_artifact_insert(); END"
                )
                store.save(run)
                os._exit(26)
                """
            )
            completed = subprocess.run(
                [sys.executable, "-c", script, str(path)],
                cwd=Path(__file__).resolve().parents[1],
                capture_output=True,
                text=True,
                timeout=15,
            )

            self.assertEqual(completed.returncode, 25, completed.stderr)
            with SQLiteRunStore(path) as reopened:
                self.assertIsNone(reopened.load("crash-run-001"))
                self.assertIsNone(reopened.get_execution_id("crash-run-001"))
                counts = {
                    table: reopened._connection.execute(
                        f"SELECT COUNT(*) FROM {table}"
                    ).fetchone()[0]
                    for table in ("task_runs", "artifacts", "task_run_execution_identity")
                }
                self.assertEqual(counts, {
                    "task_runs": 0,
                    "artifacts": 0,
                    "task_run_execution_identity": 0,
                })
                self.assertEqual(
                    reopened._connection.execute("PRAGMA integrity_check").fetchone()[0],
                    "ok",
                )



if __name__ == "__main__":
    unittest.main()
