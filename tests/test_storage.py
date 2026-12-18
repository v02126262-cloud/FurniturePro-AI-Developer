from dataclasses import replace
import tempfile
import unittest
from pathlib import Path

from orchestrator.agents import Phase, Role
from orchestrator.dispatcher import advance_run, create_run, record_role_outputs
from orchestrator.storage import RunStoreError, SQLiteRunStore
from orchestrator.task_contract import TaskSpec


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


if __name__ == "__main__":
    unittest.main()
