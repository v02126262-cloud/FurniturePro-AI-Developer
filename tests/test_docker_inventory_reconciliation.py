import tempfile
import unittest
from pathlib import Path

from orchestrator.docker_engine_probe import DockerEngineAPIProbe, DockerEngineProbeError
from orchestrator.docker_inventory_reconciliation import build_inventory_plan_and_journal
from orchestrator.execution_recovery_journal import SQLiteDockerRecoveryJournal
from orchestrator.docker_orphan_reconciliation import (
    APP_LABEL, APP_NAMESPACE, EXECUTION_LABEL, NAMESPACE_LABEL,
)

class FakeProbe(DockerEngineAPIProbe):
    def __init__(self):
        self.daemon_reads = 0
        self.container_id = "a" * 64
        self.summaries = ({"Id": self.container_id},)
        self.payload = {
            "Id": self.container_id,
            "Created": "2026-12-18T10:00:00Z",
            "Config": {"Labels": {
                APP_LABEL: "true",
                NAMESPACE_LABEL: APP_NAMESPACE,
                EXECUTION_LABEL: "task-1-attempt-4",
            }},
            "State": {
                "Status": "exited",
                "FinishedAt": "2026-12-25T10:00:00Z",
            },
        }
        self.change_daemon = False
        self.requested_limit = None
        self.inspect_calls = 0

    def daemon_info(self):
        self.daemon_reads += 1
        return {"ID": "daemon-A" if not (self.change_daemon and self.daemon_reads > 1) else "daemon-B"}

    def list_containers(self, *, all_containers=True, limit=100):
        self.requested_limit = limit
        return self.summaries[:limit]

    def inspect_container(self, container_id):
        self.inspect_calls += 1
        if container_id != self.container_id:
            raise DockerEngineProbeError("unexpected ID")
        return self.payload

class DockerInventoryReconciliationTests(unittest.TestCase):
    def test_inventory_is_inspected_planned_and_journaled(self):
        probe = FakeProbe()
        with tempfile.TemporaryDirectory() as directory:
            journal = SQLiteDockerRecoveryJournal(Path(directory) / "recovery.sqlite")
            try:
                result = build_inventory_plan_and_journal(
                    probe, journal, worker_id="planner-1", expected_daemon_id="daemon-A",
                    now_epoch=1_798_200_000, stale_after_seconds=3600,
                )
                self.assertEqual(len(result.inventory), 1)
                self.assertEqual(len(result.plan.candidates), 1)
                self.assertEqual(result.plan.candidates[0].execution_id, "task-1-attempt-4")
                self.assertEqual(result.journal.recorded_candidates, ("task-1-attempt-4",))
                self.assertEqual(probe.daemon_reads, 2)
            finally:
                journal.close()

    def test_inventory_exactly_at_limit_is_complete_and_can_be_reconciled(self):
        probe = FakeProbe()
        with tempfile.TemporaryDirectory() as directory:
            journal = SQLiteDockerRecoveryJournal(Path(directory) / "recovery.sqlite")
            try:
                result = build_inventory_plan_and_journal(
                    probe, journal, worker_id="planner-1", expected_daemon_id="daemon-A",
                    now_epoch=1_798_200_000, max_inventory=1,
                )
                self.assertEqual(len(result.inventory), 1)
                self.assertEqual(result.journal.recorded_candidates, ("task-1-attempt-4",))
                self.assertEqual(probe.requested_limit, 2)
                self.assertEqual(probe.inspect_calls, 1)
                self.assertEqual(probe.daemon_reads, 2)
            finally:
                journal.close()

    def test_inventory_over_limit_aborts_before_inspection_or_journaling(self):
        probe = FakeProbe()
        probe.summaries = (
            {"Id": probe.container_id},
            {"Id": "b" * 64},
        )
        with tempfile.TemporaryDirectory() as directory:
            journal = SQLiteDockerRecoveryJournal(Path(directory) / "recovery.sqlite")
            try:
                with self.assertRaisesRegex(DockerEngineProbeError, "exceeds its configured limit"):
                    build_inventory_plan_and_journal(
                        probe, journal, worker_id="planner-1", expected_daemon_id="daemon-A",
                        now_epoch=1_798_200_000, max_inventory=1,
                    )
                self.assertEqual(probe.requested_limit, 2)
                self.assertEqual(probe.inspect_calls, 0)
                self.assertEqual(probe.daemon_reads, 1)
            finally:
                journal.close()

    def test_daemon_change_during_inventory_aborts_before_planning(self):
        probe = FakeProbe()
        probe.summaries = ()
        probe.change_daemon = True
        with tempfile.TemporaryDirectory() as directory:
            journal = SQLiteDockerRecoveryJournal(Path(directory) / "recovery.sqlite")
            try:
                with self.assertRaises(DockerEngineProbeError):
                    build_inventory_plan_and_journal(
                        probe, journal, worker_id="planner-1", expected_daemon_id="daemon-A",
                        now_epoch=1_798_200_000,
                    )
            finally:
                journal.close()

    def test_inspect_identity_mismatch_aborts_inventory(self):
        probe = FakeProbe()
        probe.payload = dict(probe.payload, Id="b" * 64)
        with tempfile.TemporaryDirectory() as directory:
            journal = SQLiteDockerRecoveryJournal(Path(directory) / "recovery.sqlite")
            try:
                with self.assertRaises(DockerEngineProbeError):
                    build_inventory_plan_and_journal(
                        probe, journal, worker_id="planner-1", expected_daemon_id="daemon-A",
                        now_epoch=1_798_200_000,
                    )
            finally:
                journal.close()

if __name__ == "__main__":
    unittest.main()
