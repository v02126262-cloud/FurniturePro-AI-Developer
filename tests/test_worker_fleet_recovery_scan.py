import tempfile
import unittest
from pathlib import Path

from orchestrator.docker_create_intent_journal import SQLiteDockerCreateIntentJournal
from orchestrator.docker_engine_probe import DockerEngineAPIProbe, DockerEngineProbeError
from orchestrator.docker_orphan_reconciliation import (
    APP_LABEL, APP_NAMESPACE, EXECUTION_LABEL, NAMESPACE_LABEL,
)
from orchestrator.execution_recovery_journal import SQLiteDockerRecoveryJournal
from orchestrator.worker_fleet_recovery_scan import inspect_worker_fleet_recovery


class FakeProbe(DockerEngineAPIProbe):
    def __init__(self, containers=()):
        self.containers = tuple(containers)
        self.daemon_reads = 0
        self.inspect_calls = 0

    def daemon_info(self):
        self.daemon_reads += 1
        return {"ID": "daemon-A"}

    def list_containers(self, *, all_containers=True, limit=100):
        return tuple({"Id": item[0]} for item in self.containers[:limit])

    def inspect_container(self, container_id):
        self.inspect_calls += 1
        for item_id, execution_id, owned, state in self.containers:
            if item_id == container_id:
                labels = {}
                if owned:
                    labels = {
                        APP_LABEL: "true",
                        NAMESPACE_LABEL: APP_NAMESPACE,
                        EXECUTION_LABEL: execution_id,
                    }
                return {
                    "Id": item_id,
                    "Config": {"Labels": labels},
                    "State": {"Status": state},
                }
        raise AssertionError("unexpected container ID")


class WorkerFleetRecoveryScanTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        root = Path(self.temp.name)
        self.create_path = root / "create-intents.sqlite"
        self.recovery_path = root / "recovery.sqlite"
        with SQLiteDockerCreateIntentJournal(self.create_path) as journal:
            journal.begin_create("exec-a", "daemon-A", 1, now_epoch=100)
        with SQLiteDockerRecoveryJournal(self.recovery_path):
            pass

    def tearDown(self):
        self.temp.cleanup()

    def scan(self, probe, **kwargs):
        return inspect_worker_fleet_recovery(
            probe,
            create_intent_journal_path=str(self.create_path),
            recovery_journal_path=str(self.recovery_path),
            expected_daemon_id="daemon-A",
            now_epoch=500,
            **kwargs,
        )

    def test_pending_intent_with_one_owned_container_is_reported_without_binding(self):
        container_id = "a" * 64
        probe = FakeProbe(((container_id, "exec-a", True, "running"),))
        report = self.scan(probe)
        self.assertTrue(report["ok"])
        self.assertTrue(report["read_only"])
        self.assertFalse(report["automatic_resume"])
        self.assertFalse(report["cleanup_authorized"])
        self.assertEqual(report["intents"][0]["classification"], "container_present_unbound")
        self.assertEqual(report["intents"][0]["matching_container_ids"], (container_id,))
        self.assertEqual(probe.daemon_reads, 2)
        with SQLiteDockerCreateIntentJournal(self.create_path) as journal:
            self.assertEqual(journal.get("exec-a").state, "pending")
            self.assertIsNone(journal.get("exec-a").container_id)

    def test_exited_owned_container_is_reported_as_present_not_running(self):
        container_id = "d" * 64
        report = self.scan(FakeProbe(((container_id, "exec-a", True, "exited"),)))
        self.assertEqual(report["intents"][0]["classification"], "container_present_unbound")
        self.assertEqual(report["intents"][0]["matching_container_ids"], (container_id,))

    def test_multiple_owned_containers_are_reported_as_ambiguous(self):
        probe = FakeProbe((
            ("a" * 64, "exec-a", True, "running"),
            ("b" * 64, "exec-a", True, "exited"),
        ))
        report = self.scan(probe)
        self.assertEqual(report["intents"][0]["classification"], "multiple_containers_present")

    def test_no_live_match_is_reported(self):
        report = self.scan(FakeProbe())
        self.assertEqual(report["intents"][0]["classification"], "no_container_match")

    def test_bound_intent_with_missing_container_is_reported(self):
        container_id = "c" * 64
        with SQLiteDockerCreateIntentJournal(self.create_path) as journal:
            journal.bind_container(
                "exec-a", "daemon-A", 1, container_id,
                now_epoch=150, evidence="create_response",
            )
        report = self.scan(FakeProbe())
        self.assertEqual(report["intents"][0]["classification"], "bound_container_missing")

    def test_recovery_journal_container_disagreement_is_flagged(self):
        with SQLiteDockerRecoveryJournal(self.recovery_path) as journal:
            claim = journal.claim("exec-a", "b" * 64, "scanner-test", now_epoch=200)
            journal.finish(claim, outcome="completed", now_epoch=201)
        container_id = "a" * 64
        report = self.scan(FakeProbe(((container_id, "exec-a", True, "running"),)))
        self.assertIn(
            "recovery_journal_container_mismatch",
            report["intents"][0]["flags"],
        )

    def test_recovery_reference_without_live_create_intent_match_is_flagged(self):
        with SQLiteDockerRecoveryJournal(self.recovery_path) as journal:
            claim = journal.claim("exec-a", "b" * 64, "scanner-test", now_epoch=200)
            journal.finish(claim, outcome="completed", now_epoch=201)
        report = self.scan(FakeProbe())
        self.assertEqual(report["intents"][0]["classification"], "no_container_match")
        self.assertIn(
            "recovery_journal_container_mismatch",
            report["intents"][0]["flags"],
        )

    def test_corrupt_create_intent_journal_fails_before_docker_calls(self):
        import sqlite3
        with sqlite3.connect(self.create_path) as connection:
            connection.execute(
                "UPDATE docker_create_intents SET daemon_id='daemon-B' WHERE execution_id='exec-a'"
            )
        probe = FakeProbe()
        report = self.scan(probe)
        self.assertFalse(report["ok"])
        self.assertEqual(report["reason"], "create_intent_journal_integrity_failed")
        self.assertEqual(probe.daemon_reads, 0)
        self.assertEqual(probe.inspect_calls, 0)

    def test_create_intent_pinned_to_another_daemon_is_not_correlated(self):
        import sqlite3
        with sqlite3.connect(self.create_path) as connection:
            connection.execute("DROP TRIGGER docker_create_intent_events_no_update")
            connection.execute(
                "UPDATE docker_create_intent_events SET daemon_id='daemon-B' "
                "WHERE execution_id='exec-a'"
            )
            connection.execute(
                "UPDATE docker_create_intents SET daemon_id='daemon-B' "
                "WHERE execution_id='exec-a'"
            )
        container_id = "a" * 64
        report = self.scan(FakeProbe(((container_id, "exec-a", True, "running"),)))
        self.assertEqual(report["intents"][0]["classification"], "intent_daemon_mismatch")
        self.assertIn("create_intent_daemon_mismatch", report["intents"][0]["flags"])
        self.assertEqual(report["intents"][0]["matching_container_ids"], ())

    def test_daemon_mismatch_aborts_scan(self):
        class WrongDaemonProbe(FakeProbe):
            def daemon_info(self):
                self.daemon_reads += 1
                return {"ID": "daemon-B"}
        with self.assertRaises(DockerEngineProbeError):
            self.scan(WrongDaemonProbe())

    def test_inventory_over_limit_aborts_before_inspection(self):
        probe = FakeProbe(tuple(
            (f"{index:064x}", f"exec-{index}", True, "running")
            for index in range(1, 3)
        ))
        with self.assertRaises(DockerEngineProbeError):
            self.scan(probe, max_docker_inventory=1)
        self.assertEqual(probe.inspect_calls, 0)

    def test_invalid_bounds_fail_closed(self):
        for value in (0, -1, 101, True):
            with self.subTest(value=value):
                with self.assertRaises(ValueError):
                    self.scan(FakeProbe(), max_docker_inventory=value)


if __name__ == "__main__":
    unittest.main()
