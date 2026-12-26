import tempfile
import unittest
from pathlib import Path

from orchestrator.docker_create_intent_journal import SQLiteDockerCreateIntentJournal
from orchestrator.docker_create_intent_reconciliation import reconcile_docker_create_intent
from orchestrator.docker_engine_probe import DockerEngineAPIProbe, DockerEngineProbeError
from orchestrator.docker_orphan_reconciliation import (
    APP_LABEL, APP_NAMESPACE, EXECUTION_LABEL, NAMESPACE_LABEL,
)


class FakeProbe(DockerEngineAPIProbe):
    def __init__(self, ids=(), matching=()):
        self.ids = tuple(ids)
        self.matching = set(matching)
        self.daemon_reads = 0
        self.change_daemon_after_inventory = False
        self.inspect_override = {}
        self.labels_override = {}

    def daemon_info(self):
        self.daemon_reads += 1
        if self.change_daemon_after_inventory and self.daemon_reads > 1:
            return {"ID": "daemon-B"}
        return {"ID": "daemon-A"}

    def list_containers(self, *, all_containers=True, limit=100):
        return tuple({"Id": value} for value in self.ids[:limit])

    def inspect_container(self, container_id):
        if container_id in self.inspect_override:
            return self.inspect_override[container_id]
        if container_id in self.labels_override:
            # An override represents the complete Docker label map, including
            # intentionally absent ownership labels.
            labels = dict(self.labels_override[container_id])
        else:
            labels = (
                {
                    APP_LABEL: "true",
                    NAMESPACE_LABEL: APP_NAMESPACE,
                    EXECUTION_LABEL: "exec-001",
                }
                if container_id in self.matching else {}
            )
        return {"Id": container_id, "Config": {"Labels": labels}}


class DockerCreateIntentReconciliationTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.journal = SQLiteDockerCreateIntentJournal(Path(self.temp.name) / "intent.sqlite")
        self.journal.begin_create("exec-001", "daemon-A", 4, now_epoch=100)

    def tearDown(self):
        self.journal.close()
        self.temp.cleanup()

    def test_unique_exact_label_match_binds_full_id(self):
        container_id = "a" * 64
        result = reconcile_docker_create_intent(
            FakeProbe((container_id,), (container_id,)), self.journal,
            "exec-001", now_epoch=200,
        )
        self.assertEqual(result.status, "bound")
        self.assertEqual(result.bound_container_id, container_id)
        self.assertEqual(result.matching_container_ids, (container_id,))
        self.assertEqual(self.journal.get("exec-001").state, "bound")

    def test_ambiguous_intent_can_be_bound_after_unique_inventory_match(self):
        self.journal.mark_ambiguous(
            "exec-001", "daemon-A", 4, now_epoch=150,
            reason="Docker create response was lost",
        )
        container_id = "d" * 64
        result = reconcile_docker_create_intent(
            FakeProbe((container_id,), (container_id,)), self.journal,
            "exec-001", now_epoch=200,
        )
        self.assertEqual(result.status, "bound")
        self.assertEqual(self.journal.get("exec-001").state, "bound")


    def test_execution_label_without_application_ownership_is_not_bound(self):
        container_id = "f" * 64
        probe = FakeProbe((container_id,), (container_id,))
        probe.labels_override[container_id] = {
            EXECUTION_LABEL: "exec-001",
            APP_LABEL: "false",
            NAMESPACE_LABEL: APP_NAMESPACE,
        }
        result = reconcile_docker_create_intent(
            probe, self.journal, "exec-001", now_epoch=200,
        )
        self.assertEqual(result.status, "no_match")
        self.assertIsNone(result.bound_container_id)
        self.assertEqual(self.journal.get("exec-001").state, "pending")

    def test_execution_label_in_foreign_namespace_is_not_bound(self):
        container_id = "1" * 64
        probe = FakeProbe((container_id,), (container_id,))
        probe.labels_override[container_id] = {
            APP_LABEL: "true",
            NAMESPACE_LABEL: "foreign-worker",
            EXECUTION_LABEL: "exec-001",
        }
        result = reconcile_docker_create_intent(
            probe, self.journal, "exec-001", now_epoch=200,
        )
        self.assertEqual(result.status, "no_match")
        self.assertEqual(self.journal.get("exec-001").state, "pending")

    def test_execution_label_without_namespace_is_not_bound(self):
        container_id = "2" * 64
        probe = FakeProbe((container_id,), (container_id,))
        probe.labels_override[container_id] = {
            APP_LABEL: "true",
            EXECUTION_LABEL: "exec-001",
        }
        result = reconcile_docker_create_intent(
            probe, self.journal, "exec-001", now_epoch=200,
        )
        self.assertEqual(result.status, "no_match")
        self.assertEqual(self.journal.get("exec-001").state, "pending")

    def test_duplicate_inventory_ids_abort_without_binding(self):
        container_id = "e" * 64
        with self.assertRaises(DockerEngineProbeError):
            reconcile_docker_create_intent(
                FakeProbe((container_id, container_id), (container_id,)),
                self.journal, "exec-001", now_epoch=200,
            )
        self.assertEqual(self.journal.get("exec-001").state, "pending")

    def test_zero_matches_remains_pending(self):
        result = reconcile_docker_create_intent(
            FakeProbe(("a" * 64,)), self.journal, "exec-001", now_epoch=200,
        )
        self.assertEqual(result.status, "no_match")
        self.assertIsNone(result.bound_container_id)
        self.assertEqual(self.journal.get("exec-001").state, "pending")

    def test_multiple_matches_remain_unbound(self):
        ids = ("a" * 64, "b" * 64)
        result = reconcile_docker_create_intent(
            FakeProbe(ids, ids), self.journal, "exec-001", now_epoch=200,
        )
        self.assertEqual(result.status, "multiple_matches")
        self.assertEqual(result.matching_container_ids, ids)
        self.assertEqual(self.journal.get("exec-001").state, "pending")

    def test_daemon_mismatch_before_inventory_aborts(self):
        probe = FakeProbe()
        probe.daemon_reads = 0
        probe.daemon_info = lambda: {"ID": "daemon-B"}
        with self.assertRaises(DockerEngineProbeError):
            reconcile_docker_create_intent(probe, self.journal, "exec-001", now_epoch=200)
        self.assertEqual(self.journal.get("exec-001").state, "pending")

    def test_daemon_change_after_inventory_aborts(self):
        probe = FakeProbe(("a" * 64,), ("a" * 64,))
        probe.change_daemon_after_inventory = True
        with self.assertRaises(DockerEngineProbeError):
            reconcile_docker_create_intent(probe, self.journal, "exec-001", now_epoch=200)
        self.assertEqual(self.journal.get("exec-001").state, "pending")

    def test_inspect_id_mismatch_aborts(self):
        container_id = "a" * 64
        probe = FakeProbe((container_id,), (container_id,))
        probe.inspect_override[container_id] = {
            "Id": "b" * 64, "Config": {"Labels": {EXECUTION_LABEL: "exec-001"}},
        }
        with self.assertRaises(DockerEngineProbeError):
            reconcile_docker_create_intent(probe, self.journal, "exec-001", now_epoch=200)
        self.assertEqual(self.journal.get("exec-001").state, "pending")

    def test_malformed_labels_abort(self):
        container_id = "a" * 64
        probe = FakeProbe((container_id,))
        probe.inspect_override[container_id] = {
            "Id": container_id, "Config": {"Labels": {"bad": 1}},
        }
        with self.assertRaises(DockerEngineProbeError):
            reconcile_docker_create_intent(probe, self.journal, "exec-001", now_epoch=200)

    def test_inventory_at_bound_is_not_assumed_complete(self):
        ids = tuple(f"{value:064x}" for value in range(1, 3))
        with self.assertRaises(DockerEngineProbeError):
            reconcile_docker_create_intent(
                FakeProbe(ids), self.journal, "exec-001", now_epoch=200, max_inventory=2,
            )
        self.assertEqual(self.journal.get("exec-001").state, "pending")

    def test_bound_intent_reports_journal_state_without_claiming_daemon_presence(self):
        container_id = "c" * 64
        self.journal.bind_container(
            "exec-001", "daemon-A", 4, container_id,
            now_epoch=150, evidence="create_response",
        )
        result = reconcile_docker_create_intent(
            FakeProbe(), self.journal, "exec-001", now_epoch=200,
        )
        self.assertEqual(result.status, "journal_already_bound")
        self.assertEqual(result.bound_container_id, container_id)
        self.assertEqual(result.matching_container_ids, ())


if __name__ == "__main__":
    unittest.main()
