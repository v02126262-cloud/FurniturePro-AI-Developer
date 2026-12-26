import tempfile
import unittest
from unittest.mock import patch
from pathlib import Path
from types import MappingProxyType

from orchestrator.docker_orphan_cleanup import (
    DockerOrphanCleanupError,
    DockerEngineOrphanCleanupBackend,
    build_recovery_journal_approval_gate,
    execute_approved_orphan_cleanup,
)
from orchestrator.docker_engine_probe import DockerEngineAPIProbe
from orchestrator.execution_recovery_journal import SQLiteDockerRecoveryJournal
from orchestrator.reconciliation_journal_sync import journal_reconciliation_plan
from orchestrator.process_supervisor import ProcessResult
from orchestrator.docker_orphan_reconciliation import (
    APP_LABEL, APP_NAMESPACE, EXECUTION_LABEL, NAMESPACE_LABEL,
    ContainerInventoryItem, plan_orphan_reconciliation,
)


class FakeCleanupBackend:
    def __init__(self, item):
        self.daemon_id = "daemon-A"
        self.items = {item.container_id: item}
        self.calls = []
        self.fail_remove = False
        self.keep_after_remove = False
        self.inspect_count = 0
        self.change_daemon_on_second_inspect = False

    def inspect(self, container_id):
        self.calls.append(("inspect", container_id))
        self.inspect_count += 1
        item = self.items.get(container_id)
        if self.change_daemon_on_second_inspect and self.inspect_count == 2:
            self.daemon_id = "other-daemon"
        return item

    def remove(self, container_id, timeout_seconds):
        self.calls.append(("remove", container_id, timeout_seconds))
        if self.fail_remove:
            raise RuntimeError("remove failed")
        if not self.keep_after_remove:
            self.items.pop(container_id, None)


class FakeEngineProbe(DockerEngineAPIProbe):
    docker_endpoint = "unix:///run/user/1000/docker.sock"

    def __init__(self):
        self.info = {"ID": "daemon-A"}
        self.payload = None

    def daemon_info(self):
        return dict(self.info)

    def inspect_container_if_present(self, container_id):
        return self.payload


class FakeDockerLauncher:
    docker_endpoint = "unix:///run/user/1000/docker.sock"
    allowed_executables = ("/usr/bin/docker",)

    def __call__(self, argv):
        return None


class DockerEngineOrphanCleanupBackendTests(unittest.TestCase):
    def setUp(self):
        self.container_id = "a" * 64
        self.probe = FakeEngineProbe()
        self.probe.payload = {
            "Id": self.container_id,
            "Config": {"Labels": {
                APP_LABEL: "true",
                NAMESPACE_LABEL: APP_NAMESPACE,
                EXECUTION_LABEL: "task-1",
            }},
            "State": {"Status": "exited", "FinishedAt": "2026-12-25T18:00:00Z"},
            "Created": "2026-12-22T17:00:00Z",
        }
        self.launcher = FakeDockerLauncher()
        self.backend = DockerEngineOrphanCleanupBackend(self.probe, self.launcher)

    def test_backend_binds_inspection_to_exact_pinned_socket_and_daemon(self):
        self.assertEqual(self.backend.daemon_id, "daemon-A")
        item = self.backend.inspect(self.container_id)
        self.assertEqual(item.container_id, self.container_id)
        self.assertEqual(item.daemon_id, "daemon-A")
        self.assertEqual(item.state, "exited")
        self.assertEqual(item.labels[EXECUTION_LABEL], "task-1")
        self.assertIsInstance(item.created_at, int)
        self.assertIsInstance(item.finished_at, int)

    def test_backend_returns_none_only_for_missing_container(self):
        self.probe.payload = None
        self.assertIsNone(self.backend.inspect(self.container_id))

    def test_backend_rechecks_socket_identity_after_initialization(self):
        self.launcher.docker_endpoint = "unix:///tmp/replaced.sock"
        with self.assertRaises(DockerOrphanCleanupError):
            _ = self.backend.daemon_id

    def test_backend_rejects_daemon_identity_change(self):
        self.probe.info = {"ID": "other-daemon"}
        with self.assertRaises(DockerOrphanCleanupError):
            _ = self.backend.daemon_id

    def test_backend_rejects_probe_and_cli_socket_mismatch(self):
        self.launcher.docker_endpoint = "unix:///tmp/other.sock"
        with self.assertRaises(DockerOrphanCleanupError):
            DockerEngineOrphanCleanupBackend(self.probe, self.launcher)

    @patch("orchestrator.docker_orphan_cleanup.supervise_process")
    def test_backend_uses_non_force_rm_for_exact_full_id(self, supervise):
        supervise.return_value = ProcessResult(0, b"", b"", 0, False, False, False)
        self.backend.remove(self.container_id, 5)
        argv = supervise.call_args.args[0]
        self.assertEqual(argv, ("/usr/bin/docker", "rm", self.container_id))
        self.assertNotIn("--force", argv)

    def test_backend_rejects_docker_executable_outside_allowlist(self):
        with self.assertRaises(DockerOrphanCleanupError):
            DockerEngineOrphanCleanupBackend(
                self.probe, self.launcher, docker_executable="/usr/local/bin/docker",
            )

    @patch("orchestrator.docker_orphan_cleanup.supervise_process")
    def test_backend_fails_closed_when_non_force_rm_fails(self, supervise):
        supervise.return_value = ProcessResult(1, b"", b"busy", 4, False, False, False)
        with self.assertRaises(DockerOrphanCleanupError):
            self.backend.remove(self.container_id, 5)



class DockerOrphanCleanupTests(unittest.TestCase):
    def setUp(self):
        self.now = 2_000_000
        self.container_id = "a" * 64
        self.item = ContainerInventoryItem(
            self.container_id,
            {
                APP_LABEL: "true",
                NAMESPACE_LABEL: APP_NAMESPACE,
                EXECUTION_LABEL: "task-1",
            },
            "exited",
            self.now - 7200,
            "daemon-A",
            self.now - 7200,
        )
        self.plan = plan_orphan_reconciliation(
            [self.item], expected_daemon_id="daemon-A", now_epoch=self.now,
        )
        self.backend = FakeCleanupBackend(self.item)

    def execute(self, **kwargs):
        return execute_approved_orphan_cleanup(
            self.plan, self.backend,
            approved_container_ids=[self.container_id],
            before_remove=lambda candidate: True,
            after_remove=lambda candidate: True,
            now_epoch=self.now,
            **kwargs,
        )

    def test_recovery_journal_gate_requires_exact_plan_and_human_approval(self):
        with tempfile.TemporaryDirectory() as directory:
            journal = SQLiteDockerRecoveryJournal(Path(directory) / "recovery.sqlite")
            try:
                journal_reconciliation_plan(
                    journal, self.plan, worker_id="planner-1", now_epoch=self.now,
                )
                approval_calls = []
                gate = build_recovery_journal_approval_gate(
                    journal, self.plan,
                    approval_check=lambda candidate: approval_calls.append(candidate) or True,
                    now_epoch=lambda: self.now + 1,
                )
                self.assertTrue(gate(self.plan.candidates[0]))
                self.assertEqual(approval_calls, [self.plan.candidates[0]])

                denied = build_recovery_journal_approval_gate(
                    journal, self.plan,
                    approval_check=lambda candidate: False,
                    now_epoch=lambda: self.now + 1,
                )
                self.assertFalse(denied(self.plan.candidates[0]))

                original = self.plan.candidates[0]
                changed_candidate = type(original)(
                    original.container_id, original.execution_id,
                    original.age_seconds, "different-plan-reason",
                )
                changed_plan_fingerprint = type(self.plan)(
                    self.plan.daemon_id, True, (changed_candidate,),
                    self.plan.rejected, (),
                )
                changed_gate = build_recovery_journal_approval_gate(
                    journal, changed_plan_fingerprint,
                    approval_check=lambda candidate: True,
                    now_epoch=lambda: self.now + 1,
                )
                self.assertFalse(changed_gate(changed_candidate))

                changed_plan = type(self.plan)(
                    self.plan.daemon_id, True, self.plan.candidates,
                    self.plan.rejected + (), ("unexpected",),
                )
                with self.assertRaises(DockerOrphanCleanupError):
                    build_recovery_journal_approval_gate(
                        journal, changed_plan,
                        approval_check=lambda candidate: True,
                        now_epoch=lambda: self.now + 1,
                    )
            finally:
                journal.close()

    def test_recovery_journal_gate_fails_closed_without_audit_record(self):
        with tempfile.TemporaryDirectory() as directory:
            journal = SQLiteDockerRecoveryJournal(Path(directory) / "recovery.sqlite")
            try:
                gate = build_recovery_journal_approval_gate(
                    journal, self.plan,
                    approval_check=lambda candidate: True,
                    now_epoch=lambda: self.now + 1,
                )
                self.assertFalse(gate(self.plan.candidates[0]))
            finally:
                journal.close()

    def test_exact_approved_candidate_is_reinspected_and_removed(self):
        report = self.execute()
        self.assertEqual(report.removed_ids, (self.container_id,))
        self.assertEqual(report.skipped_ids, ())
        self.assertIsNone(report.failed_id)
        self.assertEqual(report.reason, "approved_cleanup_confirmed")
        self.assertEqual(
            [call[0] for call in self.backend.calls],
            ["inspect", "inspect", "remove", "inspect"],
        )

    def test_mapping_proxy_labels_are_supported(self):
        self.backend.items[self.container_id] = ContainerInventoryItem(
            self.container_id, MappingProxyType(dict(self.item.labels)),
            self.item.state, self.item.created_at, self.item.daemon_id, self.item.finished_at,
        )
        report = self.execute()
        self.assertEqual(report.removed_ids, (self.container_id,))

    def test_approval_is_rechecked_after_fresh_inventory(self):
        report = execute_approved_orphan_cleanup(
            self.plan, self.backend,
            approved_container_ids=[self.container_id],
            before_remove=lambda candidate: False,
            after_remove=lambda candidate: True,
            now_epoch=self.now,
        )
        self.assertEqual(report.removed_ids, ())
        self.assertEqual(report.skipped_ids, (self.container_id,))
        self.assertEqual(report.reason, "exact_approval_not_confirmed")
        self.assertEqual([call[0] for call in self.backend.calls], ["inspect"])

    def test_daemon_identity_is_rechecked_after_final_inventory_inspection(self):
        self.backend.change_daemon_on_second_inspect = True
        report = self.execute()
        self.assertEqual(report.removed_ids, ())
        self.assertEqual(report.failed_id, self.container_id)
        self.assertEqual(report.reason, "daemon_identity_changed_immediately_before_remove")
        self.assertEqual([call[0] for call in self.backend.calls], ["inspect", "inspect"])

    def test_running_container_is_not_removed_even_if_previously_approved(self):
        self.backend.items[self.container_id] = ContainerInventoryItem(
            self.container_id, dict(self.item.labels), "running",
            self.item.created_at, self.item.daemon_id,
        )
        report = self.execute()
        self.assertEqual(report.removed_ids, ())
        self.assertEqual(report.skipped_ids, (self.container_id,))
        self.assertEqual(report.reason, "fresh_inventory_no_longer_matches_plan")
        self.assertEqual([call[0] for call in self.backend.calls], ["inspect"])

    def test_malformed_unhashable_fresh_state_is_skipped_without_removal(self):
        self.backend.items[self.container_id] = ContainerInventoryItem(
            self.container_id, dict(self.item.labels), ["exited"],
            self.item.created_at, self.item.daemon_id,
        )
        report = self.execute()
        self.assertEqual(report.removed_ids, ())
        self.assertEqual(report.skipped_ids, (self.container_id,))
        self.assertEqual(report.reason, "fresh_inventory_no_longer_matches_plan")
        self.assertEqual([call[0] for call in self.backend.calls], ["inspect"])

    def test_changed_execution_label_is_not_removed(self):
        labels = dict(self.item.labels)
        labels[EXECUTION_LABEL] = "different-task"
        self.backend.items[self.container_id] = ContainerInventoryItem(
            self.container_id, labels, "exited",
            self.item.created_at, self.item.daemon_id,
        )
        report = self.execute()
        self.assertEqual(report.removed_ids, ())
        self.assertEqual(report.reason, "fresh_inventory_no_longer_matches_plan")

    def test_recent_container_is_not_removed(self):
        self.backend.items[self.container_id] = ContainerInventoryItem(
            self.container_id, dict(self.item.labels), "exited",
            self.now - 30, self.item.daemon_id, self.now - 30,
        )
        report = self.execute()
        self.assertEqual(report.removed_ids, ())
        self.assertEqual(report.reason, "fresh_inventory_no_longer_matches_plan")

    def test_inventory_is_rechecked_after_approval_callback(self):
        def approve_then_change_state(candidate):
            self.backend.items[self.container_id] = ContainerInventoryItem(
                self.container_id, dict(self.item.labels), "running",
                self.item.created_at, self.item.daemon_id,
            )
            return True
        report = execute_approved_orphan_cleanup(
            self.plan, self.backend,
            approved_container_ids=[self.container_id],
            before_remove=approve_then_change_state,
            after_remove=lambda candidate: True,
            now_epoch=self.now,
        )
        self.assertEqual(report.removed_ids, ())
        self.assertEqual(report.skipped_ids, (self.container_id,))
        self.assertEqual(report.reason, "inventory_changed_before_remove")
        self.assertEqual([call[0] for call in self.backend.calls], ["inspect", "inspect"])

    def test_approval_callback_exception_fails_without_removal(self):
        report = execute_approved_orphan_cleanup(
            self.plan, self.backend,
            approved_container_ids=[self.container_id],
            before_remove=lambda candidate: (_ for _ in ()).throw(RuntimeError("approval unavailable")),
            after_remove=lambda candidate: True,
            now_epoch=self.now,
        )
        self.assertEqual(report.failed_id, self.container_id)
        self.assertEqual(report.reason, "approval_recheck_failed:RuntimeError")
        self.assertEqual([call[0] for call in self.backend.calls], ["inspect"])

    def test_remove_error_is_reported_without_claiming_success(self):
        self.backend.fail_remove = True
        report = self.execute()
        self.assertEqual(report.failed_id, self.container_id)
        self.assertEqual(report.reason, "remove_or_confirmation_failed:RuntimeError")
        self.assertEqual(report.removed_ids, ())

    def test_confirmed_removal_requires_durable_audit_confirmation(self):
        report = execute_approved_orphan_cleanup(
            self.plan, self.backend,
            approved_container_ids=[self.container_id],
            before_remove=lambda candidate: True,
            after_remove=lambda candidate: False,
            now_epoch=self.now,
        )
        self.assertEqual(report.removed_ids, (self.container_id,))
        self.assertEqual(report.failed_id, self.container_id)
        self.assertEqual(report.reason, "removal_confirmed_but_audit_not_confirmed")

    def test_removal_must_be_confirmed_by_a_second_inspection(self):
        self.backend.keep_after_remove = True
        report = self.execute()
        self.assertEqual(report.failed_id, self.container_id)
        self.assertEqual(report.reason, "removal_not_confirmed")
        self.assertEqual(report.removed_ids, ())

    def test_approval_cannot_name_a_container_outside_the_plan(self):
        with self.assertRaises(DockerOrphanCleanupError):
            execute_approved_orphan_cleanup(
                self.plan, self.backend,
                approved_container_ids=["b" * 64],
                before_remove=lambda candidate: True,
                after_remove=lambda candidate: True,
                now_epoch=self.now,
            )
        self.assertEqual(self.backend.calls, [])

    def test_duplicate_approval_ids_are_rejected(self):
        with self.assertRaises(DockerOrphanCleanupError):
            execute_approved_orphan_cleanup(
                self.plan, self.backend,
                approved_container_ids=[self.container_id, self.container_id],
                before_remove=lambda candidate: True,
                after_remove=lambda candidate: True,
                now_epoch=self.now,
            )
        self.assertEqual(self.backend.calls, [])

    def test_duplicate_execution_ids_in_plan_are_rejected(self):
        original = self.plan.candidates[0]
        duplicate = type(original)(
            "b" * 64, original.execution_id, original.age_seconds, original.reason,
        )
        duplicated_plan = type(self.plan)(
            self.plan.daemon_id, True, (original, duplicate),
            self.plan.rejected, (),
        )
        with self.assertRaises(DockerOrphanCleanupError):
            execute_approved_orphan_cleanup(
                duplicated_plan, self.backend,
                approved_container_ids=[self.container_id, duplicate.container_id],
                before_remove=lambda candidate: True,
                after_remove=lambda candidate: True,
                now_epoch=self.now,
            )
        self.assertEqual(self.backend.calls, [])

    def test_wrong_daemon_identity_is_rejected_before_inspection(self):
        self.backend.daemon_id = "other-daemon"
        with self.assertRaises(DockerOrphanCleanupError):
            self.execute()
        self.assertEqual(self.backend.calls, [])

    def test_missing_approval_gate_is_rejected_before_inspection(self):
        with self.assertRaises(DockerOrphanCleanupError):
            execute_approved_orphan_cleanup(
                self.plan, self.backend,
                approved_container_ids=[self.container_id],
                before_remove=None,
                after_remove=lambda candidate: True,
                now_epoch=self.now,
            )
        self.assertEqual(self.backend.calls, [])


if __name__ == "__main__":
    unittest.main()
