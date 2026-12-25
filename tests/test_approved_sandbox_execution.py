import tempfile
import unittest
from pathlib import Path

from orchestrator.approvals import ApprovalError, ApprovalStage, SQLiteApprovalLedger
from orchestrator.docker_container_lifecycle import DockerLifecycleError
from orchestrator.docker_create_intent_journal import SQLiteDockerCreateIntentJournal
from orchestrator.process_supervisor import ProcessResult
from orchestrator.sandbox import build_sandbox_plan
from orchestrator.docker_sandbox import build_worker_execution_id
from orchestrator.sandbox_session import prepare_sandbox_session
from orchestrator.approved_sandbox_execution import execute_approved_sandbox_session
from orchestrator.task_contract import TaskSpec
from orchestrator.task_queue import LeaseClaim


class FakeProbe:
    docker_endpoint = "unix:///run/user/1000/docker.sock"

    def __init__(self, image):
        self.image = image
        self.info_calls = 0
        self.mutate_on_call = None
        self.mutate_path = None

    def daemon_info(self):
        self.info_calls += 1
        if self.mutate_on_call == self.info_calls:
            self.mutate_path.write_text("# tampered after daemon preflight\\n", encoding="utf-8")
        return {
            "ID": "PINNED-ROOTLESS-DAEMON",
            "ServerVersion": "27.5.1",
            "SecurityOptions": ["name=rootless"],
        }

    def inspect_image(self, immutable_reference):
        if immutable_reference != self.image:
            raise AssertionError("Unexpected image reference.")
        return {"RepoDigests": [self.image]}


class FakeBackend:
    docker_endpoint = "unix:///run/user/1000/docker.sock"

    def __init__(self):
        self.calls = []

    def create(self, invocation, timeout_seconds):
        self.calls.append("create")
        return "a" * 64

    def start(self, container_id, timeout_seconds):
        self.calls.append("start")

    def wait(self, container_id, timeout_seconds):
        self.calls.append("wait")
        return 0

    def logs(self, container_id, timeout_seconds, output_limit_bytes):
        self.calls.append("logs")
        return ProcessResult(0, b"ok", b"", 2, False, False, False)

    def stop(self, container_id, timeout_seconds):
        self.calls.append("stop")

    def remove(self, container_id, timeout_seconds):
        self.calls.append("remove")


class FailingCreateBackend(FakeBackend):
    def create(self, invocation, timeout_seconds):
        self.calls.append("create")
        raise TimeoutError("simulated lost create response")


class ApprovedSandboxExecutionTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.source = self.root / "source"
        (self.source / "tests").mkdir(parents=True)
        (self.source / "tests" / "test_app.py").write_text("print('ok')\\n", encoding="utf-8")
        self.spec = TaskSpec("Run isolated tests", "AI Developer", ("tests/test_app.py",))
        self.plan = build_sandbox_plan(
            self.spec, "approved-run-1", ("python", "-m", "unittest"),
            ("tests/test_app.py",), timeout_seconds=60, memory_mb=128,
        )
        self.image = "registry.example/ai-sandbox@sha256:" + "a" * 64
        self.db = self.root / "approvals.sqlite"

    def tearDown(self):
        self.temp.cleanup()

    def prepare_approved(self, ledger):
        session = prepare_sandbox_session(
            self.spec, self.plan, str(self.source), self.image,
            execution_id=build_worker_execution_id(self.plan.task_id, 4),
        )
        ledger.record_decision(
            self.plan.task_id, ApprovalStage.SANDBOX_EXECUTION,
            "human-reviewer", session.manifest.approval_fingerprint, True,
        )
        return session

    def test_executes_only_after_precreate_gate_and_audits_then_cleans(self):
        with SQLiteApprovalLedger(self.db) as ledger:
            session = self.prepare_approved(ledger)
            staged = Path(session.workspace_root)
            probe = FakeProbe(self.image)
            backend = FakeBackend()
            result = execute_approved_sandbox_session(
                session, ledger, probe, backend,
                expected_daemon_id="PINNED-ROOTLESS-DAEMON",
                expected_docker_endpoint="unix:///run/user/1000/docker.sock",
            )
            self.assertTrue(result.accepted)
            self.assertEqual(result.execution_id, build_worker_execution_id(self.plan.task_id, 4))
            self.assertEqual(result.audit.changed_files, ())
            self.assertTrue(result.container.removed)
            self.assertEqual(backend.calls, ["create", "start", "wait", "logs", "remove"])
            self.assertGreaterEqual(probe.info_calls, 4)
            self.assertFalse(staged.exists())

    def test_approved_execution_persists_intent_and_binds_create_response(self):
        claim = LeaseClaim(
            self.plan.task_id, "worker-a", 4, "2026-12-25T10:00:00+00:00",
        )
        with SQLiteApprovalLedger(self.db) as ledger:
            session = prepare_sandbox_session(
                self.spec, self.plan, str(self.source), self.image, lease_claim=claim,
            )
            ledger.record_decision(
                self.plan.task_id, ApprovalStage.SANDBOX_EXECUTION,
                "human-reviewer", session.manifest.approval_fingerprint, True,
            )
            with SQLiteDockerCreateIntentJournal(self.root / "create-intents.sqlite") as journal:
                result = execute_approved_sandbox_session(
                    session, ledger, FakeProbe(self.image), FakeBackend(),
                    expected_daemon_id="PINNED-ROOTLESS-DAEMON",
                    expected_docker_endpoint="unix:///run/user/1000/docker.sock",
                    lease_claim=claim, create_intent_journal=journal,
                )
                intent = journal.get(result.execution_id)
                self.assertEqual(intent.state, "bound")
                self.assertEqual(intent.container_id, "a" * 64)

    def test_lost_create_response_marks_intent_ambiguous_without_cleanup(self):
        claim = LeaseClaim(
            self.plan.task_id, "worker-a", 5, "2026-12-25T10:00:00+00:00",
        )
        with SQLiteApprovalLedger(self.db) as ledger:
            session = prepare_sandbox_session(
                self.spec, self.plan, str(self.source), self.image, lease_claim=claim,
            )
            staged = Path(session.workspace_root)
            ledger.record_decision(
                self.plan.task_id, ApprovalStage.SANDBOX_EXECUTION,
                "human-reviewer", session.manifest.approval_fingerprint, True,
            )
            backend = FailingCreateBackend()
            with SQLiteDockerCreateIntentJournal(self.root / "ambiguous-intents.sqlite") as journal:
                with self.assertRaises(DockerLifecycleError):
                    execute_approved_sandbox_session(
                        session, ledger, FakeProbe(self.image), backend,
                        expected_daemon_id="PINNED-ROOTLESS-DAEMON",
                        expected_docker_endpoint="unix:///run/user/1000/docker.sock",
                        lease_claim=claim, create_intent_journal=journal,
                    )
                intent = journal.get(build_worker_execution_id(self.plan.task_id, 5))
                self.assertEqual(intent.state, "ambiguous")
                self.assertIsNone(intent.container_id)
                self.assertEqual(backend.calls, ["create"])
                self.assertFalse(staged.exists())

    def test_journal_requires_matching_original_lease_claim(self):
        claim = LeaseClaim(
            self.plan.task_id, "worker-a", 6, "2026-12-25T10:00:00+00:00",
        )
        with SQLiteApprovalLedger(self.db) as ledger:
            session = self.prepare_approved(ledger)
            staged = Path(session.workspace_root)
            backend = FakeBackend()
            with SQLiteDockerCreateIntentJournal(self.root / "mismatch.sqlite") as journal:
                with self.assertRaises(ValueError):
                    execute_approved_sandbox_session(
                        session, ledger, FakeProbe(self.image), backend,
                        expected_daemon_id="PINNED-ROOTLESS-DAEMON",
                        expected_docker_endpoint="unix:///run/user/1000/docker.sock",
                        lease_claim=claim, create_intent_journal=journal,
                    )
                self.assertEqual(backend.calls, [])
                self.assertFalse(staged.exists())

    def test_mismatched_probe_and_cli_socket_blocks_before_docker(self):
        with SQLiteApprovalLedger(self.db) as ledger:
            session = self.prepare_approved(ledger)
            staged = Path(session.workspace_root)
            backend = FakeBackend()
            backend.docker_endpoint = "unix:///run/user/1001/docker.sock"
            with self.assertRaises(RuntimeError):
                execute_approved_sandbox_session(
                    session, ledger, FakeProbe(self.image), backend,
                    expected_daemon_id="PINNED-ROOTLESS-DAEMON",
                    expected_docker_endpoint="unix:///run/user/1000/docker.sock",
                )
            self.assertEqual(backend.calls, [])
            self.assertFalse(staged.exists())

    def test_execution_rejects_legacy_task_scoped_identity(self):
        with SQLiteApprovalLedger(self.db) as ledger:
            session = prepare_sandbox_session(
                self.spec, self.plan, str(self.source), self.image,
            )
            staged = Path(session.workspace_root)
            ledger.record_decision(
                self.plan.task_id, ApprovalStage.SANDBOX_EXECUTION,
                "human-reviewer", session.manifest.approval_fingerprint, True,
            )
            backend = FakeBackend()
            with self.assertRaisesRegex(RuntimeError, "per-attempt execution ID"):
                execute_approved_sandbox_session(
                    session, ledger, FakeProbe(self.image), backend,
                    expected_daemon_id="PINNED-ROOTLESS-DAEMON",
                    expected_docker_endpoint="unix:///run/user/1000/docker.sock",
                )
            self.assertEqual(backend.calls, [])
            self.assertFalse(staged.exists())

    def test_missing_approval_prevents_docker_and_cleans_session(self):
        with SQLiteApprovalLedger(self.db) as ledger:
            session = prepare_sandbox_session(
                self.spec, self.plan, str(self.source), self.image,
                execution_id=build_worker_execution_id(self.plan.task_id, 5),
            )
            staged = Path(session.workspace_root)
            backend = FakeBackend()
            with self.assertRaises(ApprovalError):
                execute_approved_sandbox_session(
                    session, ledger, FakeProbe(self.image), backend,
                    expected_daemon_id="PINNED-ROOTLESS-DAEMON",
                    expected_docker_endpoint="unix:///run/user/1000/docker.sock",
                )
            self.assertEqual(backend.calls, [])
            self.assertFalse(staged.exists())

    def test_changed_staged_file_after_approval_blocks_execution(self):
        with SQLiteApprovalLedger(self.db) as ledger:
            session = self.prepare_approved(ledger)
            staged = Path(session.workspace_root)
            (staged / "tests" / "test_app.py").write_text("# tampered\\n", encoding="utf-8")
            backend = FakeBackend()
            with self.assertRaises(ApprovalError):
                execute_approved_sandbox_session(
                    session, ledger, FakeProbe(self.image), backend,
                    expected_daemon_id="PINNED-ROOTLESS-DAEMON",
                    expected_docker_endpoint="unix:///run/user/1000/docker.sock",
                )
            self.assertEqual(backend.calls, [])
            self.assertFalse(staged.exists())

    def test_final_precreate_recheck_catches_content_change_after_preflight(self):
        with SQLiteApprovalLedger(self.db) as ledger:
            session = self.prepare_approved(ledger)
            staged = Path(session.workspace_root)
            probe = FakeProbe(self.image)
            # Initial preflight performs two daemon_info calls; mutate during
            # the final pre-create preflight, before its approval fingerprint check.
            probe.mutate_on_call = 4
            probe.mutate_path = staged / "tests" / "test_app.py"
            backend = FakeBackend()
            with self.assertRaises(DockerLifecycleError):
                execute_approved_sandbox_session(
                    session, ledger, probe, backend,
                    expected_daemon_id="PINNED-ROOTLESS-DAEMON",
                    expected_docker_endpoint="unix:///run/user/1000/docker.sock",
                )
            self.assertEqual(backend.calls, [])
            self.assertFalse(staged.exists())


if __name__ == "__main__":
    unittest.main()
