import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path

from orchestrator.docker_create_attempt_journal import (
    DockerCreateIntent, SQLiteDockerCreateAttemptJournal,
)
from orchestrator.docker_create_attempt_recovery import (
    ATTEMPT_LABEL, LEASE_GENERATION_LABEL, TASK_LABEL, WORKER_GENERATION_LABEL,
    WORKER_LABEL, resolve_docker_create_attempt,
)


class FakeDockerProbe:
    def __init__(self, summaries, inspected, daemon_ids=None):
        self.summaries = summaries
        self.inspected = inspected
        self.daemon_ids = list(daemon_ids or ["daemon-A", "daemon-A", "daemon-A"])
        self.daemon_calls = 0

    def daemon_info(self):
        index = min(self.daemon_calls, len(self.daemon_ids) - 1)
        value = self.daemon_ids[index]
        self.daemon_calls += 1
        return {"ID": value}

    def list_containers(self, *, all_containers=True, limit=100):
        return self.summaries

    def inspect_container(self, container_id):
        return self.inspected[container_id]


class DockerCreateAttemptRecoveryTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.path = Path(self.temp.name) / "attempt.sqlite"
        self.attempt_id = "a" * 32
        self.container_id = "c" * 64
        self.created = 1_700_000_010
        self.created_iso = datetime.fromtimestamp(
            self.created, tz=timezone.utc
        ).isoformat().replace("+00:00", "Z")
        self.intent = DockerCreateIntent(
            attempt_id=self.attempt_id, daemon_id="daemon-A",
            execution_id="task-42", task_id="task-42", worker_id="worker-7",
            lease_generation=3, worker_registration_generation=8,
            invocation_fingerprint="b" * 64, created_at=1_700_000_000,
        )
        self.labels = {
            "com.furniturepro.ai-developer.managed": "true",
            "com.furniturepro.ai-developer.namespace": "worker-sandbox-v1",
            "com.furniturepro.ai-developer.execution-id": "task-42",
            ATTEMPT_LABEL: self.attempt_id,
            TASK_LABEL: "task-42",
            WORKER_LABEL: "worker-7",
            LEASE_GENERATION_LABEL: "3",
            WORKER_GENERATION_LABEL: "8",
        }
        self.summary = {
            "Id": self.container_id, "State": "created", "Created": self.created,
            "Labels": [f"{key}={value}" for key, value in self.labels.items()],
        }
        self.inspect = {
            "Id": self.container_id, "Created": self.created_iso,
            "State": {"Status": "created"}, "Config": {"Labels": dict(self.labels)},
        }

    def tearDown(self):
        self.temp.cleanup()

    def make_probe(self, summaries=None, inspected=None, daemon_ids=None):
        summaries = [self.summary] if summaries is None else summaries
        inspected = {self.container_id: self.inspect} if inspected is None else inspected
        return FakeDockerProbe(summaries, inspected, daemon_ids=daemon_ids)

    def test_resolves_one_exact_attempt_on_same_complete_daemon_inventory(self):
        with SQLiteDockerCreateAttemptJournal(self.path) as journal:
            journal.record_intent(self.intent)
            result = resolve_docker_create_attempt(
                self.make_probe(), journal, self.attempt_id,
                expected_daemon_id="daemon-A", now_epoch=1_700_000_100,
            )
            self.assertEqual(result.status, "matched")
            self.assertEqual(result.container_id, self.container_id)

    def test_recovery_resolves_persisted_intent_after_journal_reopen(self):
        with SQLiteDockerCreateAttemptJournal(self.path) as journal:
            journal.record_intent(self.intent)

        # Simulate a process restart: close and reopen the SQLite journal before
        # performing the read-only Docker inventory resolution.
        with SQLiteDockerCreateAttemptJournal(self.path) as reopened:
            result = resolve_docker_create_attempt(
                self.make_probe(), reopened, self.attempt_id,
                expected_daemon_id="daemon-A", now_epoch=1_700_000_100,
            )
            self.assertEqual(result.status, "matched")
            self.assertEqual(result.container_id, self.container_id)
            self.assertEqual(
                reopened.get_resolution(self.attempt_id), result,
            )

    def test_repeated_recovery_with_same_evidence_is_idempotent(self):
        with SQLiteDockerCreateAttemptJournal(self.path) as journal:
            journal.record_intent(self.intent)
            first = resolve_docker_create_attempt(
                self.make_probe(), journal, self.attempt_id,
                expected_daemon_id="daemon-A", now_epoch=1_700_000_100,
            )
            replay = resolve_docker_create_attempt(
                self.make_probe(), journal, self.attempt_id,
                expected_daemon_id="daemon-A", now_epoch=1_700_000_101,
            )
            self.assertEqual(replay, first)
            self.assertEqual(replay.container_id, self.container_id)

    def test_missing_attempt_label_is_not_found_only_after_complete_inventory(self):
        labels = dict(self.labels)
        labels.pop(ATTEMPT_LABEL)
        summary = dict(self.summary, Labels=[f"{k}={v}" for k, v in labels.items()])
        inspected = dict(self.inspect, Config={"Labels": labels})
        with SQLiteDockerCreateAttemptJournal(self.path) as journal:
            journal.record_intent(self.intent)
            result = resolve_docker_create_attempt(
                self.make_probe([summary], {self.container_id: inspected}),
                journal, self.attempt_id, expected_daemon_id="daemon-A",
                now_epoch=1_700_000_100,
            )
            self.assertEqual(result.status, "not_found")

    def test_multiple_attempt_matches_are_ambiguous(self):
        second_id = "d" * 64
        second_summary = dict(self.summary, Id=second_id)
        second_inspect = dict(self.inspect, Id=second_id)
        with SQLiteDockerCreateAttemptJournal(self.path) as journal:
            journal.record_intent(self.intent)
            result = resolve_docker_create_attempt(
                self.make_probe(
                    [self.summary, second_summary],
                    {self.container_id: self.inspect, second_id: second_inspect},
                ),
                journal, self.attempt_id, expected_daemon_id="daemon-A",
                now_epoch=1_700_000_100,
            )
            self.assertEqual(result.status, "ambiguous")
            self.assertIsNone(result.container_id)

    def test_attempt_label_with_mismatched_generation_is_ambiguous(self):
        labels = {**self.labels, LEASE_GENERATION_LABEL: "2"}
        summary = dict(self.summary, Labels=[f"{k}={v}" for k, v in labels.items()])
        inspected = dict(self.inspect, Config={"Labels": labels})
        with SQLiteDockerCreateAttemptJournal(self.path) as journal:
            journal.record_intent(self.intent)
            result = resolve_docker_create_attempt(
                self.make_probe([summary], {self.container_id: inspected}),
                journal, self.attempt_id, expected_daemon_id="daemon-A",
                now_epoch=1_700_000_100,
            )
            self.assertEqual(result.status, "ambiguous")
            self.assertIsNone(result.container_id)

    def test_daemon_change_between_before_and_after_inventory_is_ambiguous(self):
        with SQLiteDockerCreateAttemptJournal(self.path) as journal:
            journal.record_intent(self.intent)
            probe = self.make_probe(daemon_ids=["daemon-A", "other-daemon", "other-daemon"])
            result = resolve_docker_create_attempt(
                probe, journal, self.attempt_id,
                expected_daemon_id="daemon-A", now_epoch=1_700_000_100,
            )
            self.assertEqual(result.status, "ambiguous")
            self.assertIsNone(result.container_id)

    def test_inventory_at_ceiling_is_ambiguous_not_not_found(self):
        with SQLiteDockerCreateAttemptJournal(self.path) as journal:
            journal.record_intent(self.intent)
            result = resolve_docker_create_attempt(
                self.make_probe(), journal, self.attempt_id,
                expected_daemon_id="daemon-A", now_epoch=1_700_000_100,
                max_inventory=1,
            )
            self.assertEqual(result.status, "ambiguous")
            self.assertIsNone(result.container_id)

    def test_inspect_mismatch_is_ambiguous_not_a_candidate(self):
        wrong = dict(self.inspect, Id="e" * 64)
        with SQLiteDockerCreateAttemptJournal(self.path) as journal:
            journal.record_intent(self.intent)
            result = resolve_docker_create_attempt(
                self.make_probe(inspected={self.container_id: wrong}),
                journal, self.attempt_id, expected_daemon_id="daemon-A",
                now_epoch=1_700_000_100,
            )
            self.assertEqual(result.status, "ambiguous")
            self.assertIsNone(result.container_id)

    def test_non_created_attempt_matches_are_ambiguous(self):
        # A unique attempt label is insufficient: only Docker's initial
        # created state can establish a create-only recovery match.
        for state in ("running", "exited", "paused"):
            with self.subTest(state=state):
                with tempfile.TemporaryDirectory() as directory:
                    path = Path(directory) / "attempt.sqlite"
                    summary = dict(self.summary, State=state)
                    inspected = dict(self.inspect, State={"Status": state})
                    with SQLiteDockerCreateAttemptJournal(path) as journal:
                        journal.record_intent(self.intent)
                        result = resolve_docker_create_attempt(
                            self.make_probe([summary], {self.container_id: inspected}),
                            journal, self.attempt_id, expected_daemon_id="daemon-A",
                            now_epoch=1_700_000_100,
                        )
                        self.assertEqual(result.status, "ambiguous")
                        self.assertIsNone(result.container_id)
                        self.assertEqual(result.candidate_ids, (self.container_id,))

    def test_unavailable_or_malformed_daemon_identity_is_ambiguous_not_not_found(self):
        invalid_responses = (
            OSError("daemon identity endpoint unavailable"),
            {},
            {"ID": ""},
            {"ID": None},
            [],
        )
        for response in invalid_responses:
            with self.subTest(response=repr(response)), tempfile.TemporaryDirectory() as temp:
                path = Path(temp) / "attempt.sqlite"

                class InvalidDaemonProbe(FakeDockerProbe):
                    def daemon_info(inner_self):
                        if isinstance(response, Exception):
                            raise response
                        return response

                    def list_containers(inner_self, *, all_containers=True, limit=100):
                        raise AssertionError(
                            "inventory must not be trusted without a valid daemon identity"
                        )

                with SQLiteDockerCreateAttemptJournal(path) as journal:
                    journal.record_intent(self.intent)
                    result = resolve_docker_create_attempt(
                        InvalidDaemonProbe([], {}), journal, self.attempt_id,
                        expected_daemon_id="daemon-A", now_epoch=1_700_000_100,
                    )
                    self.assertEqual(result.status, "ambiguous")
                    self.assertIsNone(result.container_id)
                    self.assertEqual(result.candidate_ids, ())
                    self.assertFalse(result.inventory_complete)
                    self.assertEqual(result.observed_daemon_id, "unavailable")
                    self.assertEqual(journal.get_resolution(self.attempt_id), result)

    def test_changed_operator_pinned_daemon_is_ambiguous(self):
        with SQLiteDockerCreateAttemptJournal(self.path) as journal:
            journal.record_intent(self.intent)
            result = resolve_docker_create_attempt(
                self.make_probe(daemon_ids=["other-daemon"]),
                journal, self.attempt_id, expected_daemon_id="other-daemon",
                now_epoch=1_700_000_100,
            )
            self.assertEqual(result.status, "ambiguous")
            self.assertIsNone(result.container_id)


if __name__ == "__main__":
    unittest.main()
