import sqlite3
import tempfile
import unittest
from pathlib import Path

from orchestrator.docker_create_attempt_journal import (
    DockerCreateIntent,
    SQLiteDockerCreateAttemptJournal,
)
from orchestrator.docker_create_attempt_observations import (
    DockerCreateObservationError,
    SQLiteDockerCreateObservationJournal,
)


class DockerCreateAttemptObservationTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        root = Path(self.temp.name)
        self.base_path = root / "attempts.sqlite"
        self.observation_path = root / "observations.sqlite"
        self.intent = DockerCreateIntent(
            attempt_id="a" * 32,
            daemon_id="daemon-pinned-001",
            execution_id="task-001",
            task_id="task-001",
            worker_id="worker-a",
            lease_generation=3,
            worker_registration_generation=7,
            invocation_fingerprint="b" * 64,
            created_at=100,
        )
        self.base = SQLiteDockerCreateAttemptJournal(self.base_path)
        self.base.record_intent(self.intent)
        self.journal = SQLiteDockerCreateObservationJournal(self.observation_path)

    def tearDown(self):
        self.journal.close()
        self.base.close()
        self.temp.cleanup()

    def append(self, *, observation_id="1" * 32, candidate_ids=(),
               complete=True, daemon="daemon-pinned-001", at=101,
               source="resolver", reason="", force_ambiguous=False):
        return self.journal.append_observation(
            self.base, self.intent.attempt_id,
            observation_id=observation_id, candidate_ids=candidate_ids,
            inventory_complete=complete, observed_daemon_id=daemon,
            observed_at=at, source=source, reason=reason,
            force_ambiguous=force_ambiguous,
        )

    def test_ambiguous_first_observation_can_be_followed_by_later_match(self):
        first = self.append(complete=False, at=101, force_ambiguous=True)
        second = self.append(
            observation_id="2" * 32, candidate_ids=("c" * 64,),
            complete=True, at=102,
        )
        self.assertEqual(first.status, "ambiguous")
        self.assertEqual(second.status, "matched")
        self.assertEqual(
            self.journal.list_observations(self.intent.attempt_id),
            (first, second),
        )

    def test_not_found_observation_is_preserved_when_later_match_appears(self):
        first = self.append(at=101)
        second = self.append(
            observation_id="2" * 32, candidate_ids=("c" * 64,), at=102,
        )
        self.assertEqual(first.status, "not_found")
        self.assertEqual(second.status, "matched")
        self.assertEqual(len(self.journal.list_observations(self.intent.attempt_id)), 2)

    def test_exact_observation_replay_is_idempotent(self):
        first = self.append(complete=False, force_ambiguous=True)
        replay = self.append(complete=False, force_ambiguous=True)
        self.assertEqual(first, replay)
        self.assertEqual(len(self.journal.list_observations(self.intent.attempt_id)), 1)

    def test_observation_id_conflict_fails_closed(self):
        self.append()
        with self.assertRaisesRegex(DockerCreateObservationError, "different evidence"):
            self.append(candidate_ids=("c" * 64,))

    def test_observation_rows_are_immutable(self):
        self.append()
        with self.assertRaisesRegex(sqlite3.IntegrityError, "immutable"):
            self.journal._db.execute(
                "UPDATE docker_create_attempt_observations SET reason='rewritten' "
                "WHERE observation_id=?", ("1" * 32,),
            )
        with self.assertRaisesRegex(sqlite3.IntegrityError, "immutable"):
            self.journal._db.execute(
                "DELETE FROM docker_create_attempt_observations WHERE observation_id=?",
                ("1" * 32,),
            )

    def test_daemon_change_and_partial_inventory_are_ambiguous(self):
        changed = self.append(daemon="other-daemon")
        partial = self.append(
            observation_id="2" * 32, candidate_ids=("c" * 64,),
            complete=False, at=102,
        )
        self.assertEqual(changed.status, "ambiguous")
        self.assertEqual(partial.status, "ambiguous")

    def test_multiple_candidates_are_ambiguous(self):
        result = self.append(candidate_ids=("c" * 64, "d" * 64))
        self.assertEqual(result.status, "ambiguous")

    def test_observation_requires_existing_intent(self):
        with SQLiteDockerCreateAttemptJournal(self.temp.name + "/empty.sqlite") as empty:
            with self.assertRaisesRegex(DockerCreateObservationError, "existing create intent"):
                self.journal.append_observation(
                    empty, self.intent.attempt_id,
                    observation_id="3" * 32, candidate_ids=(),
                    inventory_complete=True, observed_daemon_id="daemon-pinned-001",
                    observed_at=101, source="resolver",
                )

    def test_observation_cannot_predate_intent(self):
        with self.assertRaisesRegex(DockerCreateObservationError, "cannot predate"):
            self.append(at=99)

    def test_reopen_preserves_history_and_verifies_evidence_digest(self):
        first = self.append(complete=False, force_ambiguous=True)
        self.journal.close()
        self.journal = SQLiteDockerCreateObservationJournal(self.observation_path)
        self.assertEqual(self.journal.list_observations(self.intent.attempt_id), (first,))

    def test_invalid_candidate_and_source_are_rejected(self):
        with self.assertRaises(DockerCreateObservationError):
            self.append(candidate_ids=("short",))
        with self.assertRaises(DockerCreateObservationError):
            self.append(observation_id="4" * 32, source="docker-mutator")


if __name__ == "__main__":
    unittest.main()
