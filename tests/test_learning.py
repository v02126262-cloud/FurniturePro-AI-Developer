import sqlite3
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path

from orchestrator.learning import (
    EvidenceKind, LearningError, LessonDecision, SQLiteLearningLedger,
)

DIGEST = "a" * 64
NOW = datetime(2026, 12, 19, 0, 0, tzinfo=timezone.utc)


class SQLiteLearningLedgerTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.path = Path(self.temp.name) / "learning.sqlite3"

    def tearDown(self):
        self.temp.cleanup()

    def add_evidence(self, ledger, evidence_id="test-run-1", kind=EvidenceKind.TEST_RESULT):
        return ledger.record_evidence(
            evidence_id, "task-1", "qa-artifact-1", kind, "ci-run-123",
            DIGEST, "pytest-v1", "local-test-runner", observed_at=NOW,
        )

    def propose(self, ledger, lesson_id="lesson-1", evidence=("test-run-1",)):
        return ledger.propose_lesson(
            lesson_id, "python.testing", "Always assert the failure path explicitly.",
            0.8, evidence, created_at=NOW,
        )

    def test_evidence_and_candidate_persist_but_candidate_is_not_active(self):
        with SQLiteLearningLedger(self.path) as ledger:
            self.add_evidence(ledger)
            candidate = self.propose(ledger)
            self.assertEqual(candidate.evidence_ids, ("test-run-1",))
            self.assertEqual(ledger.candidates(), (candidate,))
            self.assertEqual(ledger.approved_lessons(), ())
        with SQLiteLearningLedger(self.path) as reopened:
            self.assertEqual(len(reopened.candidates()), 1)
            self.assertEqual(reopened.approved_lessons(), ())

    def test_only_explicit_human_acceptance_promotes_candidate(self):
        with SQLiteLearningLedger(self.path) as ledger:
            self.add_evidence(ledger)
            candidate = self.propose(ledger)
            ledger.decide_human(
                candidate.lesson_id, "human-reviewer", LessonDecision.ACCEPT,
                "Repeated in independent CI runs.", decided_at=NOW,
            )
            self.assertEqual(ledger.approved_lessons("python.testing"), (candidate,))

    def test_later_rejection_removes_lesson_from_approved_view(self):
        with SQLiteLearningLedger(self.path) as ledger:
            self.add_evidence(ledger)
            candidate = self.propose(ledger)
            ledger.decide_human(candidate.lesson_id, "reviewer", LessonDecision.ACCEPT, "Verified")
            ledger.decide_human(candidate.lesson_id, "reviewer", LessonDecision.REJECT, "Contradicted")
            self.assertEqual(ledger.approved_lessons(), ())

    def test_model_critique_can_be_recorded_but_does_not_promote_itself(self):
        with SQLiteLearningLedger(self.path) as ledger:
            self.add_evidence(ledger, kind=EvidenceKind.MODEL_CRITIQUE)
            self.propose(ledger)
            self.assertEqual(ledger.approved_lessons(), ())

    def test_unknown_evidence_is_rejected(self):
        with SQLiteLearningLedger(self.path) as ledger:
            with self.assertRaises(LearningError):
                self.propose(ledger, evidence=("missing-evidence",))

    def test_evidence_id_cannot_be_overwritten(self):
        with SQLiteLearningLedger(self.path) as ledger:
            self.add_evidence(ledger)
            with self.assertRaises(LearningError):
                self.add_evidence(ledger)

    def test_duplicate_lesson_content_is_rejected(self):
        with SQLiteLearningLedger(self.path) as ledger:
            self.add_evidence(ledger)
            self.propose(ledger)
            with self.assertRaises(LearningError):
                self.propose(ledger, lesson_id="lesson-2")

    def test_invalid_confidence_and_naive_time_are_rejected(self):
        with SQLiteLearningLedger(self.path) as ledger:
            self.add_evidence(ledger)
            with self.assertRaises(LearningError):
                ledger.propose_lesson("bad-1", "scope", "lesson", True, ("test-run-1",))
            with self.assertRaises(LearningError):
                ledger.record_evidence(
                    "bad-2", "task-1", "artifact", EvidenceKind.TEST_RESULT,
                    "source", DIGEST, "v1", observed_at=datetime(2026, 12, 19),
                )

    def test_unknown_candidate_cannot_be_approved(self):
        with SQLiteLearningLedger(self.path) as ledger:
            with self.assertRaises(LearningError):
                ledger.decide_human("missing", "reviewer", LessonDecision.ACCEPT, "No evidence")

    def test_ledger_events_are_append_only(self):
        with SQLiteLearningLedger(self.path) as ledger:
            self.add_evidence(ledger)
            self.propose(ledger)
            ledger.decide_human("lesson-1", "reviewer", LessonDecision.ACCEPT, "Verified")
        with sqlite3.connect(self.path) as connection:
            for table, column in (
                ("learning_evidence", "source_id"),
                ("candidate_lessons", "lesson"),
                ("lesson_decisions", "rationale"),
            ):
                with self.assertRaises(sqlite3.IntegrityError):
                    connection.execute(f"UPDATE {table} SET {column}='tampered'")
                with self.assertRaises(sqlite3.IntegrityError):
                    connection.execute(f"DELETE FROM {table}")


if __name__ == "__main__":
    unittest.main()
