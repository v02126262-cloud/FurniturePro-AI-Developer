from datetime import datetime, timezone
import hashlib
import sqlite3
import tempfile
import unittest
from pathlib import Path

from orchestrator.learning import (
    EvidenceKind, LessonDecision, SQLiteLearningLedger,
)
from orchestrator.learning_playbook_versions import (
    PlaybookError, ReleaseDecision, SQLiteLearningPlaybookStore,
)


class LearningPlaybookVersionTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.ledger = SQLiteLearningLedger(str(Path(self.temp.name) / "learning.sqlite"))
        self.store = SQLiteLearningPlaybookStore(self.ledger)
        self.now = datetime(2026, 12, 22, 6, 0, tzinfo=timezone.utc)

    def tearDown(self):
        self.ledger.close()
        self.temp.cleanup()

    def add_approved_lesson(self, lesson_id, text):
        evidence_ids = (lesson_id + "-test", lesson_id + "-review")
        for index, (evidence_id, kind) in enumerate(zip(
            evidence_ids, (EvidenceKind.TEST_RESULT, EvidenceKind.HUMAN_REVIEW),
        )):
            source = lesson_id + "-source-" + str(index)
            digest = hashlib.sha256((source + text).encode("utf-8")).hexdigest()
            self.ledger.record_evidence(
                evidence_id, lesson_id + "-task-" + str(index),
                lesson_id + "-artifact-" + str(index), kind, source, digest,
                "test-evaluator-v1", observed_at=self.now,
            )
        candidate = self.ledger.propose_lesson(
            lesson_id, "python", text, 0.9, evidence_ids, created_at=self.now,
        )
        self.ledger.decide_human(
            lesson_id, "human-reviewer", LessonDecision.ACCEPT,
            "Evidence reviewed and accepted.", decided_at=self.now,
        )
        return candidate

    def test_publish_requires_exact_human_approval_and_creates_immutable_version(self):
        self.add_approved_lesson("lesson-one", "Validate input before parsing.")
        proposal = self.store.prepare_release("python")
        with self.assertRaises(PlaybookError):
            self.store.publish(
                proposal, expected_revision=0, actor_id="publisher",
                idempotency_key="publish:missing-approval",
            )
        self.store.record_decision(
            proposal, "release-reviewer", ReleaseDecision.APPROVE,
            "Exact snapshot approved.", decided_at=self.now,
        )
        first = self.store.publish(
            proposal, expected_revision=0, actor_id="publisher",
            idempotency_key="publish:python:v1", now=self.now,
        )
        self.assertEqual(first.revision, 1)
        self.assertEqual(len(first.entries), 1)
        replay = self.store.publish(
            proposal, expected_revision=0, actor_id="retry",
            idempotency_key="publish:python:v1", now=self.now,
        )
        self.assertEqual(replay, first)
        with self.assertRaises(sqlite3.IntegrityError):
            self.ledger._connection.execute(
                "UPDATE learning_playbook_versions SET actor_id='tampered' WHERE version_id=?",
                (first.version_id,),
            )
        self.ledger._connection.rollback()

    def test_new_release_and_rollback_create_new_versions_without_mutating_history(self):
        first_lesson = self.add_approved_lesson("lesson-one", "Validate input before parsing.")
        first_proposal = self.store.prepare_release("python")
        self.store.record_decision(
            first_proposal, "reviewer", ReleaseDecision.APPROVE, "Approve v1.",
            decided_at=self.now,
        )
        first = self.store.publish(
            first_proposal, expected_revision=0, actor_id="publisher",
            idempotency_key="publish:v1", now=self.now,
        )

        self.add_approved_lesson("lesson-two", "Use explicit bounded timeouts.")
        second_proposal = self.store.prepare_release("python")
        self.store.record_decision(
            second_proposal, "reviewer", ReleaseDecision.APPROVE, "Approve v2.",
            decided_at=self.now,
        )
        second = self.store.publish(
            second_proposal, expected_revision=1, actor_id="publisher",
            idempotency_key="publish:v2", now=self.now,
        )
        self.assertEqual(second.revision, 2)
        self.assertEqual(len(second.entries), 2)

        rollback = self.store.prepare_rollback("python", first.version_id)
        self.store.record_decision(
            rollback, "rollback-reviewer", ReleaseDecision.APPROVE,
            "Restore previously approved playbook.", decided_at=self.now,
        )
        restored = self.store.publish(
            rollback, expected_revision=2, actor_id="operator",
            idempotency_key="rollback:to-v1", now=self.now,
        )
        active = self.store.active("python")
        self.assertEqual(restored.revision, 3)
        self.assertEqual(restored.source_version_id, first.version_id)
        self.assertEqual(active, restored)
        self.assertEqual(active.entries, first.entries)
        self.assertEqual(self.store.version(first.version_id), first)
        self.assertEqual(
            [event["event_type"] for event in self.store.events("python")],
            ["publish", "publish", "rollback"],
        )

    def test_latest_rejected_release_decision_blocks_publish(self):
        self.add_approved_lesson("lesson-one", "Validate input before parsing.")
        proposal = self.store.prepare_release("python")
        self.store.record_decision(
            proposal, "reviewer", ReleaseDecision.APPROVE, "Initially approved.",
            decided_at=self.now,
        )
        self.store.record_decision(
            proposal, "reviewer", ReleaseDecision.REJECT, "Reconsidered and rejected.",
            decided_at=self.now,
        )
        with self.assertRaises(PlaybookError):
            self.store.publish(
                proposal, expected_revision=0, actor_id="publisher",
                idempotency_key="publish:rejected",
            )
        self.assertIsNone(self.store.active("python"))

    def test_stale_release_proposal_is_rejected_after_approved_lessons_change(self):
        self.add_approved_lesson("lesson-one", "Validate input before parsing.")
        proposal = self.store.prepare_release("python")
        self.store.record_decision(
            proposal, "reviewer", ReleaseDecision.APPROVE, "Approve old snapshot.",
            decided_at=self.now,
        )
        self.add_approved_lesson("lesson-two", "Use explicit bounded timeouts.")
        with self.assertRaises(PlaybookError):
            self.store.publish(
                proposal, expected_revision=0, actor_id="publisher",
                idempotency_key="publish:stale",
            )
        self.assertIsNone(self.store.active("python"))

    def test_active_playbook_fails_closed_when_lesson_is_later_rejected(self):
        self.add_approved_lesson("lesson-one", "Validate input before parsing.")
        proposal = self.store.prepare_release("python")
        self.store.record_decision(
            proposal, "reviewer", ReleaseDecision.APPROVE, "Approve release.",
            decided_at=self.now,
        )
        version = self.store.publish(
            proposal, expected_revision=0, actor_id="publisher",
            idempotency_key="publish:revoke-test",
        )
        self.assertEqual(self.store.active("python"), version)
        self.ledger.decide_human(
            "lesson-one", "human-reviewer", LessonDecision.REJECT,
            "New review revoked this lesson.", decided_at=self.now,
        )
        with self.assertRaises(PlaybookError):
            self.store.active("python")
        with self.assertRaises(PlaybookError):
            self.store.prepare_rollback("python", version.version_id)

    def test_rollback_cannot_cross_scope_and_head_revision_is_fenced(self):
        self.add_approved_lesson("lesson-one", "Validate input before parsing.")
        proposal = self.store.prepare_release("python")
        self.store.record_decision(
            proposal, "reviewer", ReleaseDecision.APPROVE, "Approve.",
            decided_at=self.now,
        )
        first = self.store.publish(
            proposal, expected_revision=0, actor_id="publisher",
            idempotency_key="publish:initial",
        )
        with self.assertRaises(PlaybookError):
            self.store.prepare_rollback("other-scope", first.version_id)
        with self.assertRaises(PlaybookError):
            self.store.publish(
                proposal, expected_revision=0, actor_id="publisher",
                idempotency_key="publish:stale-head",
            )


    def test_rollback_idempotency_key_is_bound_to_exact_source_version(self):
        self.add_approved_lesson("lesson-one", "Validate input before parsing.")
        first_proposal = self.store.prepare_release("python")
        self.store.record_decision(
            first_proposal, "reviewer", ReleaseDecision.APPROVE, "Approve v1.",
            decided_at=self.now,
        )
        first = self.store.publish(
            first_proposal, expected_revision=0, actor_id="publisher",
            idempotency_key="publish:rollback-source:v1", now=self.now,
        )

        self.add_approved_lesson("lesson-two", "Use explicit bounded timeouts.")
        second_proposal = self.store.prepare_release("python")
        self.store.record_decision(
            second_proposal, "reviewer", ReleaseDecision.APPROVE, "Approve v2.",
            decided_at=self.now,
        )
        self.store.publish(
            second_proposal, expected_revision=1, actor_id="publisher",
            idempotency_key="publish:rollback-source:v2", now=self.now,
        )

        rollback_first = self.store.prepare_rollback("python", first.version_id)
        self.store.record_decision(
            rollback_first, "reviewer", ReleaseDecision.APPROVE, "Restore v1.",
            decided_at=self.now,
        )
        restored = self.store.publish(
            rollback_first, expected_revision=2, actor_id="operator",
            idempotency_key="rollback:reused-key", now=self.now,
        )
        self.assertEqual(restored.source_version_id, first.version_id)

        rollback_restored = self.store.prepare_rollback("python", restored.version_id)
        self.store.record_decision(
            rollback_restored, "reviewer", ReleaseDecision.APPROVE,
            "Restore the equivalent snapshot from its new version.", decided_at=self.now,
        )
        with self.assertRaisesRegex(PlaybookError, "different rollback source"):
            self.store.publish(
                rollback_restored, expected_revision=3, actor_id="operator",
                idempotency_key="rollback:reused-key", now=self.now,
            )


if __name__ == "__main__":
    unittest.main()
