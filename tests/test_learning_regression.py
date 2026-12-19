import json
import tempfile
import unittest
from pathlib import Path

from orchestrator.learning import EvidenceKind, LessonDecision, SQLiteLearningLedger
from orchestrator.learning_regression import (
    FORMAT_VERSION, build_approved_lesson_dataset, dataset_to_json,
)


class ApprovedLessonRegressionTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.path = Path(self.temp.name) / "learning.sqlite3"

    def tearDown(self):
        self.temp.cleanup()

    def add_lesson(self, ledger, suffix, scope="python.testing"):
        digest = suffix * 64
        ledger.record_evidence(
            "evidence-" + suffix, "task-" + suffix, "artifact-" + suffix,
            EvidenceKind.TEST_RESULT, "ci-" + suffix, digest, "pytest-v1", "local",
        )
        lesson = ledger.propose_lesson(
            "lesson-" + suffix, scope, "Keep regression cases deterministic for " + suffix + ".",
            0.9, ("evidence-" + suffix,),
        )
        return lesson

    def test_only_latest_human_accepted_lessons_are_exported(self):
        with SQLiteLearningLedger(self.path) as ledger:
            accepted = self.add_lesson(ledger, "a")
            rejected = self.add_lesson(ledger, "b")
            pending = self.add_lesson(ledger, "c")
            ledger.decide_human(accepted.lesson_id, "reviewer", LessonDecision.ACCEPT, "Verified")
            ledger.decide_human(rejected.lesson_id, "reviewer", LessonDecision.ACCEPT, "Initially accepted")
            ledger.decide_human(rejected.lesson_id, "reviewer", LessonDecision.REJECT, "Contradicted")
            dataset = build_approved_lesson_dataset(ledger)
            self.assertEqual(len(dataset.cases), 1)
            self.assertEqual(dataset.cases[0].lesson_digest, accepted.lesson_digest)
            self.assertNotIn(pending.lesson_id, [case.case_id for case in dataset.cases])

    def test_dataset_is_deterministic_and_digest_bound(self):
        with SQLiteLearningLedger(self.path) as ledger:
            lesson = self.add_lesson(ledger, "d")
            ledger.decide_human(lesson.lesson_id, "reviewer", LessonDecision.ACCEPT, "Verified")
            first = build_approved_lesson_dataset(ledger)
            second = build_approved_lesson_dataset(ledger)
            self.assertEqual(first, second)
            encoded = dataset_to_json(first)
            self.assertEqual(encoded, dataset_to_json(second))
            parsed = json.loads(encoded)
            self.assertEqual(parsed["format_version"], FORMAT_VERSION)
            self.assertEqual(parsed["dataset_digest"], first.dataset_digest)

    def test_scope_filter_only_exports_matching_approved_lessons(self):
        with SQLiteLearningLedger(self.path) as ledger:
            one = self.add_lesson(ledger, "e", "python.testing")
            two = self.add_lesson(ledger, "f", "security.review")
            ledger.decide_human(one.lesson_id, "reviewer", LessonDecision.ACCEPT, "Verified")
            ledger.decide_human(two.lesson_id, "reviewer", LessonDecision.ACCEPT, "Verified")
            dataset = build_approved_lesson_dataset(ledger, "security.review")
            self.assertEqual([case.scope for case in dataset.cases], ["security.review"])


if __name__ == "__main__":
    unittest.main()
