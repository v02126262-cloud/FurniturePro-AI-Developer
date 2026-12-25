import tempfile
import unittest
from pathlib import Path

from orchestrator.github_issue_source import IssueBatch, IssueTask, RejectedIssue
from orchestrator.issue_ingestion import ingest_issue_batch
from orchestrator.task_queue import SQLiteTaskQueue
from orchestrator.task_contract import parse_task


class IssueIngestionTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.queue = SQLiteTaskQueue(Path(self.temp.name) / "queue.sqlite")
        self.spec = parse_task({
            "project": "AI Developer",
            "task": "Prepare a bounded implementation plan",
            "allowed_paths": ["orchestrator/plan.py", "tests/test_plan.py"],
        })

    def tearDown(self):
        self.queue.close()
        self.temp.cleanup()

    def batch(self, spec=None):
        issue = IssueTask(
            issue_number=42,
            title="AI task: plan feature",
            html_url="https://github.com/example/repo/issues/42",
            task=spec or self.spec,
        )
        rejected = RejectedIssue(43, "AI task: invalid", "Invalid form.")
        return IssueBatch((issue,), (rejected,))

    def test_ingests_once_and_is_idempotent(self):
        first = ingest_issue_batch(self.batch(), self.queue)
        second = ingest_issue_batch(self.batch(), self.queue)
        self.assertEqual(first.added, (42,))
        self.assertEqual(second.already_present, (42,))
        self.assertEqual(self.queue.get("gh-42").spec, self.spec)

    def test_changed_issue_body_does_not_overwrite_existing_task(self):
        ingest_issue_batch(self.batch(), self.queue)
        changed = parse_task({
            "project": "AI Developer",
            "task": "A materially different task",
            "allowed_paths": ["orchestrator/plan.py"],
        })
        report = ingest_issue_batch(self.batch(changed), self.queue)
        self.assertEqual(report.conflicts[0].issue_number, 42)
        self.assertEqual(self.queue.get("gh-42").spec, self.spec)

    def test_rejected_issues_are_preserved_without_enqueue(self):
        report = ingest_issue_batch(IssueBatch((), self.batch().rejected), self.queue)
        self.assertEqual(len(report.rejected), 1)
        self.assertIsNone(self.queue.get("gh-42"))

    def test_requires_expected_batch_and_queue_types(self):
        with self.assertRaises(TypeError):
            ingest_issue_batch({}, self.queue)
        with self.assertRaises(TypeError):
            ingest_issue_batch(self.batch(), object())


if __name__ == "__main__":
    unittest.main()
