import tempfile
from datetime import datetime, timezone
import threading
from concurrent.futures import ThreadPoolExecutor
import unittest
from pathlib import Path

from orchestrator.github_issue_source import IssueBatch, IssueTask, RejectedIssue
from orchestrator.issue_ingestion import (
    DEFAULT_REPOSITORY,
    ingest_issue_batch,
    repository_task_id,
)
from orchestrator.task_queue import SQLiteTaskQueue
from orchestrator.task_contract import parse_task
from storage_contracts import assert_issue_intake_contract


class IssueIngestionTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.path = Path(self.temp.name) / "queue.sqlite"
        self.queue = SQLiteTaskQueue(self.path)
        self.spec = parse_task({
            "project": "AI Developer",
            "task": "Prepare a bounded implementation plan",
            "allowed_paths": ["orchestrator/plan.py", "tests/test_plan.py"],
        })

    def tearDown(self):
        self.queue.close()
        self.temp.cleanup()

    def batch(self, spec=None, repository=DEFAULT_REPOSITORY, issue_number=42):
        issue = IssueTask(
            issue_number=issue_number,
            title="AI task: plan feature",
            html_url=f"https://github.com/{repository}/issues/{issue_number}",
            task=spec or self.spec,
        )
        rejected = RejectedIssue(43, "AI task: invalid", "Invalid form.")
        return IssueBatch((issue,), (rejected,))

    def test_ingests_once_and_is_idempotent_with_legacy_default_repository_id(self):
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

    def test_custom_repositories_get_distinct_stable_task_ids(self):
        first_repo = "example/repo"
        second_repo = "other/repo"
        rich_spec = parse_task({
            "project": "AI Developer",
            "task": "Preserve every accepted scheduling field",
            "allowed_paths": ["orchestrator/plan.py"],
            "required_capabilities": ["python"],
            "required_roles": ["specialist-engineer"],
            "priority": 50,
        })
        first = ingest_issue_batch(
            self.batch(rich_spec, repository=first_repo), self.queue, first_repo,
        )
        second = ingest_issue_batch(
            self.batch(repository=second_repo), self.queue, second_repo,
        )

        first_id = repository_task_id(first_repo, 42)
        second_id = repository_task_id(second_repo, 42)
        self.assertEqual(first.added, (42,))
        self.assertEqual(second.added, (42,))
        self.assertNotEqual(first_id, second_id)
        self.assertEqual(self.queue.get(first_id).spec, rich_spec)
        self.assertEqual(self.queue.get(second_id).spec, self.spec)
        self.assertEqual(
            self.queue.get(first_id).spec.required_capabilities,
            ("python",),
        )
        self.assertEqual(
            self.queue.get(first_id).spec.required_roles,
            ("specialist-engineer",),
        )
        self.assertEqual(self.queue.get(first_id).spec.priority, 50)
        self.assertEqual(
            ingest_issue_batch(
                self.batch(rich_spec, repository=first_repo), self.queue, first_repo,
            ).already_present,
            (42,),
        )

    def test_custom_repository_does_not_claim_ambiguous_legacy_task_id(self):
        self.queue.enqueue("gh-42", {
            "project": self.spec.project,
            "task": self.spec.task,
            "allowed_paths": list(self.spec.allowed_paths),
        })
        repository = "example/repo"

        report = ingest_issue_batch(
            self.batch(repository=repository), self.queue, repository,
        )

        self.assertEqual(report.added, ())
        self.assertEqual(report.already_present, ())
        self.assertEqual(len(report.conflicts), 1)
        self.assertIn("source repository cannot be proven", report.conflicts[0].reason)
        self.assertIsNone(self.queue.get(repository_task_id(repository, 42)))

    def test_concurrent_duplicate_intake_is_reported_as_already_present(self):
        repository = "example/concurrent"
        batch = self.batch(repository=repository)
        barrier = threading.Barrier(2)

        def ingest(_):
            queue = SQLiteTaskQueue(self.path)
            try:
                barrier.wait(timeout=5)
                return ingest_issue_batch(batch, queue, repository)
            finally:
                queue.close()

        with ThreadPoolExecutor(max_workers=2) as pool:
            reports = list(pool.map(ingest, range(2)))

        self.assertEqual(sum(len(report.added) for report in reports), 1)
        self.assertEqual(sum(len(report.already_present) for report in reports), 1)
        self.assertEqual(sum(len(report.conflicts) for report in reports), 0)
        self.assertEqual(
            self.queue.get(repository_task_id(repository, 42)).spec,
            self.spec,
        )

    def test_mismatched_issue_url_is_rejected_before_enqueue(self):
        repository = "example/repo"
        issue = IssueTask(
            issue_number=42,
            title="AI task: plan feature",
            html_url="https://github.com/wrong/repo/issues/42",
            task=self.spec,
        )
        report = ingest_issue_batch(
            IssueBatch((issue,), ()), self.queue, repository,
        )
        self.assertEqual(report.added, ())
        self.assertEqual(len(report.conflicts), 1)
        self.assertIsNone(self.queue.get(repository_task_id(repository, 42)))

    def test_rejected_issues_are_preserved_without_enqueue(self):
        report = ingest_issue_batch(
            IssueBatch((), self.batch().rejected), self.queue,
        )
        self.assertEqual(len(report.rejected), 1)
        self.assertIsNone(self.queue.get("gh-42"))

    def test_sqlite_issue_intake_matches_shared_backend_contract(self):
        def intake(batch, repository, now):
            return ingest_issue_batch(batch, self.queue, repository)

        assert_issue_intake_contract(
            self,
            intake,
            self.queue,
            now=datetime(2026, 12, 20, 12, 0, tzinfo=timezone.utc),
        )

    def test_requires_expected_batch_and_queue_types(self):    def test_requires_expected_batch_and_queue_types(self):
        with self.assertRaises(TypeError):
            ingest_issue_batch({}, self.queue)
        with self.assertRaises(TypeError):
            ingest_issue_batch(self.batch(), object())


if __name__ == "__main__":
    unittest.main()
