import contextlib
import io
import unittest
from unittest.mock import patch

from orchestrator.ingest_issues import main
from orchestrator.github_issue_source import IssueBatch
from orchestrator.issue_ingestion import IngestionReport


class FakeQueue:
    def __init__(self, path):
        self.path = path

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False


class FakeSource:
    def __init__(self, repository, token_env):
        self.repository = repository

    def fetch_open_tasks(self):
        return IssueBatch((), ())


class IngestIssuesCliTests(unittest.TestCase):
    def test_requires_explicit_database_path(self):
        with self.assertRaises(SystemExit):
            main([])

    def test_reports_ingestion_counts_without_starting_execution(self):
        report = IngestionReport(
            added=(1, 2), already_present=(3,), conflicts=(), rejected=()
        )
        output = io.StringIO()
        with patch("orchestrator.ingest_issues.GitHubIssueSource", FakeSource), \
             patch("orchestrator.ingest_issues.SQLiteTaskQueue", FakeQueue), \
             patch("orchestrator.ingest_issues.ingest_issue_batch", return_value=report), \
             contextlib.redirect_stdout(output):
            result = main(["--database", "/tmp/queue.sqlite"])
        self.assertEqual(result, 0)
        self.assertIn('"added_to_queue": 2', output.getvalue())
        self.assertIn('"execution_started": false', output.getvalue())

    def test_reports_safe_error_without_traceback(self):
        output = io.StringIO()
        errors = io.StringIO()
        with patch("orchestrator.ingest_issues.GitHubIssueSource", side_effect=ValueError("bad config")), \
             contextlib.redirect_stdout(output), contextlib.redirect_stderr(errors):
            result = main(["--database", "/tmp/queue.sqlite"])
        self.assertEqual(result, 2)
        self.assertEqual(output.getvalue(), "")
        self.assertIn("ValueError", errors.getvalue())


if __name__ == "__main__":
    unittest.main()
