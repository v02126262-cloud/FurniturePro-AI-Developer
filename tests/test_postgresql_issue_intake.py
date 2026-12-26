import unittest
from datetime import datetime, timezone

from orchestrator.github_issue_source import IssueBatch, IssueTask
from orchestrator.issue_ingestion import repository_task_id
from orchestrator.postgresql_issue_intake import (
    PostgreSQLIssueIntake, PostgreSQLIssueIntakeError,
)
from orchestrator.task_contract import TaskSpec


STAMP = datetime(2026, 12, 20, 12, 0, tzinfo=timezone.utc)


class AutocommitConnection:
    autocommit = True

    def __init__(self):
        self.cursor_calls = 0
        self.rollbacks = 0
        self.closed = False

    def cursor(self):
        self.cursor_calls += 1
        raise AssertionError("Issue intake SQL must not run in autocommit mode.")

    def rollback(self):
        self.rollbacks += 1

    def close(self):
        self.closed = True


class PostgreSQLIssueIntakeConnectionTests(unittest.TestCase):
    def test_postgresql_task_ids_match_shared_repository_identity_contract(self):
        for repository in ("example/repo", "Example/Repo", "owner.project/repo-name"):
            with self.subTest(repository=repository):
                self.assertEqual(
                    PostgreSQLIssueIntake._identity(repository, 42),
                    repository_task_id(repository, 42),
                )

    def test_invalid_batch_elements_are_reported_without_opening_a_connection(self):
        calls = []
        intake = PostgreSQLIssueIntake(lambda: calls.append(True))
        invalid_task = IssueTask(
            issue_number=17,
            title="AI task: Invalid internal TaskSpec",
            html_url="https://github.com/example/project/issues/17",
            task="not-a-TaskSpec",
        )
        batch = IssueBatch(
            accepted=(object(), invalid_task),
            rejected=(),
        )

        report = intake.ingest(batch, "example/project", now=STAMP)

        self.assertEqual(report.added, ())
        self.assertEqual(report.already_present, ())
        self.assertEqual(
            [conflict.issue_number for conflict in report.conflicts],
            [0, 17],
        )
        self.assertEqual(calls, [])

    def test_autocommit_connection_is_rejected_before_issue_intake_sql(self):
        connection = AutocommitConnection()
        batch = IssueBatch(
            accepted=(IssueTask(
                issue_number=17,
                title="AI task: Add bounded persistence",
                html_url="https://github.com/example/project/issues/17",
                task=TaskSpec(
                    "Add bounded persistence", "Example project",
                    ("orchestrator/persistence.py",),
                ),
            ),),
            rejected=(),
        )
        intake = PostgreSQLIssueIntake(lambda: connection)

        with self.assertRaisesRegex(PostgreSQLIssueIntakeError, "autocommit disabled"):
            intake.ingest(batch, "example/project", now=STAMP)

        self.assertEqual(connection.cursor_calls, 0)
        self.assertEqual(connection.rollbacks, 1)
        self.assertTrue(connection.closed)


if __name__ == "__main__":
    unittest.main()
