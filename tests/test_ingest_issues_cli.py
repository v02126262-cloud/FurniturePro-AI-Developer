import contextlib
import io
import os
import sys
import types
import unittest
from unittest.mock import Mock, patch

from orchestrator.ingest_issues import build_parser, main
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
    def test_parser_requires_one_explicit_storage_backend(self):
        with self.assertRaises(SystemExit):
            build_parser().parse_args([])
        sqlite = build_parser().parse_args(["--database", "queue.sqlite"])
        postgres = build_parser().parse_args([
            "--postgres-dsn-env", "AI_DEVELOPER_DATABASE_URL",
        ])
        self.assertEqual(sqlite.database, "queue.sqlite")
        self.assertEqual(postgres.postgres_dsn_env, "AI_DEVELOPER_DATABASE_URL")

    def test_reports_ingestion_counts_without_starting_execution(self):
        report = IngestionReport(
            added=(1, 2), already_present=(3,), conflicts=(), rejected=()
        )
        output = io.StringIO()
        with patch("orchestrator.ingest_issues.GitHubIssueSource", FakeSource), \
             patch("orchestrator.ingest_issues.SQLiteTaskQueue", FakeQueue), \
             patch("orchestrator.ingest_issues.ingest_issue_batch", return_value=report) as intake, \
             contextlib.redirect_stdout(output):
            result = main(["--repository", "example/custom-repo", "--database", "/tmp/queue.sqlite"])
        self.assertEqual(result, 0)
        self.assertIn('"added_to_queue": 2', output.getvalue())
        self.assertIn('"storage_backend": "sqlite"', output.getvalue())
        self.assertIn('"execution_started": false', output.getvalue())
        self.assertEqual(
            intake.call_args.args[2],
            "example/custom-repo",
            "SQLite intake must preserve the configured source repository identity.",
        )

    def test_reports_safe_error_without_traceback(self):
        output = io.StringIO()
        errors = io.StringIO()
        with patch("orchestrator.ingest_issues.GitHubIssueSource", side_effect=ValueError("bad config")), \
             contextlib.redirect_stdout(output), contextlib.redirect_stderr(errors):
            result = main(["--database", "/tmp/queue.sqlite"])
        self.assertEqual(result, 2)
        self.assertEqual(output.getvalue(), "")
        self.assertIn("ValueError", errors.getvalue())

    def test_migrations_flag_is_rejected_for_sqlite_without_network_access(self):
        stderr = io.StringIO()
        with contextlib.redirect_stderr(stderr):
            code = main(["--database", "queue.sqlite", "--apply-migrations"])
        self.assertEqual(code, 2)
        self.assertIn("--apply-migrations", stderr.getvalue())

    def test_postgresql_dsn_is_required_but_never_printed(self):
        stderr = io.StringIO()
        with patch.dict(os.environ, {}, clear=True), contextlib.redirect_stderr(stderr):
            code = main(["--postgres-dsn-env", "AI_DEVELOPER_DATABASE_URL"])
        self.assertEqual(code, 2)
        self.assertIn("is not set", stderr.getvalue())
        self.assertNotIn("postgres://", stderr.getvalue())

    def test_explicit_postgresql_cli_applies_migrations_and_only_enqueues(self):
        fake_psycopg = types.SimpleNamespace(connect=Mock())
        fake_source = Mock()
        fake_source.fetch_open_tasks.return_value = IssueBatch((), ())
        fake_intake = Mock()
        fake_intake.ingest.return_value = IngestionReport((), (), (), ())
        fake_runner = Mock()
        fake_runner.apply_all.return_value = ()

        stderr = io.StringIO()
        stdout = io.StringIO()
        with patch.dict(
            os.environ,
            {"AI_DEVELOPER_DATABASE_URL": "postgresql://user:secret@db.example/app"},
        ), patch.dict(sys.modules, {"psycopg": fake_psycopg}), patch(
            "orchestrator.ingest_issues.GitHubIssueSource", return_value=fake_source,
        ), patch(
            "orchestrator.postgresql_issue_intake.PostgreSQLIssueIntake",
            return_value=fake_intake,
        ), patch(
            "orchestrator.postgresql_migrations.PostgreSQLMigrationRunner",
            return_value=fake_runner,
        ), contextlib.redirect_stderr(stderr), contextlib.redirect_stdout(stdout):
            code = main([
                "--repository", "example/ai-developer",
                "--postgres-dsn-env", "AI_DEVELOPER_DATABASE_URL",
                "--apply-migrations",
            ])

        self.assertEqual(code, 0)
        fake_runner.apply_all.assert_called_once()
        fake_source.fetch_open_tasks.assert_called_once()
        fake_intake.ingest.assert_called_once()
        self.assertIn('"storage_backend": "postgresql"', stdout.getvalue())
        self.assertIn('"execution_started": false', stdout.getvalue())
        self.assertNotIn("secret", stdout.getvalue())
        self.assertEqual(stderr.getvalue(), "")


if __name__ == "__main__":
    unittest.main()
