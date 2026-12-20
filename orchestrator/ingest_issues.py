"""Explicit command-line entry point for read-only GitHub issue ingestion.

SQLite example:
  python -m orchestrator.ingest_issues --database ./ai-developer-queue.sqlite

Opt-in PostgreSQL example:
  python -m orchestrator.ingest_issues --postgres-dsn-env AI_DEVELOPER_DATABASE_URL --apply-migrations

PostgreSQL DSNs and GitHub tokens are read only from named environment
variables and are never printed. Intake only queues validated tasks; it never
claims work, invokes a provider, or executes code.
"""
from __future__ import annotations

import argparse
import json
import os
import re
import sys
from pathlib import Path

from .github_issue_source import GitHubIssueSource, GitHubIssueSourceError
from .issue_ingestion import ingest_issue_batch
from .task_queue import QueueError, SQLiteTaskQueue

DEFAULT_REPOSITORY = "v02126262-cloud/FurniturePro-AI-Developer"


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Read and validate GitHub task issues, then add them to an explicit durable queue."
    )
    parser.add_argument("--repository", default=DEFAULT_REPOSITORY)
    storage = parser.add_mutually_exclusive_group(required=True)
    storage.add_argument("--database", help="Explicit SQLite database path.")
    storage.add_argument(
        "--postgres-dsn-env",
        help="Name of the environment variable containing the PostgreSQL DSN.",
    )
    parser.add_argument(
        "--apply-migrations", action="store_true",
        help="Explicitly apply pending checksum-verified PostgreSQL migrations before intake.",
    )
    parser.add_argument(
        "--token-env", default="GITHUB_TOKEN",
        help="Environment variable holding an optional read-only GitHub token.",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        if args.postgres_dsn_env:
            if args.database is not None:
                raise ValueError("Choose exactly one storage backend.")
            if not re.fullmatch(r"[A-Z][A-Z0-9_]{0,63}", args.postgres_dsn_env):
                raise ValueError("Invalid PostgreSQL DSN environment variable name.")
            dsn = os.environ.get(args.postgres_dsn_env)
            if not isinstance(dsn, str) or not dsn.strip():
                raise ValueError(
                    f"PostgreSQL DSN environment variable {args.postgres_dsn_env} is not set."
                )
            try:
                import psycopg
            except ImportError as exc:
                raise RuntimeError(
                    "PostgreSQL intake requires the optional psycopg package."
                ) from exc

            def connect():
                return psycopg.connect(dsn)

            if args.apply_migrations:
                from .postgresql_migrations import PostgreSQLMigrationRunner
                migration_dir = Path(__file__).resolve().parents[1] / "migrations" / "postgresql"
                PostgreSQLMigrationRunner(connect, migration_dir).apply_all()

            source = GitHubIssueSource(args.repository, token_env=args.token_env)
            batch = source.fetch_open_tasks()
            from .postgresql_issue_intake import PostgreSQLIssueIntake
            report = PostgreSQLIssueIntake(connect).ingest(batch, args.repository)
            storage_backend = "postgresql"
            queue_database = None
        else:
            if args.apply_migrations:
                raise ValueError("--apply-migrations is valid only with --postgres-dsn-env.")
            source = GitHubIssueSource(args.repository, token_env=args.token_env)
            batch = source.fetch_open_tasks()
            with SQLiteTaskQueue(args.database) as queue:
                report = ingest_issue_batch(batch, queue)
            storage_backend = "sqlite"
            queue_database = args.database
    except (
        GitHubIssueSourceError, QueueError, OSError, ValueError, RuntimeError,
    ) as exc:
        # Never include DSN or token values in diagnostics.
        print(f"Intake failed: {type(exc).__name__}: {exc}", file=sys.stderr)
        return 2

    print(json.dumps({
        "repository": args.repository,
        "storage_backend": storage_backend,
        "accepted_from_github": len(batch.accepted),
        "rejected_by_validation": len(batch.rejected),
        "added_to_queue": len(report.added),
        "already_present": len(report.already_present),
        "conflicts": len(report.conflicts),
        "queue_database": queue_database,
        "execution_started": False,
    }, ensure_ascii=False, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
