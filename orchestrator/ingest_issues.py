"""Explicit command-line entry point for read-only GitHub issue ingestion.

Example:
  python -m orchestrator.ingest_issues --database ./ai-developer-queue.sqlite

The database path must be durable if it is expected to survive restarts.
"""
from __future__ import annotations

import argparse
import json
import sys

from .github_issue_source import GitHubIssueSource, GitHubIssueSourceError
from .issue_ingestion import ingest_issue_batch
from .task_queue import QueueError, SQLiteTaskQueue

DEFAULT_REPOSITORY = "v02126262-cloud/FurniturePro-AI-Developer"


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Read and validate AI task issues, then add them to an explicit SQLite queue."
    )
    parser.add_argument("--repository", default=DEFAULT_REPOSITORY)
    parser.add_argument("--database", required=True, help="Explicit SQLite database path.")
    parser.add_argument("--token-env", default="GITHUB_TOKEN", help="Environment variable holding an optional read-only GitHub token.")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        source = GitHubIssueSource(args.repository, token_env=args.token_env)
        batch = source.fetch_open_tasks()
        with SQLiteTaskQueue(args.database) as queue:
            report = ingest_issue_batch(batch, queue)
    except (GitHubIssueSourceError, QueueError, OSError, ValueError) as exc:
        print(f"Intake failed: {type(exc).__name__}: {exc}", file=sys.stderr)
        return 2

    print(json.dumps({
        "repository": args.repository,
        "accepted_from_github": len(batch.accepted),
        "rejected_by_validation": len(batch.rejected),
        "added_to_queue": len(report.added),
        "already_present": len(report.already_present),
        "conflicts": len(report.conflicts),
        "queue_database": args.database,
        "execution_started": False,
    }, ensure_ascii=False, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
