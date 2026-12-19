"""Command-line entry point for read-only task resume inspection."""
from __future__ import annotations

import argparse
import json
import sys

from .task_resume_coordinator import inspect_task_resume_state


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Inspect queue, saved artifacts, and provider requests without resuming work."
    )
    parser.add_argument("--queue-db", required=True, help="SQLite task queue database")
    parser.add_argument("--run-db", required=True, help="SQLite run/artifact database")
    parser.add_argument("--provider-db", required=True, help="SQLite provider request ledger")
    parser.add_argument("--max-rows", type=int, default=20_000)
    parser.add_argument("--max-items", type=int, default=500)
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        report = inspect_task_resume_state(
            args.queue_db, args.run_db, args.provider_db,
            max_rows=args.max_rows, max_items=args.max_items,
        )
    except (ValueError, OSError) as exc:
        print(json.dumps({
            "ok": False, "read_only": True, "automatic_resume": False,
            "automatic_provider_retry": False,
            "reason": "invalid_invocation", "error_type": type(exc).__name__,
        }, sort_keys=True))
        return 2
    print(json.dumps(report, ensure_ascii=False, sort_keys=True))
    return 0 if report.get("ok") else 2


if __name__ == "__main__":
    sys.exit(main())
