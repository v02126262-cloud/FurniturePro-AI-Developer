"""Command-line entry point for unified, read-only benchmark quality reports.

Example:
    python -m orchestrator.benchmark_report --db ./benchmark-history.sqlite
"""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

from orchestrator.benchmark_analytics import build_benchmark_analytics
from orchestrator.benchmark_trends import build_benchmark_trends


def build_quality_report(
    db_path: str | Path,
    *,
    regression_threshold: float = 10.0,
    minimum_reviewers: int = 2,
) -> dict:
    """Combine descriptive analytics and cautious regression signals."""
    return {
        "analytics": build_benchmark_analytics(db_path),
        "trends": build_benchmark_trends(
            db_path,
            regression_threshold=regression_threshold,
            minimum_reviewers=minimum_reviewers,
        ),
        "interpretation": (
            "Combined report: aggregate operational metrics and candidate human-score "
            "regressions are separate evidence types. Neither establishes objective "
            "correctness or statistical significance."
        ),
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Generate a unified read-only benchmark quality report."
    )
    parser.add_argument("--db", required=True, help="Explicit path to the benchmark SQLite history.")
    parser.add_argument(
        "--regression-threshold", type=float, default=10.0,
        help="Minimum human-score decline in 0..100 points (default: 10).",
    )
    parser.add_argument(
        "--minimum-reviewers", type=int, default=2,
        help="Distinct reviewer IDs required on each compared observation (default: 2).",
    )
    args = parser.parse_args(argv)
    try:
        report = build_quality_report(
            args.db,
            regression_threshold=args.regression_threshold,
            minimum_reviewers=args.minimum_reviewers,
        )
    except (ValueError, OSError, RuntimeError) as exc:
        print(f"benchmark report failed: {type(exc).__name__}: {exc}", file=sys.stderr)
        return 2
    print(json.dumps(report, ensure_ascii=False, sort_keys=True, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
