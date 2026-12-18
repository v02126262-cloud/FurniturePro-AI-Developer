"""Read-only analytics over saved benchmark campaigns and human reviews.

Reports are descriptive: they do not declare a universal winning model or infer
quality from speed, output length, or provider success alone.
"""
from __future__ import annotations

from collections import defaultdict
import json
from pathlib import Path
import sqlite3
from statistics import mean, pstdev
from typing import Any

from orchestrator.engineering_benchmark import BENCHMARK_TASKS, BENCHMARK_VERSION


_TASK_CATEGORY = {task.task_id: task.category for task in BENCHMARK_TASKS}


class BenchmarkAnalyticsError(RuntimeError):
    """Raised when persisted benchmark history cannot be analyzed safely."""


def _average(values: list[float]) -> float | None:
    return round(mean(values), 2) if values else None


def build_benchmark_analytics(db_path: str | Path) -> dict[str, Any]:
    """Build deterministic model/category metrics from a saved SQLite history."""
    if not isinstance(db_path, (str, Path)) or not str(db_path).strip():
        raise ValueError("An explicit non-empty benchmark database path is required.")
    path = Path(db_path).expanduser().resolve()
    if not path.is_file():
        raise BenchmarkAnalyticsError("Benchmark history database does not exist.")
    uri = path.as_uri() + "?mode=ro"
    try:
        connection = sqlite3.connect(uri, uri=True, timeout=10)
        connection.row_factory = sqlite3.Row
        tables = {row["name"] for row in connection.execute(
            "SELECT name FROM sqlite_master WHERE type='table'"
        )}
        if "benchmark_campaigns" not in tables:
            raise BenchmarkAnalyticsError("Database is missing campaign history.")
        campaign_rows = connection.execute(
            "SELECT campaign_id, report_json, report_sha256 FROM benchmark_campaigns ORDER BY rowid"
        ).fetchall()
        review_rows = (
            connection.execute(
                "SELECT campaign_id, review_json FROM benchmark_human_reviews ORDER BY rowid"
            ).fetchall()
            if "benchmark_human_reviews" in tables else []
        )
    except BenchmarkAnalyticsError:
        raise
    except sqlite3.Error as exc:
        raise BenchmarkAnalyticsError(f"Could not read benchmark history: {type(exc).__name__}") from exc
    finally:
        if "connection" in locals():
            connection.close()

    campaign_reports: list[tuple[str, dict[str, Any]]] = []
    for row in campaign_rows:
        import hashlib
        actual = hashlib.sha256(row["report_json"].encode("utf-8")).hexdigest()
        if actual != row["report_sha256"]:
            raise BenchmarkAnalyticsError("Campaign report digest mismatch.")
        try:
            report = json.loads(row["report_json"])
        except json.JSONDecodeError as exc:
            raise BenchmarkAnalyticsError("Campaign report contains invalid JSON.") from exc
        if report.get("benchmark_version") != BENCHMARK_VERSION:
            raise BenchmarkAnalyticsError("Unsupported benchmark version in saved history.")
        campaign_reports.append((row["campaign_id"], report))

    reviews_by_output: dict[tuple[str, str, str, str, str], list[dict[str, Any]]] = defaultdict(list)
    for row in review_rows:
        try:
            review = json.loads(row["review_json"])
        except json.JSONDecodeError as exc:
            raise BenchmarkAnalyticsError("Human review contains invalid JSON.") from exc
        key = (row["campaign_id"], review.get("task_id", ""),
               review.get("provider_id", ""), review.get("model_id", ""),
               review.get("output_digest", ""))
        reviews_by_output[key].append(review)

    model_groups: dict[tuple[str, str], list[dict[str, Any]]] = defaultdict(list)
    category_groups: dict[tuple[str, str, str], list[dict[str, Any]]] = defaultdict(list)
    for campaign_id, report in campaign_reports:
        for observation in report.get("executions", []):
            task_id = observation.get("task_id")
            if task_id not in _TASK_CATEGORY:
                raise BenchmarkAnalyticsError(f"Unknown benchmark task in history: {task_id!r}")
            row = dict(observation)
            row["campaign_id"] = campaign_id
            row["category"] = _TASK_CATEGORY[task_id]
            review_key = (campaign_id, task_id, row.get("provider_id", ""),
                          row.get("model_id", ""), row.get("output_digest", ""))
            matched_reviews = reviews_by_output.get(review_key, [])
            row["human_scores"] = [
                review["weighted_score"] for review in matched_reviews
                if isinstance(review.get("weighted_score"), (int, float))
                and not isinstance(review.get("weighted_score"), bool)
                and 0 <= review["weighted_score"] <= 100
            ]
            identity = (row.get("provider_id", ""), row.get("model_id", ""))
            model_groups[identity].append(row)
            category_groups[(identity[0], identity[1], row["category"])].append(row)

    def summarize(rows: list[dict[str, Any]]) -> dict[str, Any]:
        successful = [row for row in rows if row.get("outcome") == "success"]
        failed = len(rows) - len(successful)
        elapsed = [float(row["elapsed_ms"]) for row in successful
                   if isinstance(row.get("elapsed_ms"), (int, float)) and row["elapsed_ms"] >= 0]
        output_chars = [float(row["output_chars"]) for row in successful
                        if isinstance(row.get("output_chars"), int) and row["output_chars"] >= 0]
        human_scores = [float(score) for row in rows for score in row["human_scores"]]
        input_tokens = [row["input_tokens"] for row in rows if isinstance(row.get("input_tokens"), int) and not isinstance(row.get("input_tokens"), bool) and row["input_tokens"] >= 0]
        output_tokens = [row["output_tokens"] for row in rows if isinstance(row.get("output_tokens"), int) and not isinstance(row.get("output_tokens"), bool) and row["output_tokens"] >= 0]
        digest_by_task: dict[str, set[str]] = defaultdict(set)
        for row in successful:
            digest_by_task[row["task_id"]].add(row["output_digest"])
        repeated_task_sets = [digests for digests in digest_by_task.values() if len(digests) > 1]
        return {
            "attempts": len(rows),
            "successful": len(successful),
            "failed": failed,
            "success_rate_pct": round(100 * len(successful) / len(rows), 2) if rows else None,
            "average_elapsed_ms": _average(elapsed),
            "average_output_chars": _average(output_chars),
            "token_usage_observations": min(len(input_tokens), len(output_tokens)),
            "average_input_tokens": _average([float(value) for value in input_tokens]),
            "average_output_tokens": _average([float(value) for value in output_tokens]),
            "human_review_count": len(human_scores),
            "average_human_score": _average(human_scores),
            "human_score_population_stddev": round(pstdev(human_scores), 2) if len(human_scores) > 1 else None,
            "tasks_with_different_outputs": len(repeated_task_sets),
        }

    models = [
        {"provider_id": provider, "model_id": model, **summarize(rows)}
        for (provider, model), rows in sorted(model_groups.items())
    ]
    categories = [
        {"provider_id": provider, "model_id": model, "category": category, **summarize(rows)}
        for (provider, model, category), rows in sorted(category_groups.items())
    ]
    return {
        "benchmark_version": BENCHMARK_VERSION,
        "campaign_count": len(campaign_reports),
        "observation_count": sum(len(report.get("executions", [])) for _, report in campaign_reports),
        "models": models,
        "categories": categories,
        "interpretation": (
            "Descriptive historical metrics only. Human scores are subjective and "
            "reviewer identity is not authenticated here. Success rate, latency and "
            "output length are not substitutes for correctness. Different output "
            "digests indicate variation, not necessarily instability or regression."
        ),
    }


def analytics_to_json(report: dict[str, Any]) -> str:
    """Serialize a previously built analytics report deterministically."""
    return json.dumps(report, ensure_ascii=False, sort_keys=True, indent=2) + "\n"
