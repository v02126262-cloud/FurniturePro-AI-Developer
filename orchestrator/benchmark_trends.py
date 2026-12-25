"""Read-only time-series and candidate regression signals for benchmark history.

A score decline is flagged only when two distinct reviewer identities scored both
adjacent observations. Reviewer identity is attributed metadata, not authenticated.
"""
from __future__ import annotations

from collections import defaultdict
import hashlib
import json
from pathlib import Path
import sqlite3
from statistics import mean
from typing import Any

from orchestrator.engineering_benchmark import BENCHMARK_TASKS, BENCHMARK_VERSION


_TASKS = {task.task_id: task for task in BENCHMARK_TASKS}


class BenchmarkTrendError(RuntimeError):
    """Raised when persisted benchmark history cannot be analyzed safely."""


def build_benchmark_trends(
    db_path: str | Path,
    *,
    regression_threshold: float = 10.0,
    minimum_reviewers: int = 2,
) -> dict[str, Any]:
    """Build read-only per-task model timelines and cautious score-regression signals."""
    if not isinstance(db_path, (str, Path)) or not str(db_path).strip():
        raise ValueError("An explicit non-empty benchmark database path is required.")
    if (not isinstance(regression_threshold, (int, float))
            or isinstance(regression_threshold, bool)
            or not 0 < regression_threshold <= 100):
        raise ValueError("regression_threshold must be greater than 0 and at most 100.")
    if not isinstance(minimum_reviewers, int) or isinstance(minimum_reviewers, bool) or minimum_reviewers < 2:
        raise ValueError("minimum_reviewers must be an integer of at least 2.")

    path = Path(db_path).expanduser().resolve()
    if not path.is_file():
        raise BenchmarkTrendError("Benchmark history database does not exist.")

    connection = None
    try:
        connection = sqlite3.connect(path.as_uri() + "?mode=ro", uri=True, timeout=10)
        connection.row_factory = sqlite3.Row
        tables = {row["name"] for row in connection.execute(
            "SELECT name FROM sqlite_master WHERE type='table'"
        )}
        if "benchmark_campaigns" not in tables:
            raise BenchmarkTrendError("Database is missing campaign history.")
        campaigns = connection.execute(
            "SELECT rowid AS insertion_order, campaign_id, report_json, report_sha256, saved_at "
            "FROM benchmark_campaigns ORDER BY rowid"
        ).fetchall()
        review_rows = []
        if "benchmark_human_reviews" in tables:
            review_rows = connection.execute(
                "SELECT campaign_id, review_json FROM benchmark_human_reviews "
                "ORDER BY saved_at, review_id"
            ).fetchall()
    except BenchmarkTrendError:
        raise
    except sqlite3.Error as exc:
        raise BenchmarkTrendError(f"Could not read benchmark history: {type(exc).__name__}") from exc
    finally:
        if connection is not None:
            connection.close()

    reviews: dict[tuple[str, str, str, str, str], list[dict[str, Any]]] = defaultdict(list)
    for row in review_rows:
        try:
            review = json.loads(row["review_json"])
        except (json.JSONDecodeError, TypeError) as exc:
            raise BenchmarkTrendError("Human review contains invalid JSON.") from exc
        key = (row["campaign_id"], review.get("task_id", ""),
               review.get("provider_id", ""), review.get("model_id", ""),
               review.get("output_digest", ""))
        reviews[key].append(review)

    series: dict[tuple[str, str, str, str, str], list[dict[str, Any]]] = defaultdict(list)
    for campaign in campaigns:
        actual = hashlib.sha256(campaign["report_json"].encode("utf-8")).hexdigest()
        if actual != campaign["report_sha256"]:
            raise BenchmarkTrendError("Campaign report digest mismatch.")
        try:
            report = json.loads(campaign["report_json"])
        except (json.JSONDecodeError, TypeError) as exc:
            raise BenchmarkTrendError("Campaign report contains invalid JSON.") from exc
        if report.get("benchmark_version") != BENCHMARK_VERSION:
            raise BenchmarkTrendError("Unsupported benchmark version in saved history.")
        for observation in report.get("executions", []):
            task_id = observation.get("task_id")
            task = _TASKS.get(task_id)
            if task is None:
                raise BenchmarkTrendError(f"Unknown benchmark task in history: {task_id!r}")
            if observation.get("task_digest") != task.task_digest:
                raise BenchmarkTrendError(f"Benchmark task digest mismatch: {task_id}")
            provider = observation.get("provider_id")
            model = observation.get("model_id")
            if not isinstance(provider, str) or not provider or not isinstance(model, str) or not model:
                raise BenchmarkTrendError("Campaign observation has an invalid model identity.")
            key = (provider, model, task_id, task.task_digest, report["benchmark_version"])
            review_key = (campaign["campaign_id"], task_id, provider, model,
                          observation.get("output_digest", ""))
            matched = reviews.get(review_key, [])
            valid_scores = [
                item for item in matched
                if isinstance(item.get("weighted_score"), (int, float))
                and not isinstance(item.get("weighted_score"), bool)
                and 0 <= item["weighted_score"] <= 100
                and isinstance(item.get("reviewer_id"), str)
                and item["reviewer_id"].strip()
            ]
            reviewer_scores: dict[str, list[float]] = defaultdict(list)
            for item in valid_scores:
                reviewer_scores[item["reviewer_id"]].append(float(item["weighted_score"]))
            # A reviewer contributes one mean even if a corrupted database contains duplicates.
            reviewer_means = {
                reviewer: round(mean(scores), 2)
                for reviewer, scores in reviewer_scores.items()
            }
            score_values = list(reviewer_means.values())
            series[key].append({
                "campaign_id": campaign["campaign_id"],
                "saved_at": campaign["saved_at"],
                "_insertion_order": campaign["insertion_order"],
                "outcome": observation.get("outcome"),
                "elapsed_ms": observation.get("elapsed_ms"),
                "output_chars": observation.get("output_chars"),
                "output_digest": observation.get("output_digest"),
                "review_count": len(reviewer_means),
                "average_human_score": round(mean(score_values), 2) if score_values else None,
            })

    timelines = []
    regressions = []
    for identity, entries in sorted(series.items()):
        entries.sort(key=lambda item: (item["_insertion_order"], item["campaign_id"]))
        for entry in entries:
            entry.pop("_insertion_order", None)
        provider, model, task_id, task_digest, version = identity
        timeline = {
            "provider_id": provider,
            "model_id": model,
            "task_id": task_id,
            "task_digest": task_digest,
            "benchmark_version": version,
            "observations": entries,
        }
        timelines.append(timeline)
        for previous, current in zip(entries, entries[1:]):
            if (previous["review_count"] >= minimum_reviewers
                    and current["review_count"] >= minimum_reviewers
                    and previous["average_human_score"] is not None
                    and current["average_human_score"] is not None):
                decline = round(
                    previous["average_human_score"] - current["average_human_score"], 2
                )
                if decline >= regression_threshold:
                    regressions.append({
                        "provider_id": provider,
                        "model_id": model,
                        "task_id": task_id,
                        "previous_campaign_id": previous["campaign_id"],
                        "current_campaign_id": current["campaign_id"],
                        "previous_average_score": previous["average_human_score"],
                        "current_average_score": current["average_human_score"],
                        "score_decline": decline,
                        "reviewers_per_observation": [
                            previous["review_count"], current["review_count"]
                        ],
                        "signal": "candidate_human_score_regression",
                    })

    regressions.sort(key=lambda item: (
        item["provider_id"], item["model_id"], item["task_id"],
        item["current_campaign_id"],
    ))
    return {
        "benchmark_version": BENCHMARK_VERSION,
        "campaign_count": len(campaigns),
        "series_count": len(timelines),
        "regression_threshold_points": float(regression_threshold),
        "minimum_reviewers_per_observation": minimum_reviewers,
        "timelines": timelines,
        "candidate_regressions": regressions,
        "interpretation": (
            "Candidate signals only. A score decline is compared only for the same "
            "provider/model, task ID, exact task digest and benchmark version, and "
            "requires the configured number of distinct reviewer IDs on both adjacent "
            "observations. Reviewer IDs are not authenticated; rubric scores are subjective. "
            "This is not a statistical significance test. Output digest changes, latency "
            "changes, output length and provider success/failure are not quality regressions."
        ),
    }


def trends_to_json(report: dict[str, Any]) -> str:
    """Serialize a previously built trend report deterministically."""
    return json.dumps(report, ensure_ascii=False, sort_keys=True, indent=2) + "\n"
