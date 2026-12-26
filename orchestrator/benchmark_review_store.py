"""Append-only persistence for human benchmark reviews bound to saved outputs."""
from __future__ import annotations

from dataclasses import asdict
import hashlib
import json
from pathlib import Path
import sqlite3
from typing import Any

from orchestrator.benchmark_scoring import HumanBenchmarkReview


class BenchmarkReviewStoreError(RuntimeError):
    """Raised when a review is invalid, unbound or cannot be persisted."""


class SQLiteBenchmarkReviewStore:
    """Persist attributed human reviews only when they match a saved campaign output."""

    def __init__(self, db_path: str | Path):
        if not isinstance(db_path, (str, Path)) or not str(db_path).strip():
            raise ValueError("An explicit non-empty review database path is required.")
        self.db_path = str(db_path)
        try:
            self._connection = sqlite3.connect(self.db_path, timeout=10)
            self._connection.row_factory = sqlite3.Row
            self._connection.execute("PRAGMA foreign_keys = ON")
            self._connection.execute("PRAGMA busy_timeout = 10000")
            self._connection.executescript(
                """
                CREATE TABLE IF NOT EXISTS benchmark_human_reviews (
                    review_id TEXT PRIMARY KEY,
                    campaign_id TEXT NOT NULL REFERENCES benchmark_campaigns(campaign_id) ON DELETE RESTRICT,
                    task_id TEXT NOT NULL,
                    provider_id TEXT NOT NULL,
                    model_id TEXT NOT NULL,
                    output_digest TEXT NOT NULL,
                    reviewer_id TEXT NOT NULL,
                    review_json TEXT NOT NULL,
                    saved_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')),
                    UNIQUE(campaign_id, task_id, provider_id, model_id, output_digest, reviewer_id)
                );
                CREATE TRIGGER IF NOT EXISTS benchmark_reviews_no_update
                BEFORE UPDATE ON benchmark_human_reviews
                BEGIN SELECT RAISE(ABORT, 'benchmark human reviews are immutable'); END;
                CREATE TRIGGER IF NOT EXISTS benchmark_reviews_no_delete
                BEFORE DELETE ON benchmark_human_reviews
                BEGIN SELECT RAISE(ABORT, 'benchmark human reviews are immutable'); END;
                """
            )
        except (sqlite3.Error, OSError) as exc:
            raise BenchmarkReviewStoreError(
                f"Could not initialize benchmark review store: {type(exc).__name__}"
            ) from exc

    def save_review(self, campaign_id: str, review: HumanBenchmarkReview) -> str:
        """Save a human review only if its exact output is in the named campaign."""
        if not isinstance(campaign_id, str) or not campaign_id.strip():
            raise ValueError("campaign_id must be non-empty text.")
        if not isinstance(review, HumanBenchmarkReview):
            raise ValueError("review must be a HumanBenchmarkReview.")
        try:
            with self._connection:
                campaign_row = self._connection.execute(
                    "SELECT report_json FROM benchmark_campaigns WHERE campaign_id = ?",
                    (campaign_id,),
                ).fetchone()
                if campaign_row is None:
                    raise BenchmarkReviewStoreError("The referenced campaign does not exist.")
                report = json.loads(campaign_row["report_json"])
                if review.benchmark_version != report.get("benchmark_version"):
                    raise BenchmarkReviewStoreError("Review benchmark version does not match campaign.")
                matched = any(
                    item.get("task_id") == review.task_id
                    and item.get("task_digest") == review.task_digest
                    and item.get("provider_id") == review.provider_id
                    and item.get("model_id") == review.model_id
                    and item.get("output_digest") == review.output_digest
                    and item.get("outcome") == "success"
                    for item in report.get("executions", [])
                )
                if not matched:
                    raise BenchmarkReviewStoreError(
                        "Review does not match a successful output in the named campaign."
                    )
                payload = json.dumps(asdict(review), ensure_ascii=False, sort_keys=True, indent=2) + "\n"
                review_id = hashlib.sha256(
                    (campaign_id + "\n" + payload).encode("utf-8")
                ).hexdigest()
                self._connection.execute(
                    """INSERT INTO benchmark_human_reviews
                    (review_id, campaign_id, task_id, provider_id, model_id,
                     output_digest, reviewer_id, review_json)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?)""",
                    (review_id, campaign_id, review.task_id, review.provider_id,
                     review.model_id, review.output_digest, review.reviewer_id, payload),
                )
                return review_id
        except BenchmarkReviewStoreError:
            raise
        except sqlite3.IntegrityError as exc:
            raise BenchmarkReviewStoreError(
                "This reviewer has already reviewed that exact campaign output."
            ) from exc
        except (sqlite3.Error, KeyError, TypeError, json.JSONDecodeError) as exc:
            raise BenchmarkReviewStoreError(
                f"Could not persist benchmark review: {type(exc).__name__}"
            ) from exc

    def list_reviews(self, *, campaign_id: str | None = None) -> tuple[dict[str, Any], ...]:
        """Return attributed review records, optionally limited to one campaign."""
        try:
            if campaign_id is None:
                rows = self._connection.execute(
                    "SELECT * FROM benchmark_human_reviews ORDER BY rowid"
                ).fetchall()
            else:
                rows = self._connection.execute(
                    "SELECT * FROM benchmark_human_reviews WHERE campaign_id = ? ORDER BY rowid",
                    (campaign_id,),
                ).fetchall()
            return tuple(dict(row) for row in rows)
        except sqlite3.Error as exc:
            raise BenchmarkReviewStoreError(
                f"Could not read benchmark reviews: {type(exc).__name__}"
            ) from exc

    def close(self) -> None:
        self._connection.close()

    def __enter__(self) -> "SQLiteBenchmarkReviewStore":
        return self

    def __exit__(self, exc_type: Any, exc: Any, traceback: Any) -> None:
        self.close()
