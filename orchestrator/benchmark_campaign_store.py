"""Append-only SQLite storage for benchmark campaign metadata.

Raw model completions are intentionally excluded. A caller supplies an explicit
campaign ID and database path; this module never opens either automatically.
"""
from __future__ import annotations

from dataclasses import asdict
import json
from pathlib import Path
import sqlite3
from typing import Any

from orchestrator.benchmark_campaign import BenchmarkCampaign


class BenchmarkCampaignStoreError(RuntimeError):
    """Raised when campaign metadata cannot be safely persisted or loaded."""


def campaign_report(campaign: BenchmarkCampaign) -> dict[str, Any]:
    """Build a content-free report; never serialize transient completion text."""
    if not isinstance(campaign, BenchmarkCampaign):
        raise ValueError("campaign_report requires a BenchmarkCampaign.")
    task_by_digest = {
        comparison.task_digest: task_id
        for task_id, comparison in campaign.comparisons_by_task
    }
    return {
        "benchmark_version": campaign.benchmark_version,
        "requested_task_count": campaign.requested_task_count,
        "requested_model_count": campaign.requested_model_count,
        "executions": [
            {"task_id": task_by_digest[item.observation.task_digest],
             **asdict(item.observation)}
            for item in campaign.executions
        ],
        "comparisons_by_task": [
            {
                "task_id": task_id,
                "benchmark_id": comparison.benchmark_id,
                "task_digest": comparison.task_digest,
                "successful_runs": comparison.successful_runs,
                "human_rated_runs": comparison.human_rated_runs,
                "average_human_score": comparison.average_human_score,
                "average_elapsed_ms": comparison.average_elapsed_ms,
                "average_output_chars": comparison.average_output_chars,
                "interpretation": comparison.interpretation,
            }
            for task_id, comparison in campaign.comparisons_by_task
        ],
    }


def campaign_report_json(campaign: BenchmarkCampaign) -> str:
    """Canonical JSON containing only safe campaign metadata."""
    return json.dumps(campaign_report(campaign), ensure_ascii=False, sort_keys=True, indent=2) + "\n"


class SQLiteBenchmarkCampaignStore:
    """Explicit, append-only SQLite campaign report store."""

    def __init__(self, db_path: str | Path):
        if not isinstance(db_path, (str, Path)) or not str(db_path).strip():
            raise ValueError("An explicit non-empty campaign database path is required.")
        self.db_path = str(db_path)
        try:
            self._connection = sqlite3.connect(self.db_path, timeout=10)
            self._connection.row_factory = sqlite3.Row
            self._connection.execute("PRAGMA busy_timeout = 10000")
            self._connection.executescript(
                """
                CREATE TABLE IF NOT EXISTS benchmark_campaigns (
                    campaign_id TEXT PRIMARY KEY,
                    report_json TEXT NOT NULL,
                    report_sha256 TEXT NOT NULL,
                    saved_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now'))
                );
                CREATE TRIGGER IF NOT EXISTS benchmark_campaigns_no_update
                BEFORE UPDATE ON benchmark_campaigns
                BEGIN SELECT RAISE(ABORT, 'benchmark campaign reports are immutable'); END;
                CREATE TRIGGER IF NOT EXISTS benchmark_campaigns_no_delete
                BEFORE DELETE ON benchmark_campaigns
                BEGIN SELECT RAISE(ABORT, 'benchmark campaign reports are immutable'); END;
                """
            )
        except (sqlite3.Error, OSError) as exc:
            raise BenchmarkCampaignStoreError(
                f"Could not initialize benchmark campaign store: {type(exc).__name__}"
            ) from exc

    def save(self, campaign_id: str, campaign: BenchmarkCampaign) -> str:
        """Insert one immutable report; repeated IDs are rejected, never overwritten."""
        if not isinstance(campaign_id, str) or not campaign_id.strip() or len(campaign_id) > 200:
            raise ValueError("campaign_id must be non-empty text of at most 200 characters.")
        payload = campaign_report_json(campaign)
        import hashlib
        digest = hashlib.sha256(payload.encode("utf-8")).hexdigest()
        try:
            with self._connection:
                self._connection.execute(
                    "INSERT INTO benchmark_campaigns (campaign_id, report_json, report_sha256) VALUES (?, ?, ?)",
                    (campaign_id, payload, digest),
                )
            return digest
        except sqlite3.IntegrityError as exc:
            raise BenchmarkCampaignStoreError("Campaign ID already exists or violates store constraints.") from exc
        except sqlite3.Error as exc:
            raise BenchmarkCampaignStoreError(
                f"Could not save benchmark campaign: {type(exc).__name__}"
            ) from exc

    def load(self, campaign_id: str) -> dict[str, Any] | None:
        """Return the verified metadata report, or None when no ID is present."""
        if not isinstance(campaign_id, str) or not campaign_id.strip():
            raise ValueError("campaign_id must be non-empty text.")
        try:
            row = self._connection.execute(
                "SELECT report_json, report_sha256 FROM benchmark_campaigns WHERE campaign_id = ?",
                (campaign_id,),
            ).fetchone()
            if row is None:
                return None
            import hashlib
            actual = hashlib.sha256(row["report_json"].encode("utf-8")).hexdigest()
            if actual != row["report_sha256"]:
                raise BenchmarkCampaignStoreError("Stored campaign report digest mismatch.")
            return json.loads(row["report_json"])
        except sqlite3.Error as exc:
            raise BenchmarkCampaignStoreError(
                f"Could not load benchmark campaign: {type(exc).__name__}"
            ) from exc

    def list_campaigns(self) -> tuple[dict[str, str], ...]:
        """List campaign IDs, timestamps and report digests without report contents."""
        try:
            rows = self._connection.execute(
                "SELECT campaign_id, saved_at, report_sha256 FROM benchmark_campaigns ORDER BY rowid"
            ).fetchall()
            return tuple(dict(row) for row in rows)
        except sqlite3.Error as exc:
            raise BenchmarkCampaignStoreError(
                f"Could not list benchmark campaigns: {type(exc).__name__}"
            ) from exc

    def close(self) -> None:
        self._connection.close()

    def __enter__(self) -> "SQLiteBenchmarkCampaignStore":
        return self

    def __exit__(self, exc_type: Any, exc: Any, traceback: Any) -> None:
        self.close()
