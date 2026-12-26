"""Atomic UTC daily request accounting for persistent deployments.

The database must live on durable storage shared by all workers that consume the
same provider quota. An ephemeral CI runner filesystem is not a durable ledger.
"""
from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path
import sqlite3


class DailyQuotaExceeded(RuntimeError):
    """Raised when a provider's UTC-day request allowance is exhausted."""


class DailyUsageLedger:
    """SQLite-backed, transaction-safe daily request counter."""

    def __init__(self, db_path: str | Path):
        if not isinstance(db_path, (str, Path)) or not str(db_path).strip():
            raise ValueError("An explicit non-empty ledger database path is required.")
        self.db_path = str(db_path)
        try:
            self._connection = sqlite3.connect(self.db_path, timeout=10)
            self._connection.execute("PRAGMA busy_timeout = 10000")
            self._connection.execute(
                """
                CREATE TABLE IF NOT EXISTS provider_daily_usage (
                    provider_id TEXT NOT NULL,
                    utc_date TEXT NOT NULL,
                    requests INTEGER NOT NULL CHECK (requests >= 0),
                    PRIMARY KEY (provider_id, utc_date)
                )
                """
            )
        except (sqlite3.Error, OSError) as exc:
            raise RuntimeError(f"Could not initialize daily usage ledger: {type(exc).__name__}") from exc

    def reserve(self, provider_id: str, daily_limit: int, now: datetime | None = None) -> int:
        """Atomically consume one request slot and return the new daily total.

        A reserved request remains counted even if the remote provider later fails.
        This deliberately fails closed to avoid exceeding provider-side free limits.
        """
        if not isinstance(provider_id, str) or not provider_id.strip():
            raise ValueError("provider_id must be non-empty text.")
        if not isinstance(daily_limit, int) or isinstance(daily_limit, bool) or daily_limit <= 0:
            raise ValueError("daily_limit must be a positive integer.")
        moment = now or datetime.now(timezone.utc)
        if not isinstance(moment, datetime) or moment.tzinfo is None:
            raise ValueError("now must be a timezone-aware datetime.")
        utc_day = moment.astimezone(timezone.utc).date().isoformat()
        try:
            self._connection.execute("BEGIN IMMEDIATE")
            row = self._connection.execute(
                "SELECT requests FROM provider_daily_usage WHERE provider_id = ? AND utc_date = ?",
                (provider_id, utc_day),
            ).fetchone()
            current = int(row[0]) if row else 0
            if current >= daily_limit:
                self._connection.rollback()
                raise DailyQuotaExceeded("Daily provider request limit reached.")
            updated = current + 1
            self._connection.execute(
                """
                INSERT INTO provider_daily_usage(provider_id, utc_date, requests)
                VALUES (?, ?, ?)
                ON CONFLICT(provider_id, utc_date)
                DO UPDATE SET requests = excluded.requests
                """,
                (provider_id, utc_day, updated),
            )
            self._connection.commit()
            return updated
        except DailyQuotaExceeded:
            raise
        except sqlite3.Error as exc:
            self._connection.rollback()
            raise RuntimeError(f"Could not reserve daily provider quota: {type(exc).__name__}") from exc

    def close(self) -> None:
        self._connection.close()

    def __enter__(self) -> "DailyUsageLedger":
        return self

    def __exit__(self, exc_type, exc, traceback) -> None:
        self.close()
