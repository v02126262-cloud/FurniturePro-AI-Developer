"""Exact-token daily accounting for explicitly configured provider budgets.

Only provider-reported token counts are accepted. Missing counts are marked unknown;
they are never estimated. A configured token budget requires exact usage metadata.
"""
from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path
import sqlite3


class DailyTokenBudgetExceeded(RuntimeError):
    """The provider/model has exhausted its configured UTC-day token budget."""


class TokenUsageUnavailable(RuntimeError):
    """Exact provider token counts are required but were not supplied."""


class DailyTokenUsageLedger:
    """Atomic daily token ledger keyed by exact provider and model identifiers."""

    def __init__(self, db_path: str | Path):
        if not isinstance(db_path, (str, Path)) or not str(db_path).strip():
            raise ValueError("An explicit non-empty token ledger path is required.")
        try:
            self._connection = sqlite3.connect(str(db_path), timeout=10)
            self._connection.row_factory = sqlite3.Row
            self._connection.execute("PRAGMA busy_timeout = 10000")
            self._connection.executescript("""
                CREATE TABLE IF NOT EXISTS provider_daily_token_events (
                    event_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    provider_id TEXT NOT NULL,
                    model_id TEXT NOT NULL,
                    utc_date TEXT NOT NULL,
                    input_tokens INTEGER,
                    output_tokens INTEGER,
                    metered INTEGER NOT NULL CHECK (metered IN (0, 1)),
                    recorded_at TEXT NOT NULL,
                    CHECK ((metered = 0 AND input_tokens IS NULL AND output_tokens IS NULL)
                        OR (metered = 1 AND input_tokens >= 0 AND output_tokens >= 0))
                );
                CREATE INDEX IF NOT EXISTS provider_daily_token_lookup
                ON provider_daily_token_events(provider_id, model_id, utc_date);
                CREATE TABLE IF NOT EXISTS provider_token_budget_limits (
                    limit_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    provider_id TEXT NOT NULL,
                    model_id TEXT NOT NULL,
                    daily_limit INTEGER NOT NULL CHECK (daily_limit > 0),
                    configured_at TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS provider_token_budget_latest
                ON provider_token_budget_limits(provider_id, model_id, configured_at, limit_id);
                CREATE TRIGGER IF NOT EXISTS provider_token_budget_no_update
                BEFORE UPDATE ON provider_token_budget_limits
                BEGIN SELECT RAISE(ABORT, 'token budget policies are immutable'); END;
                CREATE TRIGGER IF NOT EXISTS provider_token_budget_no_delete
                BEFORE DELETE ON provider_token_budget_limits
                BEGIN SELECT RAISE(ABORT, 'token budget policies are immutable'); END;
                CREATE TRIGGER IF NOT EXISTS provider_daily_token_no_update
                BEFORE UPDATE ON provider_daily_token_events
                BEGIN SELECT RAISE(ABORT, 'token usage events are immutable'); END;
                CREATE TRIGGER IF NOT EXISTS provider_daily_token_no_delete
                BEFORE DELETE ON provider_daily_token_events
                BEGIN SELECT RAISE(ABORT, 'token usage events are immutable'); END;
            """)
        except (sqlite3.Error, OSError) as exc:
            raise RuntimeError(f"Could not initialize daily token ledger: {type(exc).__name__}") from exc

    @staticmethod
    def _identity(provider_id: str, model_id: str, now: datetime | None):
        for name, value in (("provider_id", provider_id), ("model_id", model_id)):
            if not isinstance(value, str) or not value.strip():
                raise ValueError(f"{name} must be non-empty text.")
        moment = now or datetime.now(timezone.utc)
        if not isinstance(moment, datetime) or moment.tzinfo is None:
            raise ValueError("now must be a timezone-aware datetime.")
        utc_day = moment.astimezone(timezone.utc).date().isoformat()
        return utc_day, moment.astimezone(timezone.utc).isoformat()

    def configure_limit(self, provider_id: str, model_id: str, daily_limit: int,
                        now: datetime | None = None) -> None:
        _, configured_at = self._identity(provider_id, model_id, now)
        if not isinstance(daily_limit, int) or isinstance(daily_limit, bool) or daily_limit <= 0:
            raise ValueError("daily_limit must be a positive integer.")
        latest = self._connection.execute(
            """SELECT daily_limit FROM provider_token_budget_limits
               WHERE provider_id = ? AND model_id = ?
               ORDER BY configured_at DESC, limit_id DESC LIMIT 1""",
            (provider_id, model_id),
        ).fetchone()
        if latest is not None and int(latest["daily_limit"]) == daily_limit:
            return
        try:
            with self._connection:
                self._connection.execute(
                    """INSERT INTO provider_token_budget_limits
                       (provider_id, model_id, daily_limit, configured_at)
                       VALUES (?, ?, ?, ?)""",
                    (provider_id, model_id, daily_limit, configured_at),
                )
        except sqlite3.Error as exc:
            raise RuntimeError(f"Could not persist token budget policy: {type(exc).__name__}") from exc

    def usage(self, provider_id: str, model_id: str, now: datetime | None = None) -> dict:
        utc_day, _ = self._identity(provider_id, model_id, now)
        row = self._connection.execute(
            """SELECT COUNT(*) AS attempts,
               SUM(CASE WHEN metered = 0 THEN 1 ELSE 0 END) AS unmetered,
               SUM(input_tokens) AS input_tokens,
               SUM(output_tokens) AS output_tokens
               FROM provider_daily_token_events
               WHERE provider_id = ? AND model_id = ? AND utc_date = ?""",
            (provider_id, model_id, utc_day),
        ).fetchone()
        return {
            "utc_date": utc_day,
            "attempts": int(row["attempts"] or 0),
            "unmetered_attempts": int(row["unmetered"] or 0),
            "input_tokens": int(row["input_tokens"] or 0),
            "output_tokens": int(row["output_tokens"] or 0),
            "total_tokens": int(row["input_tokens"] or 0) + int(row["output_tokens"] or 0),
        }

    def check_available(self, provider_id: str, model_id: str, daily_limit: int,
                        now: datetime | None = None) -> dict:
        if not isinstance(daily_limit, int) or isinstance(daily_limit, bool) or daily_limit <= 0:
            raise ValueError("daily_limit must be a positive integer.")
        current = self.usage(provider_id, model_id, now)
        if current["unmetered_attempts"]:
            raise TokenUsageUnavailable("A previous provider attempt had no exact token counts; token-budget enforcement is paused.")
        if current["total_tokens"] >= daily_limit:
            raise DailyTokenBudgetExceeded("Daily provider/model token budget reached.")
        current["daily_limit"] = daily_limit
        current["remaining_tokens"] = daily_limit - current["total_tokens"]
        return current

    def record(self, provider_id: str, model_id: str, input_tokens: int | None,
               output_tokens: int | None, now: datetime | None = None) -> dict:
        utc_day, recorded_at = self._identity(provider_id, model_id, now)
        metered = input_tokens is not None and output_tokens is not None
        if not metered and (input_tokens is not None or output_tokens is not None):
            raise ValueError("Both exact input and output token counts are required.")
        for name, value in (("input_tokens", input_tokens), ("output_tokens", output_tokens)):
            if value is not None and (not isinstance(value, int) or isinstance(value, bool) or value < 0):
                raise ValueError(f"{name} must be a non-negative integer.")
        try:
            with self._connection:
                self._connection.execute(
                    """INSERT INTO provider_daily_token_events
                    (provider_id, model_id, utc_date, input_tokens, output_tokens, metered, recorded_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?)""",
                    (provider_id, model_id, utc_day, input_tokens, output_tokens, int(metered), recorded_at),
                )
        except sqlite3.Error as exc:
            raise RuntimeError(f"Could not record daily token usage: {type(exc).__name__}") from exc
        return self.usage(provider_id, model_id, now)

    def close(self) -> None:
        self._connection.close()

    def __enter__(self) -> "DailyTokenUsageLedger":
        return self

    def __exit__(self, exc_type, exc, traceback) -> None:
        self.close()
