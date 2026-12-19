"""Append-only operator-verified free-tier model registry.

The registry never probes providers or assumes a model is free. Operators must
record a dated HTTPS source and a recheck deadline. Expired entries fail closed.
"""
from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path
import sqlite3
from urllib.parse import urlparse


class FreeTierVerificationError(RuntimeError):
    """Free-tier status is absent, expired, or not verified as free."""


class SQLiteFreeTierRegistry:
    def __init__(self, db_path: str | Path):
        if not isinstance(db_path, (str, Path)) or not str(db_path).strip():
            raise ValueError("An explicit non-empty free-tier registry path is required.")
        try:
            self._connection = sqlite3.connect(str(db_path), timeout=10)
            self._connection.row_factory = sqlite3.Row
            self._connection.execute("PRAGMA busy_timeout = 10000")
            self._connection.executescript("""
                CREATE TABLE IF NOT EXISTS free_tier_verifications (
                    verification_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    provider_id TEXT NOT NULL,
                    model_id TEXT NOT NULL,
                    status TEXT NOT NULL CHECK (status IN ('free', 'not_free', 'unknown')),
                    verified_at TEXT NOT NULL,
                    recheck_after TEXT NOT NULL,
                    source_name TEXT NOT NULL,
                    source_url TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS free_tier_latest
                ON free_tier_verifications(provider_id, model_id, verified_at, verification_id);
                CREATE TRIGGER IF NOT EXISTS free_tier_no_update
                BEFORE UPDATE ON free_tier_verifications
                BEGIN SELECT RAISE(ABORT, 'free-tier verification history is immutable'); END;
                CREATE TRIGGER IF NOT EXISTS free_tier_no_delete
                BEFORE DELETE ON free_tier_verifications
                BEGIN SELECT RAISE(ABORT, 'free-tier verification history is immutable'); END;
            """)
        except (sqlite3.Error, OSError) as exc:
            raise RuntimeError(f"Could not initialize free-tier registry: {type(exc).__name__}") from exc

    @staticmethod
    def _time(value: datetime, field: str) -> str:
        if not isinstance(value, datetime) or value.tzinfo is None:
            raise ValueError(f"{field} must be a timezone-aware datetime.")
        return value.astimezone(timezone.utc).isoformat()

    def record_verification(self, *, provider_id: str, model_id: str, status: str,
                            verified_at: datetime, recheck_after: datetime,
                            source_name: str, source_url: str) -> int:
        for name, value in (("provider_id", provider_id), ("model_id", model_id),
                            ("source_name", source_name)):
            if not isinstance(value, str) or not value.strip() or len(value) > 200:
                raise ValueError(f"{name} must be non-empty text of at most 200 characters.")
        if status not in ("free", "not_free", "unknown"):
            raise ValueError("status must be free, not_free, or unknown.")
        verified = self._time(verified_at, "verified_at")
        recheck = self._time(recheck_after, "recheck_after")
        if recheck <= verified:
            raise ValueError("recheck_after must be later than verified_at.")
        parsed = urlparse(source_url) if isinstance(source_url, str) else None
        if parsed is None or parsed.scheme != "https" or not parsed.netloc or parsed.username or parsed.password:
            raise ValueError("source_url must be a credential-free HTTPS URL.")
        try:
            with self._connection:
                cursor = self._connection.execute(
                    """INSERT INTO free_tier_verifications
                    (provider_id, model_id, status, verified_at, recheck_after, source_name, source_url)
                    VALUES (?, ?, ?, ?, ?, ?, ?)""",
                    (provider_id, model_id, status, verified, recheck, source_name, source_url),
                )
                return int(cursor.lastrowid)
        except sqlite3.Error as exc:
            raise RuntimeError(f"Could not save free-tier verification: {type(exc).__name__}") from exc

    def require_current_free(self, provider_id: str, model_id: str,
                             now: datetime | None = None) -> dict:
        moment = now or datetime.now(timezone.utc)
        current_time = self._time(moment, "now")
        row = self._connection.execute(
            """SELECT * FROM free_tier_verifications
               WHERE provider_id = ? AND model_id = ?
               ORDER BY verified_at DESC, verification_id DESC LIMIT 1""",
            (provider_id, model_id),
        ).fetchone()
        if row is None:
            raise FreeTierVerificationError("No operator-verified free-tier record exists for this provider/model.")
        if row["status"] != "free":
            raise FreeTierVerificationError("The latest provider/model verification is not free.")
        if current_time < row["verified_at"] or current_time > row["recheck_after"]:
            raise FreeTierVerificationError("The provider/model free-tier verification is outside its validity window.")
        return dict(row)

    def close(self) -> None:
        self._connection.close()

    def __enter__(self) -> "SQLiteFreeTierRegistry":
        return self

    def __exit__(self, exc_type, exc, traceback) -> None:
        self.close()
