"""PostgreSQL append-only operator-verified free-tier registry."""
from __future__ import annotations

from datetime import datetime, timezone
from typing import Any, Callable
from urllib.parse import urlparse

from .free_tier_registry import FreeTierVerificationError


class PostgreSQLFreeTierRegistry:
    def __init__(self, connection_factory: Callable[[], Any]):
        if not callable(connection_factory):
            raise ValueError("An explicit PostgreSQL connection factory is required.")
        self._connection_factory = connection_factory

    @staticmethod
    def _time(value: datetime, field: str) -> datetime:
        if not isinstance(value, datetime) or value.tzinfo is None:
            raise ValueError(f"{field} must be a timezone-aware datetime.")
        return value.astimezone(timezone.utc)

    def _connect(self):
        try:
            connection = self._connection_factory()
        except Exception as exc:
            raise RuntimeError(f"Could not connect to PostgreSQL: {type(exc).__name__}") from exc
        def close_after_validation_failure():
            try:
                close = getattr(connection, "close", None)
                if callable(close):
                    close()
            except Exception:
                pass

        try:
            cursor_factory = getattr(connection, "cursor", None)
            autocommit = getattr(connection, "autocommit", False)
        except Exception as exc:
            close_after_validation_failure()
            raise RuntimeError(
                f"Could not validate PostgreSQL free-tier registry connection: {type(exc).__name__}"
            ) from exc
        if not callable(cursor_factory):
            close_after_validation_failure()
            raise RuntimeError("Connection factory must return a DB-API connection.")
        if autocommit:
            close_after_validation_failure()
            raise RuntimeError(
                "PostgreSQL free-tier registry connections must have autocommit disabled."
            )
        return connection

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
        if (parsed is None or parsed.scheme != "https" or not parsed.netloc
                or parsed.username or parsed.password):
            raise ValueError("source_url must be a credential-free HTTPS URL.")
        connection = self._connect()
        cursor = None
        try:
            cursor = connection.cursor()
            cursor.execute(
                "SELECT pg_advisory_xact_lock(%s, hashtext(%s))",
                (731904222, f"{len(provider_id)}:{provider_id}{model_id}"),
            )
            cursor.execute(
                """INSERT INTO free_tier_verifications(
                       provider_id,model_id,status,verified_at,recheck_after,source_name,source_url
                   ) VALUES (%s,%s,%s,%s,%s,%s,%s)
                   RETURNING verification_id""",
                (provider_id,model_id,status,verified,recheck,source_name,source_url),
            )
            row = cursor.fetchone()
            verification_id = int(row[0])
            connection.commit()
            return verification_id
        except Exception as exc:
            connection.rollback()
            if isinstance(exc, ValueError):
                raise
            raise RuntimeError(
                f"Could not save free-tier verification: {type(exc).__name__}"
            ) from exc
        finally:
            if cursor is not None:
                cursor.close()
            connection.close()

    def require_current_free(self, provider_id: str, model_id: str,
                             now: datetime | None = None) -> dict:
        current_time = self._time(now, "now") if now is not None else None
        connection = self._connect()
        cursor = None
        try:
            cursor = connection.cursor()
            clock_column = ",clock_timestamp()" if current_time is None else ""
            cursor.execute(
                f"""SELECT verification_id,provider_id,model_id,status,verified_at,
                           recheck_after,source_name,source_url{clock_column}
                    FROM free_tier_verifications
                    WHERE provider_id=%s AND model_id=%s
                    ORDER BY verified_at DESC,verification_id DESC LIMIT 1""",
                (provider_id,model_id),
            )
            row = cursor.fetchone()
            if row is None:
                raise FreeTierVerificationError(
                    "No operator-verified free-tier record exists for this provider/model."
                )
            if current_time is None:
                current_time = self._time(row[8], "PostgreSQL clock timestamp")
            verified_at, recheck_after = row[4], row[5]
            if isinstance(verified_at, str):
                verified_at = datetime.fromisoformat(verified_at)
            if isinstance(recheck_after, str):
                recheck_after = datetime.fromisoformat(recheck_after)
            if row[3] != "free":
                raise FreeTierVerificationError(
                    "The latest provider/model verification is not free."
                )
            if (verified_at.tzinfo is None or recheck_after.tzinfo is None
                    or current_time < verified_at or current_time > recheck_after):
                raise FreeTierVerificationError(
                    "The provider/model free-tier verification is outside its validity window."
                )
            columns = ("verification_id","provider_id","model_id","status",
                       "verified_at","recheck_after","source_name","source_url")
            return dict(zip(columns, row[:8]))
        except Exception as exc:
            if isinstance(exc, FreeTierVerificationError):
                raise
            raise RuntimeError(
                f"Could not read free-tier verification: {type(exc).__name__}"
            ) from exc
        finally:
            if cursor is not None:
                cursor.close()
            connection.close()
