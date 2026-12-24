"""PostgreSQL atomic UTC daily provider request quota adapter."""
from __future__ import annotations

from datetime import datetime, timezone
from typing import Any, Callable

from .quota_ledger import DailyQuotaExceeded


class PostgreSQLDailyUsageLedger:
    """Atomically consume provider request slots using one conditional upsert."""

    def __init__(self, connection_factory: Callable[[], Any]):
        if not callable(connection_factory):
            raise ValueError("An explicit PostgreSQL connection factory is required.")
        self._connection_factory = connection_factory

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
                f"Could not validate PostgreSQL daily quota connection: {type(exc).__name__}"
            ) from exc
        if not callable(cursor_factory):
            close_after_validation_failure()
            raise RuntimeError("Connection factory must return a DB-API connection.")
        if autocommit:
            close_after_validation_failure()
            raise RuntimeError(
                "PostgreSQL daily quota connections must have autocommit disabled."
            )
        return connection

    def reserve(self, provider_id: str, daily_limit: int,
                now: datetime | None = None) -> int:
        if not isinstance(provider_id, str) or not provider_id.strip():
            raise ValueError("provider_id must be non-empty text.")
        if not isinstance(daily_limit, int) or isinstance(daily_limit, bool) or daily_limit <= 0:
            raise ValueError("daily_limit must be a positive integer.")
        utc_day = None
        if now is not None:
            if not isinstance(now, datetime) or now.tzinfo is None:
                raise ValueError("now must be a timezone-aware datetime.")
            utc_day = now.astimezone(timezone.utc).date()
        try:
            connection = self._connection_factory()
        except Exception as exc:
            raise RuntimeError(f"Could not connect to PostgreSQL: {type(exc).__name__}") from exc
        cursor = None
        try:
            cursor = connection.cursor()
            if utc_day is None:
                # Use the database UTC date so skewed workers cannot split
                # one provider's daily request budget across different dates.
                date_expression = "(clock_timestamp() AT TIME ZONE 'UTC')::date"
                parameters = (provider_id, daily_limit)
            else:
                date_expression = "%s"
                parameters = (provider_id, utc_day, daily_limit)
            cursor.execute(
                f"""INSERT INTO provider_daily_usage(provider_id,utc_date,requests)
                    VALUES (%s,{date_expression},1)
                    ON CONFLICT(provider_id,utc_date)
                    DO UPDATE SET requests=provider_daily_usage.requests+1
                    WHERE provider_daily_usage.requests < %s
                    RETURNING requests""",
                parameters,
            )
            row = cursor.fetchone()
            if row is None:
                connection.rollback()
                raise DailyQuotaExceeded("Daily provider request limit reached.")
            count = row[0]
            if not isinstance(count, int) or isinstance(count, bool) or count < 1:
                raise RuntimeError("PostgreSQL returned an invalid daily quota count.")
            connection.commit()
            return count
        except DailyQuotaExceeded:
            raise
        except Exception as exc:
            connection.rollback()
            raise RuntimeError(
                f"Could not reserve daily provider quota: {type(exc).__name__}"
            ) from exc
        finally:
            if cursor is not None:
                cursor.close()
            connection.close()
