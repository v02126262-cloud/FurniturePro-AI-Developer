"""PostgreSQL exact-token daily budget ledger with serialized reservations."""
from __future__ import annotations

from datetime import datetime, timezone
from typing import Any, Callable
import uuid

from .token_quota import DailyTokenBudgetExceeded, TokenUsageUnavailable


def _identity(provider_id: str, model_id: str, now: datetime | None):
    for name, value in (("provider_id", provider_id), ("model_id", model_id)):
        if not isinstance(value, str) or not value.strip():
            raise ValueError(f"{name} must be non-empty text.")
    if now is None:
        return None, None
    if not isinstance(now, datetime) or now.tzinfo is None:
        raise ValueError("now must be a timezone-aware datetime.")
    utc = now.astimezone(timezone.utc)
    return utc.date(), utc


def _database_identity(cursor, provider_id: str, model_id: str,
                       now: datetime | None):
    """Resolve the UTC accounting day from PostgreSQL unless explicitly overridden."""
    utc_day, moment = _identity(provider_id, model_id, now)
    if moment is not None:
        return utc_day, moment
    cursor.execute("SELECT clock_timestamp()")
    row = cursor.fetchone()
    if (row is None or len(row) != 1
            or not isinstance(row[0], datetime) or row[0].tzinfo is None):
        raise ValueError("PostgreSQL did not return an aware current clock timestamp.")
    moment = row[0].astimezone(timezone.utc)
    return moment.date(), moment


def _positive_int(name: str, value: int):
    if not isinstance(value, int) or isinstance(value, bool) or value <= 0:
        raise ValueError(f"{name} must be a positive integer.")


def _token_count(name: str, value: int | None):
    if value is not None and (
        not isinstance(value, int) or isinstance(value, bool) or value < 0
    ):
        raise ValueError(f"{name} must be a non-negative integer.")


class PostgreSQLDailyTokenUsageLedger:
    """PostgreSQL token budget adapter; no driver is imported or installed."""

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
                f"Could not validate PostgreSQL token-budget connection: {type(exc).__name__}"
            ) from exc
        if not callable(cursor_factory):
            close_after_validation_failure()
            raise RuntimeError("Connection factory must return a DB-API connection.")
        if autocommit:
            close_after_validation_failure()
            raise RuntimeError(
                "PostgreSQL token-budget connections must have autocommit disabled."
            )
        return connection

    @staticmethod
    def _lock_budget(cursor, provider_id: str, model_id: str):
        cursor.execute(
            """INSERT INTO provider_token_budget_guard(provider_id,model_id)
               VALUES (%s,%s) ON CONFLICT(provider_id,model_id) DO NOTHING""",
            (provider_id, model_id),
        )
        cursor.execute(
            """SELECT provider_id FROM provider_token_budget_guard
               WHERE provider_id=%s AND model_id=%s FOR UPDATE""",
            (provider_id, model_id),
        )
        if cursor.fetchone() is None:
            raise RuntimeError("Could not acquire provider token-budget serialization lock.")

    def configure_limit(self, provider_id: str, model_id: str, daily_limit: int,
                        now: datetime | None = None) -> None:
        _identity(provider_id, model_id, now)
        _positive_int("daily_limit", daily_limit)
        connection = self._connect()
        cursor = None
        try:
            cursor = connection.cursor()
            self._lock_budget(cursor, provider_id, model_id)
            _, moment = _database_identity(cursor, provider_id, model_id, now)
            cursor.execute(
                """SELECT daily_limit FROM provider_token_budget_limits
                   WHERE provider_id=%s AND model_id=%s
                   ORDER BY configured_at DESC,limit_id DESC LIMIT 1""",
                (provider_id, model_id),
            )
            latest = cursor.fetchone()
            if latest is None or latest[0] != daily_limit:
                cursor.execute(
                    """INSERT INTO provider_token_budget_limits(
                           provider_id,model_id,daily_limit,configured_at
                       ) VALUES (%s,%s,%s,%s)""",
                    (provider_id, model_id, daily_limit, moment),
                )
            connection.commit()
        except Exception as exc:
            connection.rollback()
            if isinstance(exc, ValueError):
                raise
            raise RuntimeError(f"Could not persist token budget policy: {type(exc).__name__}") from exc
        finally:
            if cursor is not None:
                cursor.close()
            connection.close()

    def reserve(self, provider_id: str, model_id: str, daily_limit: int,
                max_tokens_per_request: int, now: datetime | None = None, *, attempt_id: str | None = None) -> str:
        _identity(provider_id, model_id, now)
        if attempt_id is not None and (not isinstance(attempt_id, str) or not attempt_id.strip() or len(attempt_id) > 64):
            raise ValueError("attempt_id must be short non-empty text when supplied.")
        _positive_int("daily_limit", daily_limit)
        _positive_int("max_tokens_per_request", max_tokens_per_request)
        if max_tokens_per_request > daily_limit:
            raise ValueError("max_tokens_per_request cannot exceed daily_limit.")
        reservation_id = uuid.uuid4().hex
        connection = self._connect()
        cursor = None
        try:
            cursor = connection.cursor()
            self._lock_budget(cursor, provider_id, model_id)
            utc_day, moment = _database_identity(cursor, provider_id, model_id, now)
            cursor.execute(
                """SELECT daily_limit FROM provider_token_budget_limits
                   WHERE provider_id=%s AND model_id=%s
                   ORDER BY configured_at DESC,limit_id DESC LIMIT 1""",
                (provider_id, model_id),
            )
            latest = cursor.fetchone()
            effective_daily_limit = (
                min(daily_limit, int(latest[0])) if latest is not None else daily_limit
            )
            if max_tokens_per_request > effective_daily_limit:
                raise DailyTokenBudgetExceeded(
                    "The reservation exceeds the latest persisted daily token policy."
                )
            cursor.execute(
                """SELECT COALESCE(SUM(input_tokens+output_tokens),0),
                          COALESCE(SUM(CASE WHEN metered=false THEN 1 ELSE 0 END),0)
                   FROM provider_daily_token_events
                   WHERE provider_id=%s AND model_id=%s AND utc_date=%s""",
                (provider_id, model_id, utc_day),
            )
            usage = cursor.fetchone()
            cursor.execute(
                """SELECT COALESCE(SUM(reserved_tokens),0)
                   FROM provider_token_reservations
                   WHERE provider_id=%s AND model_id=%s AND utc_date=%s""",
                (provider_id, model_id, utc_day),
            )
            reserved = cursor.fetchone()
            used = int(usage[0] or 0)
            unmetered = int(usage[1] or 0)
            outstanding = int(reserved[0] or 0)
            if unmetered:
                raise TokenUsageUnavailable(
                    "A previous provider attempt had no exact token counts; token-budget enforcement is paused."
                )
            if used + outstanding + max_tokens_per_request > effective_daily_limit:
                raise DailyTokenBudgetExceeded(
                    "Daily token budget cannot safely reserve the maximum for another request."
                )
            cursor.execute(
                """INSERT INTO provider_token_reservations(
                       reservation_id,provider_id,model_id,utc_date,reserved_tokens,created_at,attempt_id
                   ) VALUES (%s,%s,%s,%s,%s,%s,%s)""",
                (reservation_id, provider_id, model_id, utc_day,
                 max_tokens_per_request, moment, attempt_id),
            )
            cursor.execute(
                """INSERT INTO provider_token_reservation_events(
                       reservation_id,provider_id,model_id,utc_date,event_type,
                       token_count,recorded_at,attempt_id
                   ) VALUES (%s,%s,%s,%s,'reserved',%s,%s,%s)""",
                (reservation_id, provider_id, model_id, utc_day,
                 max_tokens_per_request, moment, attempt_id),
            )
            connection.commit()
            return reservation_id
        except (DailyTokenBudgetExceeded, TokenUsageUnavailable, ValueError):
            connection.rollback()
            raise
        except Exception as exc:
            connection.rollback()
            raise RuntimeError(f"Could not reserve daily token budget: {type(exc).__name__}") from exc
        finally:
            if cursor is not None:
                cursor.close()
            connection.close()

    def mark_dispatch_intent(self, reservation_id: str, now: datetime | None = None) -> None:
        """Lock and append the durable marker immediately before provider dispatch."""
        if not isinstance(reservation_id, str) or not reservation_id:
            raise ValueError("reservation_id must be non-empty text.")
        connection = self._connect()
        cursor = None
        try:
            cursor = connection.cursor()
            cursor.execute(
                """SELECT provider_id,model_id,utc_date,attempt_id
                   FROM provider_token_reservations WHERE reservation_id=%s FOR UPDATE""",
                (reservation_id,),
            )
            reservation = cursor.fetchone()
            if reservation is None:
                raise ValueError("Unknown or already finalized token reservation.")
            provider_id, model_id, utc_day, attempt_id = reservation
            self._lock_budget(cursor, provider_id, model_id)
            _, moment = _database_identity(cursor, provider_id, model_id, now)
            cursor.execute(
                """INSERT INTO provider_token_reservation_events(
                       reservation_id,provider_id,model_id,utc_date,event_type,
                       token_count,recorded_at,attempt_id
                   ) VALUES (%s,%s,%s,%s,'dispatch_intent',0,%s,%s)""",
                (reservation_id,provider_id,model_id,utc_day,moment,attempt_id),
            )
            connection.commit()
        except Exception as exc:
            connection.rollback()
            if isinstance(exc, ValueError):
                raise
            raise RuntimeError(f"Could not persist token dispatch intent: {type(exc).__name__}") from exc
        finally:
            if cursor is not None:
                cursor.close()
            connection.close()

    def release_not_dispatched(self, reservation_id: str, now: datetime | None = None) -> bool:
        """Release under row lock only if no dispatch-intent event exists."""
        if not isinstance(reservation_id, str) or not reservation_id:
            raise ValueError("reservation_id must be non-empty text.")
        connection = self._connect()
        cursor = None
        try:
            cursor = connection.cursor()
            cursor.execute(
                """SELECT provider_id,model_id,utc_date,attempt_id
                   FROM provider_token_reservations WHERE reservation_id=%s FOR UPDATE""",
                (reservation_id,),
            )
            reservation = cursor.fetchone()
            if reservation is None:
                connection.commit()
                return False
            provider_id, model_id, utc_day, attempt_id = reservation
            if attempt_id is None:
                connection.rollback()
                return False
            self._lock_budget(cursor, provider_id, model_id)
            cursor.execute(
                """SELECT 1 FROM provider_token_reservation_events
                   WHERE reservation_id=%s AND event_type='dispatch_intent'""",
                (reservation_id,),
            )
            if cursor.fetchone() is not None:
                connection.rollback()
                return False
            _, moment = _database_identity(cursor, provider_id, model_id, now)
            cursor.execute(
                """INSERT INTO provider_token_reservation_events(
                       reservation_id,provider_id,model_id,utc_date,event_type,
                       token_count,recorded_at,attempt_id
                   ) VALUES (%s,%s,%s,%s,'not_sent',0,%s,%s)""",
                (reservation_id,provider_id,model_id,utc_day,moment,attempt_id),
            )
            cursor.execute(
                "DELETE FROM provider_token_reservations WHERE reservation_id=%s",
                (reservation_id,),
            )
            if cursor.rowcount != 1:
                raise ValueError("Token reservation changed during safe release.")
            connection.commit()
            return True
        except Exception as exc:
            connection.rollback()
            if isinstance(exc, ValueError):
                raise
            raise RuntimeError(f"Could not safely release token reservation: {type(exc).__name__}") from exc
        finally:
            if cursor is not None:
                cursor.close()
            connection.close()

    def release_confirmed_not_sent(self, reservation_id: str, now: datetime | None = None) -> bool:
        """Release only when the immutable provider journal proves this attempt was not sent.

        The operation is retry-safe: an already-written matching terminal event is
        treated as success when the active reservation row has already been deleted.
        """
        if not isinstance(reservation_id, str) or not reservation_id:
            raise ValueError("reservation_id must be non-empty text.")
        connection = self._connect()
        cursor = None
        try:
            cursor = connection.cursor()
            cursor.execute(
                """SELECT provider_id,model_id,utc_date,attempt_id
                   FROM provider_token_reservations WHERE reservation_id=%s FOR UPDATE""",
                (reservation_id,),
            )
            reservation = cursor.fetchone()
            if reservation is None:
                cursor.execute(
                    """SELECT 1 FROM provider_token_reservation_events
                       WHERE reservation_id=%s AND event_type='not_sent'""",
                    (reservation_id,),
                )
                already_released = cursor.fetchone() is not None
                connection.commit()
                return already_released
            provider_id, model_id, utc_day, attempt_id = reservation
            if attempt_id is None:
                connection.rollback()
                return False
            self._lock_budget(cursor, provider_id, model_id)
            cursor.execute(
                """SELECT 1
                   FROM provider_request_events started
                   JOIN provider_request_events terminal
                     ON terminal.attempt_id=started.attempt_id
                   WHERE started.attempt_id=%s
                     AND started.event_type='started'
                     AND terminal.event_type='not_sent'
                     AND started.provider_id=%s AND terminal.provider_id=%s
                     AND started.model_id=%s AND terminal.model_id=%s
                     AND (started.occurred_at AT TIME ZONE 'UTC')::date=%s
                   LIMIT 1""",
                (attempt_id,provider_id,provider_id,model_id,model_id,utc_day),
            )
            if cursor.fetchone() is None:
                connection.rollback()
                return False
            _, moment = _database_identity(cursor, provider_id, model_id, now)
            cursor.execute(
                """INSERT INTO provider_token_reservation_events(
                       reservation_id,provider_id,model_id,utc_date,event_type,
                       token_count,recorded_at,attempt_id
                   ) VALUES (%s,%s,%s,%s,'not_sent',0,%s,%s)""",
                (reservation_id,provider_id,model_id,utc_day,moment,attempt_id),
            )
            cursor.execute(
                "DELETE FROM provider_token_reservations WHERE reservation_id=%s",
                (reservation_id,),
            )
            if cursor.rowcount != 1:
                raise ValueError("Token reservation changed during confirmed not-sent release.")
            connection.commit()
            return True
        except Exception as exc:
            connection.rollback()
            if isinstance(exc, ValueError):
                raise
            raise RuntimeError(
                f"Could not release confirmed not-sent token reservation: {type(exc).__name__}"
            ) from exc
        finally:
            if cursor is not None:
                cursor.close()
            connection.close()

    def recover_not_dispatched(self, older_than: datetime) -> tuple[str, ...]:
        """Idempotently release stale active reservations with no dispatch marker."""
        if not isinstance(older_than, datetime) or older_than.tzinfo is None:
            raise ValueError("older_than must be a timezone-aware datetime.")
        connection = self._connect()
        cursor = None
        try:
            cursor = connection.cursor()
            cursor.execute(
                """SELECT reservation_id FROM provider_token_reservations active
                   WHERE created_at <= %s
                     AND active.attempt_id IS NOT NULL
                     AND NOT EXISTS (
                         SELECT 1 FROM provider_token_reservation_events e
                         WHERE e.reservation_id=active.reservation_id
                           AND e.event_type='dispatch_intent'
                     )
                   ORDER BY created_at,reservation_id""",
                (older_than.astimezone(timezone.utc),),
            )
            candidates = tuple(row[0] for row in cursor.fetchall())
        except Exception as exc:
            connection.rollback()
            raise RuntimeError(f"Could not inspect stale token reservations: {type(exc).__name__}") from exc
        finally:
            if cursor is not None:
                cursor.close()
            connection.close()
        released = []
        for reservation_id in candidates:
            if self.release_not_dispatched(reservation_id):
                released.append(reservation_id)
        return tuple(released)

    def settle(self, reservation_id: str, input_tokens: int | None,
               output_tokens: int | None, now: datetime | None = None) -> dict:
        if not isinstance(reservation_id, str) or not reservation_id:
            raise ValueError("reservation_id must be non-empty text.")
        metered = input_tokens is not None and output_tokens is not None
        if not metered and (input_tokens is not None or output_tokens is not None):
            raise ValueError("Both exact token counts are required.")
        _token_count("input_tokens", input_tokens)
        _token_count("output_tokens", output_tokens)
        connection = self._connect()
        cursor = None
        try:
            cursor = connection.cursor()
            cursor.execute(
                """SELECT provider_id,model_id,utc_date,reserved_tokens,attempt_id
                   FROM provider_token_reservations WHERE reservation_id=%s FOR UPDATE""",
                (reservation_id,),
            )
            reservation = cursor.fetchone()
            if reservation is None:
                raise ValueError("Unknown or already settled token reservation.")
            provider_id, model_id, utc_day, reserved_tokens = reservation[:4]
            attempt_id = reservation[4] if len(reservation) > 4 else None
            _identity(provider_id, model_id, now)
            self._lock_budget(cursor, provider_id, model_id)
            _, moment = _database_identity(cursor, provider_id, model_id, now)
            cursor.execute(
                """INSERT INTO provider_daily_token_events(
                       provider_id,model_id,utc_date,input_tokens,output_tokens,metered,recorded_at
                   ) VALUES (%s,%s,%s,%s,%s,%s,%s)
                   RETURNING event_id""",
                (provider_id, model_id, utc_day, input_tokens, output_tokens, metered, moment),
            )
            usage_event = cursor.fetchone()
            if (usage_event is None or len(usage_event) != 1
                    or not isinstance(usage_event[0], int)
                    or isinstance(usage_event[0], bool) or usage_event[0] < 1):
                raise RuntimeError("PostgreSQL did not return a valid token-usage event ID.")
            usage_event_id = usage_event[0]
            cursor.execute(
                """INSERT INTO provider_token_reservation_events(
                       reservation_id,provider_id,model_id,utc_date,event_type,
                       token_count,recorded_at,usage_event_id,attempt_id
                   ) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s)""",
                (reservation_id, provider_id, model_id, utc_day,
                 "settled" if metered else "unknown",
                 input_tokens + output_tokens if metered else 0,
                 moment, usage_event_id, attempt_id),
            )
            cursor.execute(
                "DELETE FROM provider_token_reservations WHERE reservation_id=%s",
                (reservation_id,),
            )
            if cursor.rowcount != 1:
                raise ValueError("Token reservation changed during settlement.")
            usage = self._usage_from_cursor(cursor, provider_id, model_id, utc_day)
            connection.commit()
            return usage
        except Exception as exc:
            connection.rollback()
            if isinstance(exc, ValueError):
                raise
            raise RuntimeError(f"Could not settle daily token reservation: {type(exc).__name__}") from exc
        finally:
            if cursor is not None:
                cursor.close()
            connection.close()

    @staticmethod
    def _usage_from_cursor(cursor, provider_id: str, model_id: str, utc_day) -> dict:
        """Build a token-usage snapshot on the caller's current transaction."""
        cursor.execute(
            """SELECT COUNT(*),
                      COALESCE(SUM(CASE WHEN metered=false THEN 1 ELSE 0 END),0),
                      COALESCE(SUM(input_tokens),0),COALESCE(SUM(output_tokens),0)
               FROM provider_daily_token_events
               WHERE provider_id=%s AND model_id=%s AND utc_date=%s""",
            (provider_id, model_id, utc_day),
        )
        row = cursor.fetchone()
        if row is None or len(row) != 4:
            raise RuntimeError("PostgreSQL returned a malformed token-usage summary.")
        input_tokens, output_tokens = int(row[2] or 0), int(row[3] or 0)
        return {
            "utc_date": utc_day.isoformat(),
            "attempts": int(row[0] or 0),
            "unmetered_attempts": int(row[1] or 0),
            "input_tokens": input_tokens,
            "output_tokens": output_tokens,
            "total_tokens": input_tokens + output_tokens,
        }

    def usage(self, provider_id: str, model_id: str, now: datetime | None = None) -> dict:
        _identity(provider_id, model_id, now)
        connection = self._connect()
        cursor = None
        try:
            cursor = connection.cursor()
            utc_day, _ = _database_identity(cursor, provider_id, model_id, now)
            return self._usage_from_cursor(cursor, provider_id, model_id, utc_day)
        except Exception as exc:
            raise RuntimeError(f"Could not read daily token usage: {type(exc).__name__}") from exc
        finally:
            if cursor is not None:
                cursor.close()
            connection.close()

    def check_available(self, provider_id: str, model_id: str, daily_limit: int,
                        now: datetime | None = None) -> dict:
        _identity(provider_id, model_id, now)
        _positive_int("daily_limit", daily_limit)
        connection = self._connect()
        cursor = None
        try:
            cursor = connection.cursor()
            # Serialize this snapshot with reservations, settlements, usage
            # events, and policy changes for the same provider/model bucket.
            self._lock_budget(cursor, provider_id, model_id)
            utc_day, _ = _database_identity(cursor, provider_id, model_id, now)
            current = self._usage_from_cursor(cursor, provider_id, model_id, utc_day)
            cursor.execute(
                """SELECT daily_limit FROM provider_token_budget_limits
                   WHERE provider_id=%s AND model_id=%s
                   ORDER BY configured_at DESC,limit_id DESC LIMIT 1""",
                (provider_id, model_id),
            )
            latest = cursor.fetchone()
            effective_daily_limit = (
                min(daily_limit, int(latest[0])) if latest is not None else daily_limit
            )
            cursor.execute(
                """SELECT COALESCE(SUM(reserved_tokens),0)
                   FROM provider_token_reservations
                   WHERE provider_id=%s AND model_id=%s AND utc_date=%s""",
                (provider_id, model_id, utc_day),
            )
            reserved = cursor.fetchone()
            if reserved is None or len(reserved) != 1:
                raise RuntimeError("PostgreSQL returned a malformed token-reservation summary.")
            reserved_tokens = int(reserved[0] or 0)
            if current["unmetered_attempts"]:
                raise TokenUsageUnavailable(
                    "A previous provider attempt had no exact token counts; token-budget enforcement is paused."
                )
            if current["total_tokens"] + reserved_tokens >= effective_daily_limit:
                raise DailyTokenBudgetExceeded(
                    "Daily provider/model token budget is fully consumed or reserved."
                )
            current["reserved_tokens"] = reserved_tokens
            current["daily_limit"] = effective_daily_limit
            current["remaining_tokens"] = (
                effective_daily_limit - current["total_tokens"] - reserved_tokens
            )
            connection.commit()
            return current
        except (DailyTokenBudgetExceeded, TokenUsageUnavailable, ValueError):
            connection.rollback()
            raise
        except Exception as exc:
            connection.rollback()
            raise RuntimeError(f"Could not check daily token availability: {type(exc).__name__}") from exc
        finally:
            if cursor is not None:
                cursor.close()
            connection.close()

    def record(self, provider_id: str, model_id: str, input_tokens: int | None,
               output_tokens: int | None, now: datetime | None = None) -> dict:
        _identity(provider_id, model_id, now)
        metered = input_tokens is not None and output_tokens is not None
        if not metered and (input_tokens is not None or output_tokens is not None):
            raise ValueError("Both exact input and output token counts are required.")
        _token_count("input_tokens", input_tokens)
        _token_count("output_tokens", output_tokens)
        connection = self._connect()
        cursor = None
        try:
            cursor = connection.cursor()
            self._lock_budget(cursor, provider_id, model_id)
            utc_day, moment = _database_identity(cursor, provider_id, model_id, now)
            cursor.execute(
                """INSERT INTO provider_daily_token_events(
                       provider_id,model_id,utc_date,input_tokens,output_tokens,metered,recorded_at
                   ) VALUES (%s,%s,%s,%s,%s,%s,%s)""",
                (provider_id, model_id, utc_day, input_tokens, output_tokens, metered, moment),
            )
            usage = self._usage_from_cursor(cursor, provider_id, model_id, utc_day)
            connection.commit()
            return usage
        except Exception as exc:
            connection.rollback()
            if isinstance(exc, ValueError):
                raise
            raise RuntimeError(f"Could not record daily token usage: {type(exc).__name__}") from exc
        finally:
            if cursor is not None:
                cursor.close()
            connection.close()
