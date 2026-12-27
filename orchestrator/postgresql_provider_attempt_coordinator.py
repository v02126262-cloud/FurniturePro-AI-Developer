"""Parent-owned PostgreSQL provider-attempt preparation primitives.

This coordinator owns one DB-API transaction per preparation. It never performs
provider I/O and never changes queue state.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Callable
import re
import uuid

from .token_quota import DailyTokenBudgetExceeded, TokenUsageUnavailable


_ATTEMPT_ID = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,63}$")
_DIGEST = re.compile(r"^[a-f0-9]{64}$")


class PostgreSQLProviderAttemptError(RuntimeError):
    """A PostgreSQL provider attempt cannot be prepared safely."""


@dataclass(frozen=True)
class PreparedPostgreSQLProviderAttempt:
    attempt_id: str
    task_id: str
    worker_id: str
    lease_generation: int
    provider_id: str
    model_id: str
    utc_date: str
    daily_request_count: int
    state: str
    token_reservation_id: str | None = None
    reserved_max_tokens: int | None = None


class PostgreSQLProviderAttemptCoordinator:
    """Prepare a fenced attempt, request slot and optional token reservation atomically.

    A single caller-owned DB-API connection is used for every read and write.
    Existing ledger adapters are deliberately not called because they commit
    their own connections and would break atomicity.
    """

    def __init__(self, connection_factory: Callable[[], Any]):
        if not callable(connection_factory):
            raise ValueError("An explicit PostgreSQL connection factory is required.")
        self._connection_factory = connection_factory

    def _connect(self):
        try:
            connection = self._connection_factory()
        except Exception as exc:
            raise PostgreSQLProviderAttemptError(
                f"Could not connect to PostgreSQL: {type(exc).__name__}"
            ) from exc
        try:
            if not callable(getattr(connection, "cursor", None)):
                raise PostgreSQLProviderAttemptError("A DB-API connection is required.")
            if getattr(connection, "autocommit", False):
                raise PostgreSQLProviderAttemptError(
                    "Provider-attempt connections must have autocommit disabled."
                )
        except Exception:
            try:
                connection.close()
            except Exception:
                pass
            raise
        return connection

    @staticmethod
    def _validate(
        *, attempt_id, task_id, worker_id, lease_generation, provider_id,
        model_id, role, phase, request_digest, daily_limit,
        token_daily_limit, max_tokens_per_request,
    ):
        if not isinstance(attempt_id, str) or not _ATTEMPT_ID.fullmatch(attempt_id):
            raise ValueError("attempt_id must be 1-64 safe ASCII characters.")
        for name, value in (("task_id", task_id), ("worker_id", worker_id),
                            ("provider_id", provider_id), ("model_id", model_id),
                            ("role", role)):
            if not isinstance(value, str) or not value.strip():
                raise ValueError(f"{name} must be non-empty text.")
        if phase is not None and (not isinstance(phase, str) or not phase.strip()):
            raise ValueError("phase must be non-empty text when supplied.")
        if not isinstance(lease_generation, int) or isinstance(lease_generation, bool) or lease_generation < 1:
            raise ValueError("lease_generation must be a positive integer.")
        if not isinstance(request_digest, str) or not _DIGEST.fullmatch(request_digest):
            raise ValueError("request_digest must be a lowercase SHA-256 hex digest.")
        for name, value in (("daily_limit", daily_limit),):
            if not isinstance(value, int) or isinstance(value, bool) or value < 1:
                raise ValueError(f"{name} must be a positive integer.")
        if (token_daily_limit is None) != (max_tokens_per_request is None):
            raise ValueError("token_daily_limit and max_tokens_per_request must be supplied together.")
        if token_daily_limit is not None:
            for name, value in (("token_daily_limit", token_daily_limit),
                                ("max_tokens_per_request", max_tokens_per_request)):
                if not isinstance(value, int) or isinstance(value, bool) or value < 1:
                    raise ValueError(f"{name} must be a positive integer.")
            if max_tokens_per_request > token_daily_limit:
                raise ValueError("max_tokens_per_request cannot exceed token_daily_limit.")

    @staticmethod
    def _database_time(cursor, requested: datetime | None):
        if requested is not None:
            if not isinstance(requested, datetime) or requested.tzinfo is None:
                raise ValueError("now must be a timezone-aware datetime.")
            return requested.astimezone(timezone.utc)
        cursor.execute("SELECT clock_timestamp()")
        row = cursor.fetchone()
        if row is None or not isinstance(row[0], datetime) or row[0].tzinfo is None:
            raise PostgreSQLProviderAttemptError(
                "PostgreSQL did not return an aware transaction timestamp."
            )
        return row[0].astimezone(timezone.utc)

    @staticmethod
    def _lock_token_budget(cursor, provider_id: str, model_id: str):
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
            raise PostgreSQLProviderAttemptError(
                "Could not acquire the provider token-budget serialization lock."
            )

    @staticmethod
    def _token_reservation(
        cursor, *, attempt_id, provider_id, model_id, utc_day, moment,
        daily_limit, max_tokens_per_request,
    ):
        PostgreSQLProviderAttemptCoordinator._lock_token_budget(
            cursor, provider_id, model_id
        )
        cursor.execute(
            """SELECT daily_limit FROM provider_token_budget_limits
               WHERE provider_id=%s AND model_id=%s
               ORDER BY configured_at DESC,limit_id DESC LIMIT 1""",
            (provider_id, model_id),
        )
        latest = cursor.fetchone()
        effective_limit = min(daily_limit, int(latest[0])) if latest else daily_limit
        if max_tokens_per_request > effective_limit:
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
        if int(usage[1] or 0):
            raise TokenUsageUnavailable(
                "A previous provider attempt had no exact token counts; token-budget enforcement is paused."
            )
        if int(usage[0] or 0) + int(reserved[0] or 0) + max_tokens_per_request > effective_limit:
            raise DailyTokenBudgetExceeded(
                "Daily token budget cannot safely reserve the maximum for another request."
            )
        reservation_id = uuid.uuid4().hex
        cursor.execute(
            """INSERT INTO provider_token_reservations(
                   reservation_id,provider_id,model_id,utc_date,reserved_tokens,
                   created_at,attempt_id
               ) VALUES (%s,%s,%s,%s,%s,%s,%s)""",
            (reservation_id,provider_id,model_id,utc_day,max_tokens_per_request,
             moment,attempt_id),
        )
        cursor.execute(
            """INSERT INTO provider_token_reservation_events(
                   reservation_id,provider_id,model_id,utc_date,event_type,
                   token_count,recorded_at,attempt_id
               ) VALUES (%s,%s,%s,%s,'reserved',%s,%s,%s)""",
            (reservation_id,provider_id,model_id,utc_day,max_tokens_per_request,
             moment,attempt_id),
        )
        return reservation_id


    def mark_dispatch_intent(self, attempt_id: str) -> PreparedPostgreSQLProviderAttempt:
        """Commit durable dispatch intent before the caller performs provider I/O.

        Replays are idempotent. A prepared attempt whose exact queue lease is
        no longer live is rejected; callers must not dispatch it.
        """
        if not isinstance(attempt_id, str) or not _ATTEMPT_ID.fullmatch(attempt_id):
            raise ValueError("attempt_id must be 1-64 safe ASCII characters.")
        connection = self._connect()
        cursor = None
        try:
            cursor = connection.cursor()
            cursor.execute(
                """SELECT task_id,worker_id,lease_generation,provider_id,model_id,
                          utc_date,daily_request_count,state,token_reservation_id,
                          reserved_tokens,role,phase,request_digest
                   FROM provider_attempt_states WHERE attempt_id=%s FOR UPDATE""",
                (attempt_id,),
            )
            row = cursor.fetchone()
            if row is None:
                raise PostgreSQLProviderAttemptError("Unknown provider attempt.")
            (task_id,worker_id,lease_generation,provider_id,model_id,utc_day,
             daily_count,state,token_reservation_id,reserved_tokens,role,phase,
             request_digest) = row
            if state == "dispatch_intent":
                cursor.execute(
                    """SELECT 1 FROM provider_attempt_state_events
                       WHERE attempt_id=%s AND event_type='dispatch_intent'
                         AND event_digest=%s""",
                    (attempt_id,request_digest),
                )
                if cursor.fetchone() is None:
                    raise PostgreSQLProviderAttemptError(
                        "Dispatch state is missing its immutable transition evidence."
                    )
                if token_reservation_id is not None:
                    cursor.execute(
                        """SELECT 1 FROM provider_token_reservation_events
                           WHERE reservation_id=%s AND attempt_id=%s
                             AND event_type='dispatch_intent' AND token_count=0""",
                        (token_reservation_id,attempt_id),
                    )
                    if cursor.fetchone() is None:
                        raise PostgreSQLProviderAttemptError(
                            "Dispatch state is missing its token-reservation marker."
                        )
                connection.commit()
                return PreparedPostgreSQLProviderAttempt(
                    attempt_id,task_id,worker_id,lease_generation,provider_id,
                    model_id,utc_day.isoformat(),int(daily_count),state,
                    token_reservation_id,reserved_tokens,
                )
            if state != "prepared":
                raise PostgreSQLProviderAttemptError(
                    "Only a prepared provider attempt can enter dispatch."
                )

            cursor.execute(
                """SELECT status,worker_id,lease_generation,lease_until
                   FROM queued_tasks WHERE task_id=%s FOR UPDATE""",
                (task_id,),
            )
            claim = cursor.fetchone()
            moment = self._database_time(cursor, None)
            lease_until = claim[3] if claim is not None else None
            if isinstance(lease_until, str):
                try:
                    lease_until = datetime.fromisoformat(lease_until)
                except ValueError:
                    lease_until = None
            if (claim is None or claim[0] != "claimed"
                    or claim[1] != worker_id or claim[2] != lease_generation
                    or not isinstance(lease_until, datetime)
                    or lease_until.tzinfo is None
                    or lease_until.astimezone(timezone.utc) <= moment):
                raise PostgreSQLProviderAttemptError(
                    "The exact queue lease is no longer live; provider dispatch is forbidden."
                )

            if token_reservation_id is not None:
                cursor.execute(
                    """SELECT provider_id,model_id,utc_date,reserved_tokens,attempt_id
                       FROM provider_token_reservations
                       WHERE reservation_id=%s FOR UPDATE""",
                    (token_reservation_id,),
                )
                reservation = cursor.fetchone()
                if (reservation is None
                        or tuple(reservation) != (
                            provider_id,model_id,utc_day,reserved_tokens,attempt_id
                        )):
                    raise PostgreSQLProviderAttemptError(
                        "The active token reservation does not match the provider attempt."
                    )
                cursor.execute(
                    """INSERT INTO provider_token_reservation_events(
                           reservation_id,provider_id,model_id,utc_date,event_type,
                           token_count,recorded_at,attempt_id
                       ) VALUES (%s,%s,%s,%s,'dispatch_intent',0,%s,%s)""",
                    (token_reservation_id,provider_id,model_id,utc_day,moment,attempt_id),
                )

            cursor.execute(
                """UPDATE provider_attempt_states
                   SET state='dispatch_intent' WHERE attempt_id=%s AND state='prepared'""",
                (attempt_id,),
            )
            if cursor.rowcount != 1:
                raise PostgreSQLProviderAttemptError(
                    "Provider attempt state changed before dispatch marker commit."
                )
            cursor.execute(
                """INSERT INTO provider_attempt_state_events(
                       attempt_id,event_type,event_digest
                   ) VALUES (%s,'dispatch_intent',%s)""",
                (attempt_id,request_digest),
            )
            connection.commit()
            return PreparedPostgreSQLProviderAttempt(
                attempt_id,task_id,worker_id,lease_generation,provider_id,
                model_id,utc_day.isoformat(),int(daily_count),"dispatch_intent",
                token_reservation_id,reserved_tokens,
            )
        except Exception as exc:
            try:
                connection.rollback()
            except Exception:
                pass
            if isinstance(exc, (ValueError, PostgreSQLProviderAttemptError)):
                raise
            raise PostgreSQLProviderAttemptError(
                f"Could not persist PostgreSQL dispatch intent: {type(exc).__name__}"
            ) from exc
        finally:
            if cursor is not None:
                try:
                    cursor.close()
                except Exception:
                    pass
            try:
                connection.close()
            except Exception:
                pass

    def prepare_attempt(
        self, *, attempt_id: str, task_id: str, worker_id: str,
        lease_generation: int, provider_id: str, model_id: str, role: str,
        request_digest: str, daily_limit: int, phase: str | None = None,
        now: datetime | None = None, token_daily_limit: int | None = None,
        max_tokens_per_request: int | None = None,
    ) -> PreparedPostgreSQLProviderAttempt:
        self._validate(
            attempt_id=attempt_id,task_id=task_id,worker_id=worker_id,
            lease_generation=lease_generation,provider_id=provider_id,
            model_id=model_id,role=role,phase=phase,request_digest=request_digest,
            daily_limit=daily_limit,token_daily_limit=token_daily_limit,
            max_tokens_per_request=max_tokens_per_request,
        )
        connection = self._connect()
        cursor = None
        try:
            cursor = connection.cursor()
            # Stable per-attempt lock first, followed by queue row, then the
            # provider/model token guard. All competing coordinator paths use
            # this order to avoid duplicate reservations and lock inversion.
            cursor.execute(
                "SELECT pg_advisory_xact_lock(hashtextextended(%s, 731904221))",
                (attempt_id,),
            )
            cursor.execute(
                """SELECT task_id,status,worker_id,lease_generation,lease_until
                   FROM queued_tasks WHERE task_id=%s FOR UPDATE""",
                (task_id,),
            )
            claim = cursor.fetchone()
            if claim is None or claim[1] != "claimed":
                raise PostgreSQLProviderAttemptError("The task is not currently claimed.")
            if claim[2] != worker_id or claim[3] != lease_generation:
                raise PostgreSQLProviderAttemptError(
                    "The task lease identity does not match the supplied fencing claim."
                )
            moment = self._database_time(cursor, now)
            lease_until = claim[4]
            if isinstance(lease_until, str):
                try:
                    lease_until = datetime.fromisoformat(lease_until)
                except ValueError:
                    raise PostgreSQLProviderAttemptError(
                        "The task lease expiry is invalid."
                    ) from None
            if (not isinstance(lease_until, datetime) or lease_until.tzinfo is None
                    or lease_until.astimezone(timezone.utc) <= moment):
                raise PostgreSQLProviderAttemptError("The task lease has expired.")
            utc_day = moment.date()
            identity = (task_id,worker_id,lease_generation,provider_id,model_id,
                        role,phase,request_digest,utc_day,daily_limit)
            cursor.execute(
                """SELECT task_id,worker_id,lease_generation,provider_id,model_id,
                          role,phase,request_digest,utc_date,request_limit,
                          daily_request_count,state,token_reservation_id,reserved_tokens,
                          token_daily_limit
                   FROM provider_attempt_states WHERE attempt_id=%s""",
                (attempt_id,),
            )
            existing = cursor.fetchone()
            if existing is not None:
                stored_identity = tuple(existing[:10])
                if stored_identity != identity:
                    raise PostgreSQLProviderAttemptError(
                        "attempt_id is already bound to a different request identity."
                    )
                stored_token_policy = (existing[13], existing[14])
                requested_token_policy = (max_tokens_per_request, token_daily_limit)
                if (stored_token_policy != requested_token_policy
                        or (existing[12] is not None) != (token_daily_limit is not None)):
                    raise PostgreSQLProviderAttemptError(
                        "attempt_id is already bound to a different token reservation policy."
                    )
                cursor.execute(
                    """SELECT event_type FROM provider_request_events
                       WHERE attempt_id=%s ORDER BY event_id""",
                    (attempt_id,),
                )
                events = [row[0] for row in cursor.fetchall()]
                if not events or events[0] != "started" or events.count("started") != 1:
                    raise PostgreSQLProviderAttemptError(
                        "The existing provider request journal has inconsistent start evidence."
                    )
                connection.commit()
                return PreparedPostgreSQLProviderAttempt(
                    attempt_id,task_id,worker_id,lease_generation,provider_id,
                    model_id,utc_day.isoformat(),int(existing[10]),existing[11],
                    existing[12],existing[13],
                )

            cursor.execute(
                """INSERT INTO provider_daily_usage(provider_id,utc_date,requests)
                   VALUES (%s,%s,1)
                   ON CONFLICT(provider_id,utc_date)
                   DO UPDATE SET requests=provider_daily_usage.requests+1
                   WHERE provider_daily_usage.requests < %s
                   RETURNING requests""",
                (provider_id,utc_day,daily_limit),
            )
            quota = cursor.fetchone()
            if quota is None:
                raise PostgreSQLProviderAttemptError("Daily provider request limit reached.")
            daily_count = int(quota[0])
            token_reservation_id = None
            if token_daily_limit is not None:
                token_reservation_id = self._token_reservation(
                    cursor,attempt_id=attempt_id,provider_id=provider_id,
                    model_id=model_id,utc_day=utc_day,moment=moment,
                    daily_limit=token_daily_limit,
                    max_tokens_per_request=max_tokens_per_request,
                )
            cursor.execute(
                """INSERT INTO provider_attempt_states(
                       attempt_id,task_id,worker_id,lease_generation,provider_id,
                       model_id,role,phase,request_digest,utc_date,request_limit,
                       daily_request_count,token_daily_limit,token_reservation_id,
                       reserved_tokens,state
                   ) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,'prepared')""",
                (attempt_id,task_id,worker_id,lease_generation,provider_id,
                 model_id,role,phase,request_digest,utc_day,daily_limit,daily_count,
                 token_daily_limit,token_reservation_id,max_tokens_per_request),
            )
            cursor.execute(
                """INSERT INTO provider_attempt_state_events(
                       attempt_id,event_type,event_digest
                   ) VALUES (%s,'prepared',%s)""",
                (attempt_id,request_digest),
            )
            cursor.execute(
                """INSERT INTO provider_request_events(
                       attempt_id,occurred_at,provider_id,model_id,role,task_id,
                       phase,event_type
                   ) VALUES (%s,%s,%s,%s,%s,%s,%s,'started')""",
                (attempt_id,moment,provider_id,model_id,role,task_id,phase),
            )
            connection.commit()
            return PreparedPostgreSQLProviderAttempt(
                attempt_id,task_id,worker_id,lease_generation,provider_id,
                model_id,utc_day.isoformat(),daily_count,"prepared",
                token_reservation_id,max_tokens_per_request,
            )
        except Exception as exc:
            try:
                connection.rollback()
            except Exception:
                pass
            if isinstance(exc, (ValueError, DailyTokenBudgetExceeded, TokenUsageUnavailable,
                                PostgreSQLProviderAttemptError)):
                raise
            raise PostgreSQLProviderAttemptError(
                f"Could not prepare PostgreSQL provider attempt: {type(exc).__name__}"
            ) from exc
        finally:
            if cursor is not None:
                try:
                    cursor.close()
                except Exception:
                    pass
            try:
                connection.close()
            except Exception:
                pass
