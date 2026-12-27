"""Parent-owned PostgreSQL provider-attempt preparation primitives.

This coordinator owns one DB-API transaction per preparation. It never performs
provider I/O and never changes queue state.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Callable
import hashlib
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

        Only the first transition authorizes provider I/O. A replay verifies
        the durable marker but raises because the original call may already have
        happened; callers must never interpret a replay as permission to resend.
        A prepared attempt whose exact queue lease is no longer live is rejected.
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
                          reserved_tokens,role,phase,request_digest,
                          require_verified_free_tier
                   FROM provider_attempt_states WHERE attempt_id=%s FOR UPDATE""",
                (attempt_id,),
            )
            row = cursor.fetchone()
            if row is None:
                raise PostgreSQLProviderAttemptError("Unknown provider attempt.")
            (task_id,worker_id,lease_generation,provider_id,model_id,utc_day,
             daily_count,state,token_reservation_id,reserved_tokens,role,phase,
             request_digest,require_verified_free_tier) = row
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
                # A durable dispatch marker means provider I/O may already have
                # happened. Returning the same success shape as a fresh transition
                # could cause a caller to repeat a billable, non-idempotent request.
                # Verify the immutable evidence above, then fail closed on replay.
                raise PostgreSQLProviderAttemptError(
                    "Provider dispatch is already marked; its outcome may be ambiguous "
                    "and the provider call must not be repeated."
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

            if require_verified_free_tier:
                self._require_current_free_tier(cursor, provider_id, model_id, moment)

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


    def finalize_attempt(
        self, attempt_id: str, outcome: str, *,
        input_tokens: int | None = None, output_tokens: int | None = None,
        now: datetime | None = None,
    ) -> PreparedPostgreSQLProviderAttempt:
        """Persist provider outcome and token settlement atomically, without mutating the task queue.

        Provider outcome evidence is accepted even after the task lease expires or
        is reclaimed. Queue completion/retry remains a separate fenced operation.
        """
        if not isinstance(attempt_id, str) or not _ATTEMPT_ID.fullmatch(attempt_id):
            raise ValueError("attempt_id must be 1-64 safe ASCII characters.")
        if outcome not in ("success", "failure", "unknown", "not_sent"):
            raise ValueError("Unsupported provider attempt outcome.")
        if outcome in ("success", "failure"):
            for name, value in (("input_tokens", input_tokens), ("output_tokens", output_tokens)):
                if not isinstance(value, int) or isinstance(value, bool) or value < 0:
                    raise ValueError(f"{name} must be a non-negative integer for a metered outcome.")
        elif input_tokens is not None or output_tokens is not None:
            raise ValueError("Token counts are accepted only for success or failure outcomes.")

        terminal_digest = hashlib.sha256(
            f"{outcome}\\0{input_tokens!r}\\0{output_tokens!r}".encode("ascii")
        ).hexdigest()
        request_event_type = {
            "success": "response_received",
            "failure": "provider_rejected",
            "unknown": "transport_error_unknown",
            "not_sent": "not_sent",
        }[outcome]
        expected_prior_state = "prepared" if outcome == "not_sent" else "dispatch_intent"
        connection = self._connect()
        cursor = None
        try:
            cursor = connection.cursor()
            cursor.execute(
                """SELECT task_id,worker_id,lease_generation,provider_id,model_id,
                          role,phase,utc_date,daily_request_count,state,
                          token_reservation_id,reserved_tokens,terminal_digest,
                          input_tokens,output_tokens,request_digest,usage_event_id
                   FROM provider_attempt_states WHERE attempt_id=%s FOR UPDATE""",
                (attempt_id,),
            )
            row = cursor.fetchone()
            if row is None:
                raise PostgreSQLProviderAttemptError("Unknown provider attempt.")
            (task_id,worker_id,generation,provider_id,model_id,role,phase,utc_day,
             daily_count,state,reservation_id,reserved_tokens,stored_digest,
             stored_input,stored_output,request_digest,stored_usage_event_id) = row

            cursor.execute(
                """SELECT event_type,event_digest FROM provider_attempt_state_events
                   WHERE attempt_id=%s ORDER BY event_id""",
                (attempt_id,),
            )
            state_events = cursor.fetchall()
            cursor.execute(
                """SELECT event_type,provider_id,model_id,role,task_id,phase
                   FROM provider_request_events WHERE attempt_id=%s ORDER BY event_id""",
                (attempt_id,),
            )
            request_events = cursor.fetchall()

            if state in ("success", "failure", "unknown", "not_sent"):
                if (state != outcome or stored_digest != terminal_digest
                        or stored_input != input_tokens or stored_output != output_tokens):
                    raise PostgreSQLProviderAttemptError(
                        "The provider attempt was already finalized with a conflicting outcome."
                    )
                if (("prepared", request_digest) not in state_events
                        or ("dispatch_intent", request_digest) not in state_events
                        and outcome != "not_sent"
                        or (outcome == "not_sent" and any(e[0] == "dispatch_intent" for e in state_events))
                        or (outcome, terminal_digest) not in state_events):
                    raise PostgreSQLProviderAttemptError(
                        "The finalized attempt is missing or conflicts with immutable state evidence."
                    )
                if outcome == "not_sent":
                    if stored_usage_event_id is not None:
                        raise PostgreSQLProviderAttemptError(
                            "A not-sent attempt unexpectedly references token usage evidence."
                        )
                else:
                    if not isinstance(stored_usage_event_id, int) or stored_usage_event_id < 1:
                        raise PostgreSQLProviderAttemptError(
                            "The terminal attempt is missing its immutable token-usage link."
                        )
                    cursor.execute(
                        """SELECT provider_id,model_id,utc_date,input_tokens,output_tokens,metered
                           FROM provider_daily_token_events WHERE event_id=%s""",
                        (stored_usage_event_id,),
                    )
                    usage = cursor.fetchone()
                    metered = outcome in ("success","failure")
                    if (usage is None or tuple(usage) != (
                        provider_id,model_id,utc_day,input_tokens,output_tokens,metered
                    )):
                        raise PostgreSQLProviderAttemptError(
                            "The terminal attempt does not match exact immutable token-usage evidence."
                        )
                expected_request_identity = ("started",provider_id,model_id,role,task_id,phase)
                if (request_events.count(expected_request_identity) != 1
                        or sum(1 for e in request_events if e[0] != "started") != 1
                        or not any(e[0] == request_event_type and e[1:] == expected_request_identity[1:]
                                   for e in request_events)):
                    raise PostgreSQLProviderAttemptError(
                        "The finalized attempt is missing or conflicts with provider request evidence."
                    )
                if reservation_id is not None:
                    cursor.execute(
                        """SELECT event_type,token_count,usage_event_id,attempt_id
                           FROM provider_token_reservation_events
                           WHERE reservation_id=%s ORDER BY event_id""",
                        (reservation_id,),
                    )
                    token_events = cursor.fetchall()
                    terminals = [e for e in token_events if e[0] in ("settled","unknown","not_sent")]
                    expected_terminal = "settled" if outcome in ("success","failure") else outcome
                    if (len(terminals) != 1 or terminals[0][0] != expected_terminal
                            or terminals[0][2] != stored_usage_event_id
                            or terminals[0][3] != attempt_id):
                        raise PostgreSQLProviderAttemptError(
                            "The finalized attempt is missing its unique, correctly linked token-reservation terminal event."
                        )
                connection.commit()
                return PreparedPostgreSQLProviderAttempt(
                    attempt_id,task_id,worker_id,generation,provider_id,model_id,
                    utc_day.isoformat(),int(daily_count),state,reservation_id,reserved_tokens,
                )

            if state != expected_prior_state:
                raise PostgreSQLProviderAttemptError(
                    "The provider attempt state does not permit this terminal outcome."
                )
            if (("prepared",request_digest) not in state_events
                    or (expected_prior_state == "dispatch_intent"
                        and ("dispatch_intent",request_digest) not in state_events)):
                raise PostgreSQLProviderAttemptError(
                    "The provider attempt is missing its immutable preparation/dispatch evidence."
                )
            expected_request_identity = ("started",provider_id,model_id,role,task_id,phase)
            if (request_events.count(expected_request_identity) != 1
                    or any(e[0] != "started" for e in request_events)):
                raise PostgreSQLProviderAttemptError(
                    "The provider request journal has conflicting start or terminal evidence."
                )

            usage_event_id = None
            if outcome != "not_sent":
                self._lock_token_budget(cursor,provider_id,model_id)
                metered = outcome in ("success","failure")
                cursor.execute(
                    """INSERT INTO provider_daily_token_events(
                           provider_id,model_id,utc_date,input_tokens,output_tokens,
                           metered,recorded_at
                       ) VALUES (%s,%s,%s,%s,%s,%s,%s) RETURNING event_id""",
                    (provider_id,model_id,utc_day,input_tokens,output_tokens,metered,
                     self._database_time(cursor,now)),
                )
                usage_row = cursor.fetchone()
                if (usage_row is None or not isinstance(usage_row[0],int)
                        or isinstance(usage_row[0],bool) or usage_row[0] < 1):
                    raise PostgreSQLProviderAttemptError(
                        "PostgreSQL did not return a valid immutable token-usage event ID."
                    )
                usage_event_id = usage_row[0]

            if reservation_id is not None:
                if outcome == "not_sent":
                    self._lock_token_budget(cursor,provider_id,model_id)
                cursor.execute(
                    """SELECT provider_id,model_id,utc_date,reserved_tokens,attempt_id
                       FROM provider_token_reservations WHERE reservation_id=%s FOR UPDATE""",
                    (reservation_id,),
                )
                reservation = cursor.fetchone()
                if reservation is None or tuple(reservation) != (
                    provider_id,model_id,utc_day,reserved_tokens,attempt_id
                ):
                    raise PostgreSQLProviderAttemptError(
                        "The active token reservation does not match the provider attempt."
                    )
                cursor.execute(
                    """SELECT event_type,token_count,usage_event_id,attempt_id
                       FROM provider_token_reservation_events
                       WHERE reservation_id=%s ORDER BY event_id""",
                    (reservation_id,),
                )
                token_events = cursor.fetchall()
                if (sum(1 for e in token_events if e[0] == "reserved") != 1
                        or any(e[3] != attempt_id for e in token_events)
                        or sum(1 for e in token_events if e[0] in ("settled","unknown","not_sent"))):
                    raise PostgreSQLProviderAttemptError(
                        "The token reservation lifecycle journal is inconsistent."
                    )
                dispatch_count = sum(1 for e in token_events if e[0] == "dispatch_intent")
                if ((outcome == "not_sent" and dispatch_count != 0)
                        or (outcome != "not_sent" and dispatch_count != 1)):
                    raise PostgreSQLProviderAttemptError(
                        "The token reservation dispatch evidence conflicts with the provider outcome."
                    )
                token_event_type = (
                    "settled" if outcome in ("success","failure") else outcome
                )
                token_count = input_tokens + output_tokens if outcome in ("success","failure") else 0
                cursor.execute(
                    """INSERT INTO provider_token_reservation_events(
                           reservation_id,provider_id,model_id,utc_date,event_type,
                           token_count,recorded_at,usage_event_id,attempt_id
                       ) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s)""",
                    (reservation_id,provider_id,model_id,utc_day,token_event_type,
                     token_count,self._database_time(cursor,now),usage_event_id,attempt_id),
                )
                cursor.execute(
                    "DELETE FROM provider_token_reservations WHERE reservation_id=%s",
                    (reservation_id,),
                )
                if cursor.rowcount != 1:
                    raise PostgreSQLProviderAttemptError(
                        "The active token reservation changed during terminal settlement."
                    )

            moment = self._database_time(cursor,now)
            cursor.execute(
                """UPDATE provider_attempt_states
                   SET state=%s,terminal_digest=%s,input_tokens=%s,output_tokens=%s,
                       usage_event_id=%s
                   WHERE attempt_id=%s AND state=%s""",
                (outcome,terminal_digest,input_tokens,output_tokens,usage_event_id,
                 attempt_id,expected_prior_state),
            )
            if cursor.rowcount != 1:
                raise PostgreSQLProviderAttemptError(
                    "The provider attempt changed during terminal finalization."
                )
            cursor.execute(
                """INSERT INTO provider_attempt_state_events(
                       attempt_id,event_type,event_digest
                   ) VALUES (%s,%s,%s)""",
                (attempt_id,outcome,terminal_digest),
            )
            cursor.execute(
                """INSERT INTO provider_request_events(
                       attempt_id,occurred_at,provider_id,model_id,role,task_id,phase,event_type
                   ) VALUES (%s,%s,%s,%s,%s,%s,%s,%s)""",
                (attempt_id,moment,provider_id,model_id,role,task_id,phase,request_event_type),
            )
            connection.commit()
            return PreparedPostgreSQLProviderAttempt(
                attempt_id,task_id,worker_id,generation,provider_id,model_id,
                utc_day.isoformat(),int(daily_count),outcome,reservation_id,reserved_tokens,
            )
        except Exception as exc:
            try:
                connection.rollback()
            except Exception:
                pass
            if isinstance(exc, (ValueError, PostgreSQLProviderAttemptError)):
                raise
            raise PostgreSQLProviderAttemptError(
                f"Could not finalize PostgreSQL provider attempt: {type(exc).__name__}"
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

    def recover_pre_dispatch_attempt(
        self, attempt_id: str
    ) -> PreparedPostgreSQLProviderAttempt:
        """Close a provably undispatched attempt without repeating provider I/O.

        finalize_attempt performs the authoritative row-locked state and journal
        checks in one transaction. It accepts not_sent only from prepared state,
        and rejects any durable dispatch marker (including a token-reservation
        marker). A dispatch_intent attempt is deliberately left ambiguous: this
        method never releases its reservation or retries the provider call.
        """
        return self.finalize_attempt(attempt_id, "not_sent")

    @staticmethod
    def _require_current_free_tier(cursor, provider_id: str, model_id: str, moment: datetime):
        """Serialize verification writes with attempt preparation/dispatch and fail closed."""
        lock_key = f"{len(provider_id)}:{provider_id}{model_id}"
        cursor.execute(
            "SELECT pg_advisory_xact_lock(%s, hashtext(%s))",
            (731904222, lock_key),
        )
        cursor.execute(
            """SELECT status,verified_at,recheck_after,clock_timestamp()
               FROM free_tier_verifications
               WHERE provider_id=%s AND model_id=%s
               ORDER BY verified_at DESC,verification_id DESC
               LIMIT 1""",
            (provider_id,model_id),
        )
        row = cursor.fetchone()
        if row is None:
            raise PostgreSQLProviderAttemptError(
                "No operator-verified free-tier record exists for this provider/model."
            )
        status, verified_at, recheck_after, checked_at = row
        if isinstance(checked_at, str):
            checked_at = datetime.fromisoformat(checked_at)
        if isinstance(verified_at, str):
            verified_at = datetime.fromisoformat(verified_at)
        if isinstance(recheck_after, str):
            recheck_after = datetime.fromisoformat(recheck_after)
        if (status != "free" or not isinstance(verified_at, datetime)
                or not isinstance(recheck_after, datetime)
                or not isinstance(checked_at, datetime) or checked_at.tzinfo is None
                or verified_at.tzinfo is None or recheck_after.tzinfo is None
                or checked_at.astimezone(timezone.utc) < verified_at.astimezone(timezone.utc)
                or checked_at.astimezone(timezone.utc) > recheck_after.astimezone(timezone.utc)):
            raise PostgreSQLProviderAttemptError(
                "The latest provider/model free-tier verification is absent, non-free, or expired."
            )

    def prepare_attempt(
        self, *, attempt_id: str, task_id: str, worker_id: str,
        lease_generation: int, provider_id: str, model_id: str, role: str,
        request_digest: str, daily_limit: int, phase: str | None = None,
        now: datetime | None = None, token_daily_limit: int | None = None,
        max_tokens_per_request: int | None = None,
        require_verified_free_tier: bool = False,
    ) -> PreparedPostgreSQLProviderAttempt:
        if not isinstance(require_verified_free_tier, bool):
            raise ValueError("require_verified_free_tier must be a boolean.")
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
            if require_verified_free_tier:
                self._require_current_free_tier(cursor, provider_id, model_id, moment)
            identity = (task_id,worker_id,lease_generation,provider_id,model_id,
                        role,phase,request_digest,daily_limit)
            cursor.execute(
                """SELECT task_id,worker_id,lease_generation,provider_id,model_id,
                          role,phase,request_digest,utc_date,request_limit,
                          daily_request_count,state,token_reservation_id,reserved_tokens,
                          token_daily_limit,require_verified_free_tier
                   FROM provider_attempt_states WHERE attempt_id=%s""",
                (attempt_id,),
            )
            existing = cursor.fetchone()
            if existing is not None:
                # The UTC date belongs to the original durable reservation.
                # A retry after midnight must replay that attempt, not rebind it
                # to a new day's quota bucket.
                stored_identity = tuple(existing[:8]) + (existing[9],)
                if stored_identity != identity:
                    raise PostgreSQLProviderAttemptError(
                        "attempt_id is already bound to a different request identity."
                    )
                stored_token_policy = (existing[13], existing[14])
                requested_token_policy = (max_tokens_per_request, token_daily_limit)
                if (stored_token_policy != requested_token_policy
                        or (existing[12] is not None) != (token_daily_limit is not None)
                        or bool(existing[15]) != require_verified_free_tier):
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
                    model_id,existing[8].isoformat(),int(existing[10]),existing[11],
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
                       reserved_tokens,require_verified_free_tier,state
                   ) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,'prepared')""",
                (attempt_id,task_id,worker_id,lease_generation,provider_id,
                 model_id,role,phase,request_digest,utc_day,daily_limit,daily_count,
                 token_daily_limit,token_reservation_id,max_tokens_per_request,
                 require_verified_free_tier),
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
