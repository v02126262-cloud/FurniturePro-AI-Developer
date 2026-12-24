"""PostgreSQL task queue adapter with transactional row-level fencing.

The adapter accepts a DB-API connection factory (for example psycopg.connect)
instead of importing or installing a driver. Every claim/renew/finish operation
locks and checks the authoritative queue row inside one PostgreSQL transaction.
"""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Any, Callable
import json
import re

from .task_contract import parse_task
from .task_queue import (
    LeaseClaim, QueueError, QueueEvent, QueueStatus, QueuedTask,
    MAX_WORKER_ID_CHARS, _TASK_ID, _encode_spec,
)

MAX_LEASE_SECONDS = 86_400


def _utc(value: datetime | None = None) -> datetime:
    moment = value or datetime.now(timezone.utc)
    if not isinstance(moment, datetime) or moment.tzinfo is None:
        raise QueueError("Queue timestamps must be timezone-aware.")
    return moment.astimezone(timezone.utc)


def _iso(value: Any) -> str | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        if value.tzinfo is None:
            raise QueueError("PostgreSQL returned a naive timestamp.")
        return value.astimezone(timezone.utc).isoformat()
    if isinstance(value, str):
        try:
            parsed = datetime.fromisoformat(value)
        except ValueError as exc:
            raise QueueError("PostgreSQL returned an invalid timestamp.") from exc
        if parsed.tzinfo is None:
            raise QueueError("PostgreSQL returned a naive timestamp.")
        return parsed.astimezone(timezone.utc).isoformat()
    raise QueueError("PostgreSQL returned an unsupported timestamp value.")


class PostgreSQLTaskQueue:
    """Fenced PostgreSQL queue; no connection is opened until constructed."""

    def __init__(self, connection_factory: Callable[[], Any]):
        if not callable(connection_factory):
            raise QueueError("An explicit PostgreSQL connection factory is required.")
        self._connection_factory = connection_factory

    def _connect(self):
        try:
            connection = self._connection_factory()
        except Exception as exc:
            raise QueueError(f"Could not connect to PostgreSQL: {type(exc).__name__}") from exc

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
            raise QueueError(
                f"Could not validate PostgreSQL task queue connection: {type(exc).__name__}"
            ) from exc
        if not callable(cursor_factory):
            close_after_validation_failure()
            raise QueueError("Connection factory must return a DB-API connection.")
        if autocommit:
            close_after_validation_failure()
            raise QueueError(
                "PostgreSQL task queue connections must have autocommit disabled."
            )
        return connection

    @staticmethod
    def _task(row: tuple) -> QueuedTask:
        if row is None or len(row) != 10:
            raise QueueError("PostgreSQL returned a malformed queue row.")
        try:
            spec_data = json.loads(row[1])
            spec = parse_task(spec_data)
            return QueuedTask(
                task_id=row[0], spec=spec, status=QueueStatus(row[2]),
                created_at=_iso(row[3]), updated_at=_iso(row[4]),
                worker_id=row[5], lease_until=_iso(row[6]),
                attempts=row[7], lease_generation=row[8],
                next_attempt_at=_iso(row[9]),
            )
        except (ValueError, TypeError, KeyError, json.JSONDecodeError) as exc:
            raise QueueError("PostgreSQL queue row failed task-contract validation.") from exc

    @staticmethod
    def _validate_worker(worker_id: str) -> None:
        if (not isinstance(worker_id, str) or not worker_id.strip()
                or len(worker_id) > MAX_WORKER_ID_CHARS):
            raise QueueError("worker_id must be non-empty text within the length limit.")

    @staticmethod
    def _validate_lease(lease_seconds: int) -> None:
        if (not isinstance(lease_seconds, int) or isinstance(lease_seconds, bool)
                or not 30 <= lease_seconds <= MAX_LEASE_SECONDS):
            raise QueueError("lease_seconds must be between 30 and 86400.")

    @staticmethod
    def _operation_time(cursor, requested: datetime | None = None) -> datetime:
        """Use an injected timestamp for tests or PostgreSQL's clock in production."""
        if requested is not None:
            return requested
        cursor.execute("SELECT clock_timestamp()")
        row = cursor.fetchone()
        if (row is None or len(row) != 1
                or not isinstance(row[0], datetime) or row[0].tzinfo is None):
            raise QueueError("PostgreSQL did not return an aware current clock timestamp.")
        return row[0].astimezone(timezone.utc)

    @staticmethod
    def _append_event(cursor, task_id, event_type, actor_id, stamp,
                      previous_status, new_status, attempt, generation, reason=None):
        cursor.execute(
            """INSERT INTO queue_events(
                   task_id,event_type,actor_id,occurred_at,previous_status,
                   new_status,attempt,reason,lease_generation
               ) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s)""",
            (task_id, event_type, actor_id, stamp, previous_status,
             new_status, attempt, reason, generation),
        )

    @staticmethod
    def _select_task(cursor, task_id: str, *, for_update: bool = False):
        sql = """SELECT task_id,spec_json,status,created_at,updated_at,worker_id,
                        lease_until,attempts,lease_generation,next_attempt_at
                 FROM queued_tasks WHERE task_id=%s"""
        if for_update:
            sql += " FOR UPDATE"
        cursor.execute(sql, (task_id,))
        return cursor.fetchone()

    @staticmethod
    def _require_claim(cursor, claim: LeaseClaim, requested: datetime | None):
        if not isinstance(claim, LeaseClaim):
            raise QueueError("A LeaseClaim is required.")
        row = PostgreSQLTaskQueue._select_task(cursor, claim.task_id, for_update=True)
        if row is None:
            raise QueueError("Unknown task ID.")
        if (row[2] != QueueStatus.CLAIMED.value or row[5] != claim.worker_id
                or row[8] != claim.lease_generation):
            raise QueueError("The lease claim was superseded; this worker must stop.")
        # Read clock_timestamp only after FOR UPDATE has acquired the queue row.
        stamp = PostgreSQLTaskQueue._operation_time(cursor, requested)
        lease_until = _iso(row[6])
        if lease_until is None or datetime.fromisoformat(lease_until) <= stamp:
            raise QueueError("The task lease expired; this worker must stop.")
        return row, stamp

    def enqueue(self, task_id: str, data: dict, *, now: datetime | None = None) -> QueuedTask:
        if not isinstance(task_id, str) or not _TASK_ID.fullmatch(task_id):
            raise QueueError("task_id must be 1-64 safe ASCII letters, digits, dots, underscores, or hyphens.")
        try:
            spec = parse_task(data)
        except (TypeError, ValueError) as exc:
            raise QueueError(f"Invalid task contract: {exc}") from exc
        requested = _utc(now) if now is not None else None
        connection = self._connect()
        cursor = None
        try:
            cursor = connection.cursor()
            stamp = self._operation_time(cursor, requested)
            cursor.execute(
                """INSERT INTO queued_tasks(
                       task_id,spec_json,status,created_at,updated_at,worker_id,
                       lease_until,attempts,lease_generation,next_attempt_at
                   ) VALUES (%s,%s,'pending',%s,%s,NULL,NULL,0,0,NULL)""",
                (task_id, _encode_spec(spec), stamp, stamp),
            )
            self._append_event(cursor, task_id, "enqueued", "system", stamp,
                               None, "pending", 0, 0)
            # Read the row before committing on this same connection. A
            # second post-commit read could fail after the enqueue succeeded,
            # incorrectly reporting the durable write as a failed operation.
            queued = self._task(self._select_task(cursor, task_id))
            connection.commit()
            return queued
        except Exception as exc:
            connection.rollback()
            if isinstance(exc, QueueError):
                raise
            if getattr(exc, "sqlstate", None) == "23505":
                raise QueueError("A task with this ID already exists.") from exc
            raise QueueError(f"Could not enqueue task: {type(exc).__name__}") from exc
        finally:
            if cursor is not None:
                try:
                    cursor.close()
                except Exception:
                    pass
            connection.close()

    def get(self, task_id: str) -> QueuedTask | None:
        connection = self._connect()
        try:
            cursor = connection.cursor()
            row = self._select_task(cursor, task_id)
            return self._task(row) if row else None
        except QueueError:
            raise
        except Exception as exc:
            raise QueueError(f"Could not read PostgreSQL queue task: {type(exc).__name__}") from exc
        finally:
            connection.close()

    def claim_next_fenced(self, worker_id: str, *, lease_seconds: int = 900,
                          now: datetime | None = None, capabilities=(), roles=()) -> LeaseClaim | None:
        self._validate_worker(worker_id)
        self._validate_lease(lease_seconds)
        if (isinstance(capabilities, (str, bytes)) or isinstance(roles, (str, bytes))
                or not isinstance(capabilities, (tuple, list, set, frozenset))
                or not isinstance(roles, (tuple, list, set, frozenset))):
            raise QueueError("Worker capabilities and roles must be label collections.")
        worker_caps, worker_roles = set(capabilities), set(roles)
        if any(not isinstance(x, str) for x in worker_caps | worker_roles):
            raise QueueError("Worker capability labels must be text.")
        requested = _utc(now) if now is not None else None
        connection = self._connect()
        try:
            cursor = connection.cursor()
            moment = self._operation_time(cursor, requested)
            lease_until = moment + timedelta(seconds=lease_seconds)
            cursor.execute(
                """SELECT task_id,spec_json,status,created_at,updated_at,worker_id,
                          lease_until,attempts,lease_generation,next_attempt_at
                   FROM queued_tasks
                   WHERE ((status='pending' AND
                           (next_attempt_at IS NULL OR next_attempt_at <= %s))
                       OR (status='claimed' AND
                           (lease_until IS NULL OR lease_until <= %s)))
                     AND COALESCE(spec_json::jsonb -> 'required_capabilities', '[]'::jsonb)
                           <@ %s::jsonb
                     AND COALESCE(spec_json::jsonb -> 'required_roles', '[]'::jsonb)
                           <@ %s::jsonb
                   ORDER BY COALESCE((spec_json::jsonb ->> 'priority')::integer,0) DESC,
                            created_at,task_id
                   LIMIT 1
                   FOR UPDATE SKIP LOCKED""",
                (moment, moment, json.dumps(sorted(worker_caps)), json.dumps(sorted(worker_roles))),
            )
            selected = cursor.fetchone()
            if selected is None:
                connection.commit()
                return None
            try:
                parse_task(json.loads(selected[1]))
            except (ValueError, TypeError, json.JSONDecodeError) as exc:
                raise QueueError("A queued task failed task-contract validation.") from exc
            task_id = selected[0]
            previous = selected[2]
            attempt = selected[7] + 1
            generation = selected[8] + 1
            if generation > 9_223_372_036_854_775_807:
                raise QueueError("Lease generation reached the PostgreSQL bigint limit; refusing to wrap.")
            cursor.execute(
                """UPDATE queued_tasks
                   SET status='claimed',worker_id=%s,lease_until=%s,updated_at=%s,
                       attempts=attempts+1,lease_generation=lease_generation+1,
                       next_attempt_at=NULL
                   WHERE task_id=%s AND lease_generation=%s""",
                (worker_id, lease_until, moment, task_id, selected[8]),
            )
            if cursor.rowcount != 1:
                raise QueueError("Queue row changed while its claim lock was held.")
            self._append_event(
                cursor, task_id, "reclaimed" if previous == "claimed" else "claimed",
                worker_id, moment, previous, "claimed", attempt, generation,
            )
            connection.commit()
            return LeaseClaim(task_id, worker_id, generation, lease_until.isoformat())
        except Exception as exc:
            connection.rollback()
            if isinstance(exc, QueueError):
                raise
            raise QueueError(f"Could not claim PostgreSQL task: {type(exc).__name__}") from exc
        finally:
            connection.close()

    def renew_claim(self, claim: LeaseClaim, *, lease_seconds: int = 900,
                    now: datetime | None = None) -> LeaseClaim:
        self._validate_lease(lease_seconds)
        requested = _utc(now) if now is not None else None
        connection = self._connect()
        try:
            cursor = connection.cursor()
            row, moment = self._require_claim(cursor, claim, requested)
            lease_until = moment + timedelta(seconds=lease_seconds)
            cursor.execute(
                """UPDATE queued_tasks SET lease_until=%s,updated_at=%s
                   WHERE task_id=%s AND status='claimed' AND worker_id=%s
                     AND lease_generation=%s""",
                (lease_until, moment, claim.task_id, claim.worker_id, claim.lease_generation),
            )
            if cursor.rowcount != 1:
                raise QueueError("The fenced claim changed before renewal.")
            self._append_event(cursor, claim.task_id, "lease_renewed", claim.worker_id,
                               moment, "claimed", "claimed", row[7], claim.lease_generation)
            connection.commit()
            return LeaseClaim(claim.task_id, claim.worker_id, claim.lease_generation,
                              lease_until.isoformat())
        except Exception as exc:
            connection.rollback()
            if isinstance(exc, QueueError):
                raise
            raise QueueError(f"Could not renew PostgreSQL claim: {type(exc).__name__}") from exc
        finally:
            connection.close()

    def assert_claim(self, claim: LeaseClaim, *, now: datetime | None = None) -> QueuedTask:
        requested = _utc(now) if now is not None else None
        connection = self._connect()
        try:
            cursor = connection.cursor()
            row, _ = self._require_claim(cursor, claim, requested)
            task = self._task(row)
            connection.commit()
            return task
        except Exception as exc:
            connection.rollback()
            if isinstance(exc, QueueError):
                raise
            raise QueueError(f"Could not verify PostgreSQL claim: {type(exc).__name__}") from exc
        finally:
            connection.close()

    def finish_claim(self, claim: LeaseClaim, *, blocked: bool = False,
                     reason: str | None = None, now: datetime | None = None) -> QueuedTask:
        if reason is not None and (not isinstance(reason, str) or not reason.strip() or len(reason) > 1000):
            raise QueueError("reason must be non-empty text within 1000 characters when supplied.")
        requested = _utc(now) if now is not None else None
        target = QueueStatus.BLOCKED if blocked else QueueStatus.COMPLETED
        connection = self._connect()
        try:
            cursor = connection.cursor()
            row, moment = self._require_claim(cursor, claim, requested)
            cursor.execute(
                """UPDATE queued_tasks SET status=%s,updated_at=%s,worker_id=NULL,
                          lease_until=NULL,next_attempt_at=NULL
                   WHERE task_id=%s AND status='claimed' AND worker_id=%s
                     AND lease_generation=%s""",
                (target.value, moment, claim.task_id, claim.worker_id, claim.lease_generation),
            )
            if cursor.rowcount != 1:
                raise QueueError("The fenced claim changed before completion.")
            self._append_event(cursor, claim.task_id, target.value, claim.worker_id,
                               moment, "claimed", target.value, row[7],
                               claim.lease_generation, reason)
            cursor.execute(
                """SELECT task_id,spec_json,status,created_at,updated_at,worker_id,
                          lease_until,attempts,lease_generation,next_attempt_at
                   FROM queued_tasks WHERE task_id=%s""", (claim.task_id,),
            )
            updated = cursor.fetchone()
            updated_task = self._task(updated)
            connection.commit()
            return updated_task
        except Exception as exc:
            connection.rollback()
            if isinstance(exc, QueueError):
                raise
            raise QueueError(f"Could not finish PostgreSQL claim: {type(exc).__name__}") from exc
        finally:
            connection.close()

    def requeue(self, task_id: str, actor_id: str, *, now: datetime | None = None, reason: str | None = None) -> QueuedTask:
        if not isinstance(actor_id, str) or not actor_id.strip() or len(actor_id) > MAX_WORKER_ID_CHARS:
            raise QueueError("actor_id must be non-empty text within the length limit.")
        if reason is not None and (not isinstance(reason, str) or not reason.strip() or len(reason) > 1000):
            raise QueueError("reason must be non-empty text within 1000 characters when supplied.")
        requested = _utc(now) if now is not None else None
        connection = self._connect()
        try:
            cursor = connection.cursor()
            cursor.execute("SELECT status,attempts FROM queued_tasks WHERE task_id=%s FOR UPDATE", (task_id,))
            row = cursor.fetchone()
            if row is None:
                raise QueueError("Unknown task ID.")
            if row[0] != QueueStatus.BLOCKED.value:
                raise QueueError("Only a blocked task can be requeued.")
            stamp = self._operation_time(cursor, requested)
            cursor.execute("UPDATE queued_tasks SET status='pending',updated_at=%s,worker_id=NULL,lease_until=NULL,next_attempt_at=NULL WHERE task_id=%s AND status='blocked'", (stamp, task_id))
            if cursor.rowcount != 1:
                raise QueueError("Task state changed before requeue.")
            cursor.execute("SELECT lease_generation FROM queued_tasks WHERE task_id=%s", (task_id,))
            generation = cursor.fetchone()[0]
            self._append_event(cursor, task_id, "requeued", actor_id, stamp, "blocked", "pending", row[1], generation, reason)
            updated = self._select_task(cursor, task_id)
            updated_task = self._task(updated)
            connection.commit()
            return updated_task
        except Exception as exc:
            connection.rollback()
            if isinstance(exc, QueueError):
                raise
            raise QueueError(f"Could not requeue PostgreSQL task: {type(exc).__name__}") from exc
        finally:
            connection.close()

    def schedule_retry(self, claim: LeaseClaim, *, failure_class: str, policy=None, now: datetime | None = None, minimum_delay_seconds: int = 0):
        from .retry_policy import RetryPolicy, decide_retry
        requested = _utc(now) if now is not None else None
        if policy is not None and not isinstance(policy, RetryPolicy):
            raise QueueError("policy must be a RetryPolicy.")
        connection = self._connect()
        try:
            cursor = connection.cursor()
            row, moment = self._require_claim(cursor, claim, requested)
            try:
                decision = decide_retry(claim.task_id, attempts=row[7], failure_class=failure_class, now=moment, policy=policy, minimum_delay_seconds=minimum_delay_seconds)
            except (TypeError, ValueError) as exc:
                raise QueueError(f"Invalid retry decision input: {exc}") from exc
            if decision.action == "retry_recommended":
                cursor.execute("UPDATE queued_tasks SET status='pending',worker_id=NULL,lease_until=NULL,next_attempt_at=%s,updated_at=%s WHERE task_id=%s AND status='claimed' AND worker_id=%s AND lease_generation=%s", (datetime.fromisoformat(decision.next_attempt_at), moment, claim.task_id, claim.worker_id, claim.lease_generation))
                event_type, new_status = "retry_scheduled", "pending"
                event_reason = f"{failure_class}; retry_at={decision.next_attempt_at}"
            else:
                cursor.execute("UPDATE queued_tasks SET status='blocked',worker_id=NULL,lease_until=NULL,next_attempt_at=NULL,updated_at=%s WHERE task_id=%s AND status='claimed' AND worker_id=%s AND lease_generation=%s", (moment, claim.task_id, claim.worker_id, claim.lease_generation))
                event_type, new_status = "blocked", "blocked"
                event_reason = f"retry_policy:{decision.reason}"
            if cursor.rowcount != 1:
                raise QueueError("The fenced claim changed before retry decision persistence.")
            self._append_event(cursor, claim.task_id, event_type, claim.worker_id, moment, "claimed", new_status, row[7], claim.lease_generation, event_reason)
            connection.commit()
            return decision
        except Exception as exc:
            connection.rollback()
            if isinstance(exc, QueueError):
                raise
            raise QueueError(f"Could not persist PostgreSQL retry decision: {type(exc).__name__}") from exc
        finally:
            connection.close()

    def schedule_provider_failure(self, claim: LeaseClaim, failure, *, policy=None, now: datetime | None = None):
        from .providers import ProviderFailure
        if not isinstance(failure, ProviderFailure):
            raise QueueError("A typed ProviderFailure is required.")
        if failure.safe_to_retry:
            if failure.failure_class != "rate_limited" or failure.request_outcome != "rejected":
                raise QueueError("Provider failure metadata does not prove a safe retry.")
            return self.schedule_retry(claim, failure_class="rate_limited", policy=policy, now=now, minimum_delay_seconds=failure.retry_after_seconds or 0)
        return self.schedule_retry(claim, failure_class="unknown", policy=policy, now=now)

    def complete_claim(self, claim: LeaseClaim, *, now: datetime | None = None) -> QueuedTask:
        return self.finish_claim(claim, now=now)

    def block_claim(self, claim: LeaseClaim, *, reason: str | None = None,
                    now: datetime | None = None) -> QueuedTask:
        return self.finish_claim(claim, blocked=True, reason=reason, now=now)

    def events_for(self, task_id: str) -> tuple[QueueEvent, ...]:
        connection = self._connect()
        try:
            cursor = connection.cursor()
            cursor.execute(
                """SELECT event_id,task_id,event_type,actor_id,occurred_at,
                          previous_status,new_status,attempt,reason,lease_generation
                   FROM queue_events WHERE task_id=%s ORDER BY event_id""",
                (task_id,),
            )
            return tuple(
                QueueEvent(
                    event_id=row[0], task_id=row[1], event_type=row[2], actor_id=row[3],
                    occurred_at=_iso(row[4]), previous_status=row[5], new_status=row[6],
                    attempt=row[7], reason=row[8], lease_generation=row[9],
                )
                for row in cursor.fetchall()
            )
        except Exception as exc:
            if isinstance(exc, QueueError):
                raise
            raise QueueError(f"Could not read PostgreSQL queue events: {type(exc).__name__}") from exc
        finally:
            connection.close()
