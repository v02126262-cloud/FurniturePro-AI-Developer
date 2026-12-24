"""PostgreSQL content-free provider request journal and usage telemetry."""
from __future__ import annotations

from datetime import datetime, timezone
from typing import Any, Callable
import re
import uuid

from .provider_usage import ProviderUsageLedgerError


_PROVIDER_ATTEMPT_LOCK_NAMESPACE = 731904223


class PostgreSQLProviderUsageLedger:
    """Append-only request lifecycle, operator reconciliation, and telemetry."""

    @staticmethod
    def _lock_attempt(cursor, attempt_id: str) -> None:
        """Serialize terminal and reconciliation writes without row-locking an append-only table."""
        cursor.execute(
            "SELECT pg_advisory_xact_lock(%s, hashtext(%s))",
            (_PROVIDER_ATTEMPT_LOCK_NAMESPACE, attempt_id),
        )

    def __init__(self, connection_factory: Callable[[], Any]):
        if not callable(connection_factory):
            raise ValueError("An explicit PostgreSQL connection factory is required.")
        self._connection_factory = connection_factory

    def _connect(self):
        try:
            connection = self._connection_factory()
        except Exception as exc:
            raise ProviderUsageLedgerError(
                f"Could not connect to PostgreSQL: {type(exc).__name__}"
            ) from exc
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
            raise ProviderUsageLedgerError(
                f"Could not validate PostgreSQL provider-journal connection: {type(exc).__name__}"
            ) from exc
        if not callable(cursor_factory):
            close_after_validation_failure()
            raise ProviderUsageLedgerError("Connection factory must return a DB-API connection.")
        if autocommit:
            close_after_validation_failure()
            raise ProviderUsageLedgerError(
                "PostgreSQL provider-journal connections must have autocommit disabled."
            )
        return connection

    @staticmethod
    def _moment(now):
        moment = now or datetime.now(timezone.utc)
        if not isinstance(moment, datetime) or moment.tzinfo is None:
            raise ValueError("now must be a timezone-aware datetime.")
        return moment.astimezone(timezone.utc)

    def begin_request(self, *, provider_id: str, model_id: str, role: str,
                      task_id: str | None = None, phase: str | None = None,
                      now: datetime | None = None) -> str:
        for name, value in (("provider_id", provider_id), ("model_id", model_id), ("role", role)):
            if not isinstance(value, str) or not value.strip():
                raise ValueError(f"{name} must be non-empty text.")
        for name, value in (("task_id", task_id), ("phase", phase)):
            if value is not None and (
                not isinstance(value, str) or not value.strip() or len(value) > 64
                or not all(ch.isalnum() or ch in "._-" for ch in value)
            ):
                raise ValueError(f"{name} must be a short opaque identifier when supplied.")
        if (task_id is None) != (phase is None):
            raise ValueError("task_id and phase must be supplied together.")
        moment = self._moment(now)
        attempt_id = uuid.uuid4().hex
        connection = self._connect()
        cursor = None
        try:
            cursor = connection.cursor()
            cursor.execute(
                """INSERT INTO provider_request_events(
                       attempt_id,occurred_at,provider_id,model_id,role,task_id,phase,event_type
                   ) VALUES (%s,%s,%s,%s,%s,%s,%s,'started')""",
                (attempt_id, moment, provider_id, model_id, role, task_id, phase),
            )
            connection.commit()
            return attempt_id
        except Exception as exc:
            connection.rollback()
            raise ProviderUsageLedgerError(
                f"Could not persist provider request start: {type(exc).__name__}"
            ) from exc
        finally:
            if cursor is not None:
                cursor.close()
            connection.close()

    def begin_request_fenced(
        self, *, provider_id: str, model_id: str, role: str,
        task_id: str, phase: str, lease_claim,
    ) -> str:
        """Commit request-start evidence only while the exact queue claim is live.

        The queue row lock and journal insert share one transaction. A reclaimed
        generation therefore cannot race past recovery inspection and create a
        late provider-start marker after a newer worker has already claimed.
        """
        from .task_queue import LeaseClaim

        for name, value in (("provider_id", provider_id), ("model_id", model_id), ("role", role)):
            if not isinstance(value, str) or not value.strip():
                raise ValueError(f"{name} must be non-empty text.")
        for name, value in (("task_id", task_id), ("phase", phase)):
            if (not isinstance(value, str) or not value.strip() or len(value) > 64
                    or not all(ch.isalnum() or ch in "._-" for ch in value)):
                raise ValueError(f"{name} must be a short opaque identifier.")
        if not isinstance(lease_claim, LeaseClaim) or lease_claim.task_id != task_id:
            raise ValueError("The exact generation-bearing LeaseClaim for task_id is required.")

        attempt_id = uuid.uuid4().hex
        connection = self._connect()
        cursor = None
        try:
            cursor = connection.cursor()
            cursor.execute(
                """SELECT status,worker_id,lease_generation,lease_until
                   FROM queued_tasks WHERE task_id=%s FOR UPDATE""",
                (task_id,),
            )
            queue_row = cursor.fetchone()
            if queue_row is None:
                raise ProviderUsageLedgerError("The claimed task no longer exists.")
            cursor.execute("SELECT clock_timestamp()")
            clock_row = cursor.fetchone()
            if (clock_row is None or not isinstance(clock_row[0], datetime)
                    or clock_row[0].tzinfo is None):
                raise ProviderUsageLedgerError("PostgreSQL did not return an aware queue clock.")
            moment = clock_row[0].astimezone(timezone.utc)
            lease_until = queue_row[3]
            if (queue_row[0] != "claimed"
                    or queue_row[1] != lease_claim.worker_id
                    or queue_row[2] != lease_claim.lease_generation
                    or not isinstance(lease_until, datetime)
                    or lease_until.tzinfo is None
                    or lease_until.astimezone(timezone.utc) <= moment):
                raise ProviderUsageLedgerError(
                    "The exact queue generation is no longer live; provider dispatch was not started."
                )
            cursor.execute(
                """INSERT INTO provider_request_events(
                       attempt_id,occurred_at,provider_id,model_id,role,task_id,phase,event_type
                   ) VALUES (%s,%s,%s,%s,%s,%s,%s,'started')""",
                (attempt_id, moment, provider_id, model_id, role, task_id, phase),
            )
            connection.commit()
            return attempt_id
        except ProviderUsageLedgerError:
            connection.rollback()
            raise
        except Exception as exc:
            connection.rollback()
            raise ProviderUsageLedgerError(
                f"Could not persist fenced provider request start: {type(exc).__name__}"
            ) from exc
        finally:
            if cursor is not None:
                cursor.close()
            connection.close()

    def finish_request(self, attempt_id: str, event_type: str, *,
                       now: datetime | None = None) -> int:
        if not isinstance(attempt_id, str) or not attempt_id.strip():
            raise ValueError("attempt_id must be non-empty text.")
        if event_type not in ("response_received", "transport_error_unknown", "provider_rejected", "not_sent"):
            raise ValueError("Unsupported provider request terminal event.")
        moment = self._moment(now)
        connection = self._connect()
        cursor = None
        try:
            cursor = connection.cursor()
            self._lock_attempt(cursor, attempt_id)
            cursor.execute(
                """SELECT provider_id,model_id,role,task_id,phase
                   FROM provider_request_events
                   WHERE attempt_id=%s AND event_type='started'
                   ORDER BY event_id LIMIT 1""",
                (attempt_id,),
            )
            started = cursor.fetchone()
            if started is None:
                raise ValueError("Unknown provider request attempt.")
            cursor.execute(
                """SELECT 1 FROM provider_request_events
                   WHERE attempt_id=%s AND event_type<>'started' LIMIT 1""",
                (attempt_id,),
            )
            if cursor.fetchone() is not None:
                raise ValueError("Provider request attempt already has a terminal event.")
            # Reconciliation is a final operator attestation. Both operations
            # acquire the same transaction-scoped advisory lock before reading
            # the append-only journal, preventing a contradictory late terminal
            # event without requiring UPDATE privileges on the journal table.
            cursor.execute(
                """SELECT 1 FROM provider_request_reconciliations
                   WHERE attempt_id=%s""",
                (attempt_id,),
            )
            if cursor.fetchone() is not None:
                raise ValueError("Provider request attempt has already been reconciled.")
            cursor.execute(
                """INSERT INTO provider_request_events(
                       attempt_id,occurred_at,provider_id,model_id,role,task_id,phase,event_type
                   ) VALUES (%s,%s,%s,%s,%s,%s,%s,%s)
                   RETURNING event_id""",
                (attempt_id, moment, started[0], started[1], started[2],
                 started[3], started[4], event_type),
            )
            row = cursor.fetchone()
            event_id = int(row[0])
            connection.commit()
            return event_id
        except Exception as exc:
            connection.rollback()
            if isinstance(exc, ValueError):
                raise
            raise ProviderUsageLedgerError(
                f"Could not persist provider request result: {type(exc).__name__}"
            ) from exc
        finally:
            if cursor is not None:
                cursor.close()
            connection.close()

    def request_attempt(self, attempt_id: str) -> tuple[dict, ...]:
        if not isinstance(attempt_id, str) or not attempt_id.strip():
            raise ValueError("attempt_id must be non-empty text.")
        connection = self._connect()
        cursor = None
        try:
            cursor = connection.cursor()
            cursor.execute(
                """SELECT event_id,attempt_id,occurred_at,provider_id,model_id,
                          role,task_id,phase,event_type
                   FROM provider_request_events WHERE attempt_id=%s ORDER BY event_id""",
                (attempt_id,),
            )
            columns = ("event_id","attempt_id","occurred_at","provider_id","model_id",
                       "role","task_id","phase","event_type")
            return tuple(dict(zip(columns, row)) for row in cursor.fetchall())
        except Exception as exc:
            raise ProviderUsageLedgerError(
                f"Could not read provider request attempt: {type(exc).__name__}"
            ) from exc
        finally:
            if cursor is not None:
                cursor.close()
            connection.close()

    def unresolved_requests(self) -> tuple[dict, ...]:
        connection = self._connect()
        cursor = None
        try:
            cursor = connection.cursor()
            cursor.execute(
                """SELECT s.event_id,s.attempt_id,s.occurred_at,s.provider_id,
                          s.model_id,s.role,s.task_id,s.phase,
                          (SELECT t.event_type FROM provider_request_events t
                           WHERE t.attempt_id=s.attempt_id AND t.event_type<>'started'
                           ORDER BY t.event_id DESC LIMIT 1) AS terminal_event_type,
                          r.resolution,r.actor_id AS reconciled_by,
                          r.reconciled_at,r.evidence_ref
                   FROM provider_request_events s
                   LEFT JOIN provider_request_reconciliations r
                     ON r.attempt_id=s.attempt_id
                   WHERE s.event_type='started'
                     AND (r.resolution IS NULL OR r.resolution='indeterminate')
                     AND NOT EXISTS (
                         SELECT 1 FROM provider_request_events t
                         WHERE t.attempt_id=s.attempt_id
                           AND t.event_type IN ('response_received','provider_rejected','not_sent')
                     )
                   ORDER BY s.event_id"""
            )
            columns = ("event_id","attempt_id","occurred_at","provider_id","model_id",
                       "role","task_id","phase","terminal_event_type","resolution",
                       "reconciled_by","reconciled_at","evidence_ref")
            return tuple(dict(zip(columns, row)) for row in cursor.fetchall())
        except Exception as exc:
            raise ProviderUsageLedgerError(
                f"Could not read unresolved provider requests: {type(exc).__name__}"
            ) from exc
        finally:
            if cursor is not None:
                cursor.close()
            connection.close()

    def reconcile_request(self, attempt_id: str, *, actor_id: str, resolution: str,
                          evidence_ref: str, now: datetime | None = None) -> dict:
        if not isinstance(attempt_id, str) or not attempt_id.strip():
            raise ValueError("attempt_id must be non-empty text.")
        if not isinstance(actor_id, str) or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._@-]{0,99}", actor_id):
            raise ValueError("actor_id must be a short trusted identifier.")
        if resolution not in ("confirmed_received","confirmed_not_received","indeterminate"):
            raise ValueError("Unsupported reconciliation resolution.")
        if not isinstance(evidence_ref, str) or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._:/-]{0,199}", evidence_ref):
            raise ValueError("evidence_ref must be a short opaque provider-side reference.")
        moment = self._moment(now)
        connection = self._connect()
        cursor = None
        try:
            cursor = connection.cursor()
            self._lock_attempt(cursor, attempt_id)
            cursor.execute(
                """SELECT 1 FROM provider_request_events
                   WHERE attempt_id=%s AND event_type='started'""",
                (attempt_id,),
            )
            if cursor.fetchone() is None:
                raise ValueError("Unknown provider request attempt.")
            cursor.execute(
                """SELECT 1 FROM provider_request_events
                   WHERE attempt_id=%s AND event_type IN ('response_received','provider_rejected','not_sent')""",
                (attempt_id,),
            )
            if cursor.fetchone() is not None:
                raise ValueError("A request with a recorded provider response or rejection does not need reconciliation.")
            cursor.execute(
                """INSERT INTO provider_request_reconciliations(
                       attempt_id,reconciled_at,actor_id,resolution,evidence_ref
                   ) VALUES (%s,%s,%s,%s,%s)""",
                (attempt_id, moment, actor_id, resolution, evidence_ref),
            )
            connection.commit()
            return {
                "attempt_id": attempt_id, "reconciled_at": moment.isoformat(),
                "actor_id": actor_id, "resolution": resolution,
                "evidence_ref": evidence_ref,
            }
        except Exception as exc:
            connection.rollback()
            if isinstance(exc, ValueError):
                raise
            if getattr(exc, "sqlstate", None) == "23505":
                raise ValueError("This provider request already has a reconciliation record.") from exc
            raise ProviderUsageLedgerError(
                f"Could not persist provider reconciliation: {type(exc).__name__}"
            ) from exc
        finally:
            if cursor is not None:
                cursor.close()
            connection.close()

    def record_attempt(self, *, provider_id: str, model_id: str, role: str,
                       input_chars: int, output_chars: int, outcome: str,
                       error_type: str | None = None, input_tokens: int | None = None,
                       output_tokens: int | None = None, now: datetime | None = None) -> int:
        for name, value in (("provider_id", provider_id), ("model_id", model_id), ("role", role)):
            if not isinstance(value, str) or not value.strip():
                raise ValueError(f"{name} must be non-empty text.")
        for name, value in (("input_chars", input_chars), ("output_chars", output_chars)):
            if not isinstance(value, int) or isinstance(value, bool) or value < 0:
                raise ValueError(f"{name} must be a non-negative integer.")
        for name, value in (("input_tokens", input_tokens), ("output_tokens", output_tokens)):
            if value is not None and (
                not isinstance(value, int) or isinstance(value, bool) or value < 0
            ):
                raise ValueError(f"{name} must be a non-negative integer when supplied.")
        if outcome not in ("success","provider_error","output_rejected"):
            raise ValueError("Unsupported provider usage outcome.")
        if error_type is not None and (
            not isinstance(error_type, str) or not error_type.strip() or len(error_type) > 100
        ):
            raise ValueError("error_type must be short non-empty text when supplied.")
        moment = self._moment(now)
        connection = self._connect()
        cursor = None
        try:
            cursor = connection.cursor()
            cursor.execute(
                """INSERT INTO provider_usage_events(
                       occurred_at,provider_id,model_id,role,input_chars,output_chars,
                       outcome,error_type,input_tokens,output_tokens
                   ) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
                   RETURNING event_id""",
                (moment,provider_id,model_id,role,input_chars,output_chars,
                 outcome,error_type,input_tokens,output_tokens),
            )
            row = cursor.fetchone()
            event_id = int(row[0])
            connection.commit()
            return event_id
        except Exception as exc:
            connection.rollback()
            if isinstance(exc, ValueError):
                raise
            raise ProviderUsageLedgerError(
                f"Could not persist provider usage event: {type(exc).__name__}"
            ) from exc
        finally:
            if cursor is not None:
                cursor.close()
            connection.close()

    def list_events(self, *, provider_id: str | None = None) -> tuple[dict, ...]:
        connection = self._connect()
        cursor = None
        try:
            cursor = connection.cursor()
            if provider_id is None:
                cursor.execute(
                    """SELECT event_id,occurred_at,provider_id,model_id,role,
                              input_chars,output_chars,outcome,error_type,input_tokens,output_tokens
                       FROM provider_usage_events ORDER BY event_id"""
                )
            else:
                cursor.execute(
                    """SELECT event_id,occurred_at,provider_id,model_id,role,
                              input_chars,output_chars,outcome,error_type,input_tokens,output_tokens
                       FROM provider_usage_events WHERE provider_id=%s ORDER BY event_id""",
                    (provider_id,),
                )
            columns = ("event_id","occurred_at","provider_id","model_id","role",
                       "input_chars","output_chars","outcome","error_type","input_tokens","output_tokens")
            return tuple(dict(zip(columns, row)) for row in cursor.fetchall())
        except Exception as exc:
            raise ProviderUsageLedgerError(
                f"Could not read provider usage events: {type(exc).__name__}"
            ) from exc
        finally:
            if cursor is not None:
                cursor.close()
            connection.close()
