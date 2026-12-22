"""PostgreSQL persistence for approval-gated remediation cycles.

All cycle, approval, queue, and dispatch writes share one PostgreSQL
transaction. The adapter deliberately requires the same connection-factory
object on the cycle store, queue, and approval ledger so it cannot silently
split an atomic handoff across databases.
"""
from __future__ import annotations

from datetime import datetime, timezone
import hashlib
import json
from typing import Any, Callable

from .approvals import ApprovalStage, scope_fingerprint
from .postgresql_approvals import PostgreSQLApprovalLedger
from .postgresql_task_queue import PostgreSQLTaskQueue
from .remediation_cycle import (
    CycleStatus, RemediationCycle, RemediationError, RemediationRequest,
    _validate_cycle, authorize_remediation_request, record_remediation_result,
)
from .remediation_cycle_store import (
    RemediationStoreError, _canonical_json, _cycle_from_json, _cycle_to_dict,
    _request_from_dict, _request_to_dict, remediation_task_spec,
)
from .task_contract import TaskSpec
from .task_queue import QueueError, QueueStatus, _encode_spec


def _stamp(value: datetime | None) -> datetime:
    moment = value or datetime.now(timezone.utc)
    if not isinstance(moment, datetime) or moment.tzinfo is None:
        raise RemediationStoreError("Remediation timestamps must be timezone-aware.")
    return moment.astimezone(timezone.utc)


def _actor(value: str) -> str:
    if not isinstance(value, str) or not value.strip() or len(value) > 100:
        raise RemediationStoreError("actor_id must be non-empty text within 100 characters.")
    return value.strip()


def _decode_request(raw: str) -> RemediationRequest:
    try:
        return _request_from_dict(json.loads(raw))
    except (ValueError, TypeError, json.JSONDecodeError) as exc:
        raise RemediationStoreError("Persisted remediation attempt is malformed.") from exc


class PostgreSQLRemediationCycleStore:
    """PostgreSQL equivalent of SQLiteRemediationCycleStore."""

    def __init__(self, connection_factory: Callable[[], Any]):
        if not callable(connection_factory):
            raise RemediationStoreError("An explicit PostgreSQL connection factory is required.")
        self._connection_factory = connection_factory

    def _connect(self):
        try:
            connection = self._connection_factory()
        except Exception as exc:
            raise RemediationStoreError(
                f"Could not connect to PostgreSQL: {type(exc).__name__}"
            ) from exc
        if not callable(getattr(connection, "cursor", None)) or getattr(connection, "autocommit", False):
            try:
                connection.close()
            except Exception:
                pass
            raise RemediationStoreError("A transactional PostgreSQL DB-API connection is required.")
        return connection

    @staticmethod
    def _same_database(queue, approval_ledger, factory):
        if not isinstance(queue, PostgreSQLTaskQueue) or not isinstance(approval_ledger, PostgreSQLApprovalLedger):
            raise RemediationStoreError("Explicit PostgreSQLTaskQueue and PostgreSQLApprovalLedger instances are required.")
        if queue._connection_factory is not factory or approval_ledger._connection_factory is not factory:
            raise RemediationStoreError("Cycle store, queue, and approvals must share the exact connection factory.")

    @staticmethod
    def _lock_intake_approval(cursor, task_id: str) -> None:
        # Match the database trigger on approval_events so a concurrent newer
        # rejection cannot race the approval read and queue transaction.
        cursor.execute(
            "SELECT pg_advisory_xact_lock(hashtextextended(%s, 731904221))",
            (f"remediation-intake:{task_id}",),
        )

    def create_cycle(self, cycle: RemediationCycle, *, actor_id: str,
                     now: datetime | None = None) -> RemediationCycle:
        actor, stamp = _actor(actor_id), _stamp(now)
        payload = _canonical_json(_cycle_to_dict(cycle))
        connection = self._connect()
        cursor = None
        try:
            cursor = connection.cursor()
            cursor.execute(
                """INSERT INTO remediation_cycles(parent_task_id,cycle_json,revision,updated_at)
                   VALUES(%s,%s,1,%s) ON CONFLICT(parent_task_id) DO NOTHING""",
                (cycle.parent_task_id, payload, stamp),
            )
            inserted = cursor.rowcount == 1
            cursor.execute(
                "SELECT cycle_json,revision FROM remediation_cycles WHERE parent_task_id=%s FOR UPDATE",
                (cycle.parent_task_id,),
            )
            row = cursor.fetchone()
            if row is None:
                raise RemediationStoreError("Cycle insert did not produce a durable snapshot.")
            if row[0] != payload:
                raise RemediationStoreError("A different remediation cycle already exists for this parent task.")
            if inserted:
                for request in cycle.attempts:
                    raw = _canonical_json(_request_to_dict(request))
                    digest = hashlib.sha256(raw.encode("utf-8")).hexdigest()
                    cursor.execute(
                        """INSERT INTO remediation_attempt_index
                           (remediation_id,parent_task_id,attempt,request_json,request_digest)
                           VALUES(%s,%s,%s,%s,%s)""",
                        (request.remediation_id, request.parent_task_id, request.attempt, raw, digest),
                    )
                cursor.execute(
                    """INSERT INTO remediation_cycle_events
                       (parent_task_id,event_type,actor_id,occurred_at,revision,idempotency_key,payload_json)
                       VALUES(%s,'created',%s,%s,1,%s,%s)""",
                    (cycle.parent_task_id, actor, stamp, f"create:{cycle.parent_task_id}", payload),
                )
            connection.commit()
            return _cycle_from_json(row[0])
        except RemediationStoreError:
            connection.rollback()
            raise
        except Exception as exc:
            connection.rollback()
            raise RemediationStoreError(f"Could not create PostgreSQL remediation cycle: {type(exc).__name__}") from exc
        finally:
            if cursor is not None:
                cursor.close()
            connection.close()

    def load_cycle(self, parent_task_id: str):
        connection = self._connect()
        cursor = None
        try:
            cursor = connection.cursor()
            cursor.execute(
                "SELECT cycle_json,revision FROM remediation_cycles WHERE parent_task_id=%s",
                (parent_task_id,),
            )
            row = cursor.fetchone()
            return None if row is None else (_cycle_from_json(row[0]), int(row[1]))
        except Exception as exc:
            if isinstance(exc, RemediationStoreError):
                raise
            raise RemediationStoreError(f"Could not load PostgreSQL remediation cycle: {type(exc).__name__}") from exc
        finally:
            if cursor is not None:
                cursor.close()
            connection.close()

    def save_cycle(self, cycle: RemediationCycle, *, expected_revision: int,
                   event_type: str, actor_id: str, idempotency_key: str,
                   handoff=None, now: datetime | None = None):
        actor, stamp = _actor(actor_id), _stamp(now)
        if isinstance(expected_revision, bool) or not isinstance(expected_revision, int) or expected_revision < 1:
            raise RemediationStoreError("expected_revision must be a positive integer.")
        if event_type not in {"audit_recorded", "attempt_authorized"}:
            raise RemediationStoreError("Unsupported remediation cycle event type.")
        if not isinstance(idempotency_key, str) or not idempotency_key.strip() or len(idempotency_key) > 200:
            raise RemediationStoreError("A bounded idempotency key is required.")
        payload = _canonical_json(_cycle_to_dict(cycle))
        connection = self._connect()
        cursor = None
        try:
            cursor = connection.cursor()
            cursor.execute(
                """SELECT parent_task_id,event_type,payload_json,revision
                   FROM remediation_cycle_events WHERE idempotency_key=%s""",
                (idempotency_key,),
            )
            previous_event = cursor.fetchone()
            if previous_event is not None:
                if (previous_event[0] != cycle.parent_task_id or previous_event[1] != event_type
                        or previous_event[2] != payload):
                    raise RemediationStoreError("Idempotency key was reused for a different remediation event.")
                cursor.execute(
                    "SELECT cycle_json,revision FROM remediation_cycles WHERE parent_task_id=%s",
                    (cycle.parent_task_id,),
                )
                current = cursor.fetchone()
                if current is None:
                    raise RemediationStoreError("Idempotent event has no cycle snapshot.")
                connection.commit()
                return _cycle_from_json(current[0]), int(current[1])

            cursor.execute(
                "SELECT cycle_json,revision FROM remediation_cycles WHERE parent_task_id=%s FOR UPDATE",
                (cycle.parent_task_id,),
            )
            current = cursor.fetchone()
            if current is None or int(current[1]) != expected_revision:
                raise RemediationStoreError("Remediation cycle revision changed; reload before retrying.")
            previous_cycle = _cycle_from_json(current[0])
            if previous_cycle.status in {CycleStatus.PASSED, CycleStatus.EXHAUSTED}:
                raise RemediationStoreError("A terminal remediation cycle cannot be changed.")

            if event_type == "attempt_authorized":
                if cycle != previous_cycle:
                    raise RemediationStoreError("Authorization events cannot alter remediation cycle state.")
                request = authorize_remediation_request(previous_cycle, previous_cycle.attempts[-1].remediation_id)
                spec = remediation_task_spec(request)
                self._lock_intake_approval(cursor, request.remediation_id)
                cursor.execute(
                    """SELECT scope_digest,approved FROM approval_events
                       WHERE task_id=%s AND stage='intake'
                       ORDER BY approval_id DESC LIMIT 1""",
                    (request.remediation_id,),
                )
                approval = cursor.fetchone()
                if approval is None or approval[1] is not True or approval[0] != scope_fingerprint(spec):
                    raise RemediationStoreError("Latest exact-scope human approval is required before authorization is recorded.")
            else:
                if handoff is None:
                    raise RemediationStoreError("A fresh audit handoff is required to record an audit result.")
                original = previous_cycle.attempts[0]
                try:
                    expected = record_remediation_result(
                        previous_cycle,
                        spec=TaskSpec(original.task, original.project, original.allowed_paths),
                        handoff=handoff,
                    )
                except RemediationError as exc:
                    raise RemediationStoreError("Fresh audit handoff failed remediation validation.") from exc
                if cycle != expected:
                    raise RemediationStoreError("Cycle state does not match the supplied fresh audit handoff.")

            if (len(cycle.attempts) < len(previous_cycle.attempts)
                    or cycle.attempts[:len(previous_cycle.attempts)] != previous_cycle.attempts):
                raise RemediationStoreError("Persisted remediation attempts are immutable and append-only.")
            for request in cycle.attempts[len(previous_cycle.attempts):]:
                raw = _canonical_json(_request_to_dict(request))
                digest = hashlib.sha256(raw.encode("utf-8")).hexdigest()
                cursor.execute(
                    """INSERT INTO remediation_attempt_index
                       (remediation_id,parent_task_id,attempt,request_json,request_digest)
                       VALUES(%s,%s,%s,%s,%s)""",
                    (request.remediation_id, request.parent_task_id, request.attempt, raw, digest),
                )
            revision = expected_revision + 1
            cursor.execute(
                """UPDATE remediation_cycles SET cycle_json=%s,revision=%s,updated_at=%s
                   WHERE parent_task_id=%s AND revision=%s""",
                (payload, revision, stamp, cycle.parent_task_id, expected_revision),
            )
            if cursor.rowcount != 1:
                raise RemediationStoreError("Remediation cycle compare-and-set failed.")
            cursor.execute(
                """INSERT INTO remediation_cycle_events
                   (parent_task_id,event_type,actor_id,occurred_at,revision,idempotency_key,payload_json)
                   VALUES(%s,%s,%s,%s,%s,%s,%s)""",
                (cycle.parent_task_id, event_type, actor, stamp, revision, idempotency_key, payload),
            )
            connection.commit()
            return cycle, revision
        except RemediationStoreError:
            connection.rollback()
            raise
        except Exception as exc:
            connection.rollback()
            raise RemediationStoreError(f"Could not save PostgreSQL remediation cycle: {type(exc).__name__}") from exc
        finally:
            if cursor is not None:
                cursor.close()
            connection.close()

    def authorize_attempt(self, cycle: RemediationCycle, remediation_id: str, *,
                          approval_ledger: PostgreSQLApprovalLedger, actor_id: str,
                          now: datetime | None = None):
        if not isinstance(approval_ledger, PostgreSQLApprovalLedger) or approval_ledger._connection_factory is not self._connection_factory:
            raise RemediationStoreError("An approval ledger on the same PostgreSQL connection factory is required.")
        try:
            authorize_remediation_request(cycle, remediation_id)
            loaded = self.load_cycle(cycle.parent_task_id)
            if loaded is None:
                raise RemediationStoreError("Remediation cycle does not exist in durable storage.")
            current, revision = loaded
            if _canonical_json(_cycle_to_dict(current)) != _canonical_json(_cycle_to_dict(cycle)):
                raise RemediationStoreError("Remediation cycle changed before authorization was recorded.")
            return self.save_cycle(
                current, expected_revision=revision, event_type="attempt_authorized",
                actor_id=actor_id, idempotency_key=f"authorized:{remediation_id}", now=now,
            )
        except RemediationStoreError:
            raise
        except Exception as exc:
            raise RemediationStoreError("Exact-scope human intake approval is required for this remediation attempt.") from exc

    def dispatch_attempt(self, remediation_id: str, *, queue: PostgreSQLTaskQueue,
                        approval_ledger: PostgreSQLApprovalLedger, actor_id: str,
                        now: datetime | None = None):
        self._same_database(queue, approval_ledger, self._connection_factory)
        actor, stamp = _actor(actor_id), _stamp(now)
        connection = self._connect()
        cursor = None
        try:
            cursor = connection.cursor()
            cursor.execute(
                """SELECT parent_task_id,attempt,request_json,request_digest
                   FROM remediation_attempt_index WHERE remediation_id=%s FOR UPDATE""",
                (remediation_id,),
            )
            indexed = cursor.fetchone()
            if indexed is None:
                raise RemediationStoreError("Remediation attempt is not present in the immutable attempt index.")
            parent_id, attempt_no, request_json, request_digest = indexed
            request = _decode_request(request_json)
            calculated = hashlib.sha256(_canonical_json(_request_to_dict(request)).encode("utf-8")).hexdigest()
            if request.remediation_id != remediation_id or request.parent_task_id != parent_id or request.attempt != attempt_no or calculated != request_digest:
                raise RemediationStoreError("Immutable remediation attempt index failed its digest check.")

            cursor.execute(
                "SELECT cycle_json FROM remediation_cycles WHERE parent_task_id=%s FOR UPDATE",
                (parent_id,),
            )
            cycle_row = cursor.fetchone()
            if cycle_row is None:
                raise RemediationStoreError("Indexed remediation attempt has no parent cycle.")
            cycle = _cycle_from_json(cycle_row[0])
            matches = tuple(item for item in cycle.attempts if item.remediation_id == remediation_id)
            if len(matches) != 1 or _canonical_json(_request_to_dict(matches[0])) != request_json:
                raise RemediationStoreError("Indexed remediation request conflicts with its parent cycle.")
            spec = remediation_task_spec(request)
            spec_json = _encode_spec(spec)
            task_digest = hashlib.sha256(spec_json.encode("utf-8")).hexdigest()

            cursor.execute(
                """SELECT parent_task_id,attempt,task_digest,approval_id
                   FROM remediation_dispatches WHERE remediation_id=%s""",
                (remediation_id,),
            )
            receipt = cursor.fetchone()
            if receipt is not None:
                cursor.execute(
                    """SELECT task_id,spec_json,status,created_at,updated_at,worker_id,
                              lease_until,attempts,lease_generation,next_attempt_at
                       FROM queued_tasks WHERE task_id=%s""",
                    (remediation_id,),
                )
                queued_row = cursor.fetchone()
                cursor.execute(
                    """SELECT parent_task_id,task_digest,approval_id,idempotency_key
                       FROM remediation_dispatch_events WHERE remediation_id=%s""",
                    (remediation_id,),
                )
                journal = cursor.fetchall()
                if (queued_row is None or receipt[0] != parent_id or receipt[1] != attempt_no
                        or receipt[2] != task_digest or len(journal) != 1
                        or journal[0][0] != parent_id or journal[0][1] != task_digest
                        or journal[0][2] != receipt[3] or journal[0][3] != f"dispatch:{remediation_id}"
                        or hashlib.sha256(queued_row[1].encode("utf-8")).hexdigest() != task_digest):
                    raise RemediationStoreError("Queued task or dispatch journal differs from its immutable receipt.")
                task = queue._task(queued_row)
                connection.commit()
                return task

            try:
                authorize_remediation_request(cycle, remediation_id)
            except RemediationError as exc:
                raise RemediationStoreError("Only the current pending remediation attempt may be dispatched.") from exc

            self._lock_intake_approval(cursor, remediation_id)
            cursor.execute(
                """SELECT approval_id,scope_digest,approved FROM approval_events
                   WHERE task_id=%s AND stage='intake'
                   ORDER BY approval_id DESC LIMIT 1""",
                (remediation_id,),
            )
            approval = cursor.fetchone()
            if approval is None or approval[2] is not True or approval[1] != scope_fingerprint(spec):
                raise RemediationStoreError("Latest exact-scope human intake approval is missing or rejected.")

            cursor.execute("SELECT 1 FROM queued_tasks WHERE task_id=%s", (remediation_id,))
            if cursor.fetchone() is not None:
                raise RemediationStoreError("A queue task already uses this remediation ID without a dispatch receipt.")

            cursor.execute(
                """INSERT INTO queued_tasks(
                       task_id,spec_json,status,created_at,updated_at,worker_id,lease_until,
                       attempts,lease_generation,next_attempt_at
                   ) VALUES(%s,%s,'pending',%s,%s,NULL,NULL,0,0,NULL)""",
                (remediation_id, spec_json, stamp, stamp),
            )
            cursor.execute(
                """INSERT INTO queue_events(
                       task_id,event_type,actor_id,occurred_at,previous_status,new_status,
                       attempt,reason,lease_generation
                   ) VALUES(%s,'enqueued',%s,%s,NULL,'pending',0,%s,0)""",
                (remediation_id, actor, stamp,
                 f"approved remediation for {parent_id}; attempt {attempt_no}"),
            )
            cursor.execute(
                """INSERT INTO remediation_dispatches
                   (remediation_id,parent_task_id,attempt,task_digest,approval_id,queued_at)
                   VALUES(%s,%s,%s,%s,%s,%s)""",
                (remediation_id, parent_id, attempt_no, task_digest, int(approval[0]), stamp),
            )
            cursor.execute(
                """INSERT INTO remediation_dispatch_events
                   (remediation_id,parent_task_id,actor_id,occurred_at,task_digest,approval_id,idempotency_key)
                   VALUES(%s,%s,%s,%s,%s,%s,%s)""",
                (remediation_id, parent_id, actor, stamp, task_digest, int(approval[0]), f"dispatch:{remediation_id}"),
            )
            cursor.execute(
                """SELECT task_id,spec_json,status,created_at,updated_at,worker_id,
                          lease_until,attempts,lease_generation,next_attempt_at
                   FROM queued_tasks WHERE task_id=%s""",
                (remediation_id,),
            )
            queued_row = cursor.fetchone()
            if queued_row is None:
                raise RemediationStoreError("Queue insert could not be read back before commit.")
            task = queue._task(queued_row)
            connection.commit()
            return task
        except (RemediationStoreError, QueueError):
            connection.rollback()
            raise
        except Exception as exc:
            connection.rollback()
            raise RemediationStoreError(f"Could not dispatch PostgreSQL remediation attempt: {type(exc).__name__}") from exc
        finally:
            if cursor is not None:
                cursor.close()
            connection.close()

    def events(self, parent_task_id: str):
        return self._read_events(
            "SELECT event_id,parent_task_id,event_type,actor_id,occurred_at,revision,idempotency_key,payload_json FROM remediation_cycle_events WHERE parent_task_id=%s ORDER BY event_id",
            (parent_task_id,),
        )

    def dispatch_events(self, remediation_id: str):
        return self._read_events(
            "SELECT event_id,remediation_id,parent_task_id,actor_id,occurred_at,task_digest,approval_id,idempotency_key FROM remediation_dispatch_events WHERE remediation_id=%s ORDER BY event_id",
            (remediation_id,),
        )

    def _read_events(self, query: str, params: tuple):
        connection = self._connect()
        cursor = None
        try:
            cursor = connection.cursor()
            cursor.execute(query, params)
            rows = cursor.fetchall()
            columns = [item[0] for item in cursor.description]
            return tuple(dict(zip(columns, row)) for row in rows)
        except Exception as exc:
            raise RemediationStoreError(f"Could not read PostgreSQL remediation events: {type(exc).__name__}") from exc
        finally:
            if cursor is not None:
                cursor.close()
            connection.close()

    def close(self):
        """Connections are operation-scoped; retained for SQLite adapter parity."""
        return None

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, traceback):
        self.close()
