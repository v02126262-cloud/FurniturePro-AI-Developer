"""PostgreSQL durable remediation cycles and atomic approval-gated dispatch."""
from __future__ import annotations

from datetime import datetime, timezone
import hashlib
import json
from typing import Any, Callable

from .approvals import ApprovalStage, scope_fingerprint
from .postgresql_approvals import PostgreSQLApprovalLedger
from .postgresql_task_queue import PostgreSQLTaskQueue
from .remediation_cycle import (
    RemediationCycle, RemediationError, RemediationRequest,
    _validate_cycle, authorize_remediation_request,
)
from .remediation_cycle_store import (
    RemediationStoreError, _canonical_json, _cycle_from_json,
    _cycle_to_dict, _request_to_dict, remediation_task_spec,
)
from .task_queue import QueueError, _encode_spec


def _utc(value: datetime | None = None) -> datetime:
    moment = value or datetime.now(timezone.utc)
    if not isinstance(moment, datetime) or moment.tzinfo is None:
        raise RemediationStoreError("Remediation timestamps must be timezone-aware.")
    return moment.astimezone(timezone.utc)


class PostgreSQLRemediationCycleStore:
    """Revisioned PostgreSQL cycle store with immutable evidence and atomic dispatch."""

    def __init__(self, connection_factory: Callable[[], Any]):
        if not callable(connection_factory):
            raise RemediationStoreError("An explicit PostgreSQL connection factory is required.")
        self._connection_factory = connection_factory

    def _connect(self):
        try:
            connection = self._connection_factory()
        except Exception as exc:
            raise RemediationStoreError(
                f"Could not connect to PostgreSQL remediation store: {type(exc).__name__}"
            ) from exc
        if not callable(getattr(connection, "cursor", None)):
            try:
                connection.close()
            except Exception:
                pass
            raise RemediationStoreError("Connection factory must return a DB-API connection.")
        if getattr(connection, "autocommit", False):
            connection.close()
            raise RemediationStoreError("PostgreSQL remediation connections must have autocommit disabled.")
        return connection

    @staticmethod
    def _actor(actor_id: str) -> str:
        if not isinstance(actor_id, str) or not actor_id.strip() or len(actor_id) > 100:
            raise RemediationStoreError("actor_id must be non-empty text within 100 characters.")
        return actor_id.strip()

    @staticmethod
    def _insert_attempt_index(cursor, request: RemediationRequest) -> None:
        payload = _canonical_json(_request_to_dict(request))
        digest = hashlib.sha256(payload.encode("utf-8")).hexdigest()
        cursor.execute(
            """INSERT INTO remediation_attempt_index(
                   remediation_id,parent_task_id,attempt,request_json,request_digest
               ) VALUES (%s,%s,%s,%s,%s)""",
            (request.remediation_id, request.parent_task_id, request.attempt, payload, digest),
        )

    def create_cycle(
        self, cycle: RemediationCycle, *, actor_id: str,
        now: datetime | None = None,
    ) -> RemediationCycle:
        actor = self._actor(actor_id)
        payload = _canonical_json(_cycle_to_dict(cycle))
        stamp = _utc(now)
        connection = self._connect()
        try:
            cursor = connection.cursor()
            cursor.execute(
                "SELECT pg_advisory_xact_lock(hashtext(%s), hashtext('remediation-cycle'))",
                (cycle.parent_task_id,),
            )
            cursor.execute(
                "SELECT cycle_json FROM remediation_cycles WHERE parent_task_id=%s FOR UPDATE",
                (cycle.parent_task_id,),
            )
            row = cursor.fetchone()
            if row is not None:
                if row[0] != payload:
                    raise RemediationStoreError(
                        "A different remediation cycle already exists for this parent task."
                    )
                connection.commit()
                return _cycle_from_json(row[0])
            cursor.execute(
                """INSERT INTO remediation_cycles(parent_task_id,cycle_json,revision,updated_at)
                   VALUES (%s,%s,1,%s)""",
                (cycle.parent_task_id, payload, stamp),
            )
            for request in cycle.attempts:
                self._insert_attempt_index(cursor, request)
            cursor.execute(
                """INSERT INTO remediation_cycle_events(
                       parent_task_id,event_type,actor_id,occurred_at,revision,
                       idempotency_key,payload_json
                   ) VALUES (%s,'created',%s,%s,1,%s,%s)""",
                (cycle.parent_task_id, actor, stamp, f"create:{cycle.parent_task_id}", payload),
            )
            connection.commit()
            return cycle
        except RemediationStoreError:
            connection.rollback()
            raise
        except Exception as exc:
            connection.rollback()
            raise RemediationStoreError(
                f"Could not create PostgreSQL remediation cycle: {type(exc).__name__}"
            ) from exc
        finally:
            connection.close()

    def load_cycle(self, parent_task_id: str) -> tuple[RemediationCycle, int] | None:
        connection = self._connect()
        try:
            cursor = connection.cursor()
            cursor.execute(
                "SELECT cycle_json,revision FROM remediation_cycles WHERE parent_task_id=%s",
                (parent_task_id,),
            )
            row = cursor.fetchone()
            connection.commit()
            if row is None:
                return None
            return _cycle_from_json(row[0]), int(row[1])
        except RemediationStoreError:
            connection.rollback()
            raise
        except Exception as exc:
            connection.rollback()
            raise RemediationStoreError(
                f"Could not load PostgreSQL remediation cycle: {type(exc).__name__}"
            ) from exc
        finally:
            connection.close()

    def save_cycle(
        self, cycle: RemediationCycle, *, expected_revision: int,
        event_type: str, actor_id: str, idempotency_key: str,
        now: datetime | None = None,
    ) -> tuple[RemediationCycle, int]:
        actor = self._actor(actor_id)
        if (isinstance(expected_revision, bool) or not isinstance(expected_revision, int)
                or expected_revision < 1):
            raise RemediationStoreError("expected_revision must be a positive integer.")
        if event_type not in {"audit_recorded", "attempt_authorized"}:
            raise RemediationStoreError("Unsupported remediation cycle event type.")
        if (not isinstance(idempotency_key, str) or not idempotency_key.strip()
                or len(idempotency_key) > 200):
            raise RemediationStoreError("A bounded idempotency key is required.")
        payload = _canonical_json(_cycle_to_dict(cycle))
        stamp = _utc(now)
        connection = self._connect()
        try:
            cursor = connection.cursor()
            cursor.execute(
                "SELECT parent_task_id FROM remediation_cycles WHERE parent_task_id=%s FOR UPDATE",
                (cycle.parent_task_id,),
            )
            if cursor.fetchone() is None:
                raise RemediationStoreError("Remediation cycle does not exist in durable storage.")
            cursor.execute(
                """SELECT parent_task_id,event_type,payload_json,revision
                   FROM remediation_cycle_events WHERE idempotency_key=%s""",
                (idempotency_key,),
            )
            previous = cursor.fetchone()
            if previous is not None:
                if previous[0] != cycle.parent_task_id or previous[1] != event_type or previous[2] != payload:
                    raise RemediationStoreError(
                        "Idempotency key was reused for a different remediation event."
                    )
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
                """SELECT cycle_json,revision FROM remediation_cycles
                   WHERE parent_task_id=%s FOR UPDATE""",
                (cycle.parent_task_id,),
            )
            current = cursor.fetchone()
            if current is None or int(current[1]) != expected_revision:
                raise RemediationStoreError(
                    "Remediation cycle revision changed; reload before retrying."
                )
            previous_cycle = _cycle_from_json(current[0])
            if (len(cycle.attempts) < len(previous_cycle.attempts)
                    or cycle.attempts[:len(previous_cycle.attempts)] != previous_cycle.attempts):
                raise RemediationStoreError(
                    "Persisted remediation attempts are immutable and append-only."
                )
            for request in cycle.attempts[len(previous_cycle.attempts):]:
                self._insert_attempt_index(cursor, request)
            next_revision = expected_revision + 1
            cursor.execute(
                """UPDATE remediation_cycles
                   SET cycle_json=%s,revision=%s,updated_at=%s
                   WHERE parent_task_id=%s AND revision=%s""",
                (payload, next_revision, stamp, cycle.parent_task_id, expected_revision),
            )
            if cursor.rowcount != 1:
                raise RemediationStoreError("Remediation cycle compare-and-set failed.")
            cursor.execute(
                """INSERT INTO remediation_cycle_events(
                       parent_task_id,event_type,actor_id,occurred_at,revision,
                       idempotency_key,payload_json
                   ) VALUES (%s,%s,%s,%s,%s,%s,%s)""",
                (cycle.parent_task_id, event_type, actor, stamp, next_revision,
                 idempotency_key, payload),
            )
            connection.commit()
            return cycle, next_revision
        except RemediationStoreError:
            connection.rollback()
            raise
        except Exception as exc:
            connection.rollback()
            raise RemediationStoreError(
                f"Could not persist PostgreSQL remediation event: {type(exc).__name__}"
            ) from exc
        finally:
            connection.close()

    def authorize_attempt(
        self, cycle: RemediationCycle, remediation_id: str, *,
        approval_ledger: PostgreSQLApprovalLedger, actor_id: str,
        now: datetime | None = None,
    ) -> tuple[RemediationCycle, int]:
        actor = self._actor(actor_id)
        if (not isinstance(approval_ledger, PostgreSQLApprovalLedger)
                or approval_ledger._connection_factory is not self._connection_factory):
            raise RemediationStoreError(
                "An approval ledger using the same PostgreSQL connection factory is required."
            )
        try:
            request = authorize_remediation_request(cycle, remediation_id)
            spec = remediation_task_spec(request)
            approval_ledger.require_approved(
                request.remediation_id, ApprovalStage.INTAKE, scope_fingerprint(spec),
            )
        except Exception as exc:
            raise RemediationStoreError(
                "Exact-scope human intake approval is required for this remediation attempt."
            ) from exc
        loaded = self.load_cycle(cycle.parent_task_id)
        if loaded is None:
            raise RemediationStoreError("Remediation cycle does not exist in durable storage.")
        current, revision = loaded
        if _canonical_json(_cycle_to_dict(current)) != _canonical_json(_cycle_to_dict(cycle)):
            raise RemediationStoreError("Remediation cycle changed before authorization was recorded.")
        return self.save_cycle(
            current, expected_revision=revision, event_type="attempt_authorized",
            actor_id=actor, idempotency_key=f"authorized:{remediation_id}", now=now,
        )

    def dispatch_attempt(
        self, remediation_id: str, *, queue: PostgreSQLTaskQueue,
        approval_ledger: PostgreSQLApprovalLedger, actor_id: str,
        now: datetime | None = None,
    ):
        """Atomically verify the latest exact-scope approval and append one queue receipt."""
        actor = self._actor(actor_id)
        if (not isinstance(queue, PostgreSQLTaskQueue)
                or not isinstance(approval_ledger, PostgreSQLApprovalLedger)
                or queue._connection_factory is not self._connection_factory
                or approval_ledger._connection_factory is not self._connection_factory):
            raise RemediationStoreError(
                "Queue, approval ledger, and remediation store must share one connection factory."
            )
        stamp = _utc(now)
        connection = self._connect()
        try:
            cursor = connection.cursor()
            cursor.execute(
                """SELECT parent_task_id,attempt,request_json,request_digest
                   FROM remediation_attempt_index
                   WHERE remediation_id=%s FOR UPDATE""",
                (remediation_id,),
            )
            attempt_row = cursor.fetchone()
            if attempt_row is None:
                raise RemediationStoreError(
                    "Remediation attempt is not present in the immutable attempt index."
                )
            parent_task_id, attempt, request_json, request_digest = attempt_row
            cursor.execute(
                "SELECT cycle_json FROM remediation_cycles WHERE parent_task_id=%s FOR UPDATE",
                (parent_task_id,),
            )
            cycle_row = cursor.fetchone()
            if cycle_row is None:
                raise RemediationStoreError("Indexed remediation attempt has no parent cycle.")
            cycle = _cycle_from_json(cycle_row[0])
            matches = tuple(item for item in cycle.attempts if item.remediation_id == remediation_id)
            if len(matches) != 1 or _canonical_json(_request_to_dict(matches[0])) != request_json:
                raise RemediationStoreError(
                    "Indexed remediation request conflicts with its parent cycle."
                )
            request = matches[0]
            if (request.parent_task_id != parent_task_id or request.attempt != int(attempt)
                    or hashlib.sha256(request_json.encode("utf-8")).hexdigest() != request_digest):
                raise RemediationStoreError("Immutable remediation attempt index failed its digest check.")
            spec = remediation_task_spec(request)
            spec_json = _encode_spec(spec)
            task_digest = hashlib.sha256(spec_json.encode("utf-8")).hexdigest()

            cursor.execute(
                """SELECT parent_task_id,attempt,task_digest,approval_id
                   FROM remediation_dispatches WHERE remediation_id=%s FOR UPDATE""",
                (remediation_id,),
            )
            dispatch = cursor.fetchone()
            if dispatch is not None:
                cursor.execute(
                    """SELECT task_id,spec_json,status,created_at,updated_at,worker_id,
                              lease_until,attempts,lease_generation,next_attempt_at
                       FROM queued_tasks WHERE task_id=%s""",
                    (remediation_id,),
                )
                queued_row = cursor.fetchone()
                if queued_row is None:
                    raise RemediationStoreError("Dispatch receipt exists but its queue task is missing.")
                task = queue._task(queued_row)
                if hashlib.sha256(_encode_spec(task.spec).encode("utf-8")).hexdigest() != task_digest:
                    raise RemediationStoreError("Queued remediation task differs from its immutable receipt.")
                cursor.execute(
                    """SELECT parent_task_id,task_digest,approval_id,idempotency_key
                       FROM remediation_dispatch_events WHERE remediation_id=%s""",
                    (remediation_id,),
                )
                receipts = cursor.fetchall()
                if (dispatch[0] != parent_task_id or int(dispatch[1]) != int(attempt)
                        or dispatch[2] != task_digest or len(receipts) != 1
                        or receipts[0][0] != parent_task_id or receipts[0][1] != task_digest
                        or int(receipts[0][2]) != int(dispatch[3])
                        or receipts[0][3] != f"dispatch:{remediation_id}"):
                    raise RemediationStoreError(
                        "Queued remediation task or dispatch journal differs from its immutable receipt."
                    )
                connection.commit()
                return task

            try:
                authorize_remediation_request(cycle, remediation_id)
            except RemediationError as exc:
                raise RemediationStoreError(
                    "Only the current pending remediation attempt may be dispatched."
                ) from exc
            cursor.execute(
                """SELECT approval_id,scope_digest,approved
                   FROM approval_events WHERE task_id=%s AND stage='intake'
                   ORDER BY approval_id DESC LIMIT 1""",
                (remediation_id,),
            )
            approval = cursor.fetchone()
            if (approval is None or not bool(approval[2])
                    or approval[1] != scope_fingerprint(spec)):
                raise RemediationStoreError(
                    "Latest exact-scope human intake approval is missing or rejected."
                )
            approval_id = int(approval[0])
            cursor.execute("SELECT 1 FROM queued_tasks WHERE task_id=%s", (remediation_id,))
            if cursor.fetchone() is not None:
                raise RemediationStoreError(
                    "A queue task already uses this remediation ID without a dispatch receipt."
                )
            cursor.execute(
                """INSERT INTO queued_tasks(
                       task_id,spec_json,status,created_at,updated_at,worker_id,lease_until,
                       attempts,lease_generation,next_attempt_at
                   ) VALUES (%s,%s,'pending',%s,%s,NULL,NULL,0,0,NULL)""",
                (remediation_id, spec_json, stamp, stamp),
            )
            PostgreSQLTaskQueue._append_event(
                cursor, remediation_id, "enqueued", actor, stamp,
                None, "pending", 0, 0,
                reason=f"approved remediation for {parent_task_id}; attempt {request.attempt}",
            )
            cursor.execute(
                """INSERT INTO remediation_dispatches(
                       remediation_id,parent_task_id,attempt,task_digest,approval_id,queued_at
                   ) VALUES (%s,%s,%s,%s,%s,%s)""",
                (remediation_id, parent_task_id, request.attempt, task_digest, approval_id, stamp),
            )
            cursor.execute(
                """INSERT INTO remediation_dispatch_events(
                       remediation_id,parent_task_id,actor_id,occurred_at,
                       task_digest,approval_id,idempotency_key
                   ) VALUES (%s,%s,%s,%s,%s,%s,%s)""",
                (remediation_id, parent_task_id, actor, stamp, task_digest,
                 approval_id, f"dispatch:{remediation_id}"),
            )
            connection.commit()
            return queue.get(remediation_id)
        except (RemediationStoreError, QueueError):
            connection.rollback()
            raise
        except Exception as exc:
            connection.rollback()
            raise RemediationStoreError(
                f"Could not dispatch PostgreSQL remediation attempt: {type(exc).__name__}"
            ) from exc
        finally:
            connection.close()

    def events(self, parent_task_id: str) -> tuple[dict[str, object], ...]:
        connection = self._connect()
        try:
            cursor = connection.cursor()
            cursor.execute(
                """SELECT event_id,parent_task_id,event_type,actor_id,occurred_at,
                          revision,idempotency_key,payload_json
                   FROM remediation_cycle_events WHERE parent_task_id=%s ORDER BY event_id""",
                (parent_task_id,),
            )
            columns = ("event_id","parent_task_id","event_type","actor_id",
                       "occurred_at","revision","idempotency_key","payload_json")
            result = tuple(dict(zip(columns, row)) for row in cursor.fetchall())
            connection.commit()
            return result
        except Exception as exc:
            connection.rollback()
            raise RemediationStoreError(
                f"Could not read PostgreSQL remediation events: {type(exc).__name__}"
            ) from exc
        finally:
            connection.close()

    def dispatch_events(self, remediation_id: str) -> tuple[dict[str, object], ...]:
        connection = self._connect()
        try:
            cursor = connection.cursor()
            cursor.execute(
                """SELECT event_id,remediation_id,parent_task_id,actor_id,occurred_at,
                          task_digest,approval_id,idempotency_key
                   FROM remediation_dispatch_events WHERE remediation_id=%s ORDER BY event_id""",
                (remediation_id,),
            )
            columns = ("event_id","remediation_id","parent_task_id","actor_id",
                       "occurred_at","task_digest","approval_id","idempotency_key")
            result = tuple(dict(zip(columns, row)) for row in cursor.fetchall())
            connection.commit()
            return result
        except Exception as exc:
            connection.rollback()
            raise RemediationStoreError(
                f"Could not read PostgreSQL remediation dispatch events: {type(exc).__name__}"
            ) from exc
        finally:
            connection.close()

    def close(self) -> None:
        """The adapter owns no persistent connection."""
        return None
