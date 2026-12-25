"""PostgreSQL adapter for durable, revisioned sandbox execution requests."""
from __future__ import annotations

from datetime import datetime, timezone
import json
import re
from typing import Any, Callable, Mapping

from .sandbox_execution_requests import (
    SandboxExecutionRequest, SandboxExecutionRequestEvent, SandboxRequestError,
    _REQUEST_ID, _TASK_ID, _DIGEST, _STATES, _TRANSITIONS, _canonical_json,
)


class PostgreSQLSandboxExecutionRequestStore:
    """Shared multi-host request store; approval is verified against approval_events."""

    def __init__(self, connection_factory: Callable[[], Any]):
        if not callable(connection_factory):
            raise SandboxRequestError("An explicit PostgreSQL connection factory is required.")
        self._connection_factory = connection_factory

    def _connect(self):
        try:
            connection = self._connection_factory()
        except Exception as exc:
            raise SandboxRequestError(
                f"Could not connect to PostgreSQL sandbox request store: {type(exc).__name__}"
            ) from exc
        if not callable(getattr(connection, "cursor", None)):
            try:
                connection.close()
            except Exception:
                pass
            raise SandboxRequestError("Connection factory must return a DB-API connection.")
        if getattr(connection, "autocommit", False):
            connection.close()
            raise SandboxRequestError("PostgreSQL request-store connections must disable autocommit.")
        return connection

    @staticmethod
    def _epoch(value) -> int:
        if not isinstance(value, datetime) or value.tzinfo is None:
            raise SandboxRequestError("PostgreSQL returned a naive or malformed timestamp.")
        return int(value.astimezone(timezone.utc).timestamp())

    @classmethod
    def _request(cls, row) -> SandboxExecutionRequest:
        if row is None or len(row) != 11:
            raise SandboxRequestError("PostgreSQL returned a malformed sandbox request.")
        payload = row[5] if isinstance(row[5], dict) else json.loads(row[5])
        return SandboxExecutionRequest(
            request_id=row[0], revision=row[1], task_id=row[2],
            scope_digest=str(row[3]).strip(), request_digest=str(row[4]).strip(),
            request_json=payload, state=row[6], created_by=row[7],
            created_at=cls._epoch(row[8]), updated_at=cls._epoch(row[9]),
            approval_event_id=row[10],
        )

    @staticmethod
    def _select_sql():
        return """SELECT request_id,revision,task_id,scope_digest,request_digest,
                         request_json,state,created_by,created_at,updated_at,approval_event_id
                  FROM sandbox_execution_requests"""

    def create_revision(self, request_id: str, revision: int, task_id: str,
                        scope_digest: str, request_json: Mapping[str, object],
                        actor_id: str, *, now_epoch: int) -> SandboxExecutionRequest:
        if not isinstance(request_id, str) or not _REQUEST_ID.fullmatch(request_id):
            raise SandboxRequestError("Invalid request ID.")
        if not isinstance(task_id, str) or not _TASK_ID.fullmatch(task_id):
            raise SandboxRequestError("Invalid task ID.")
        if isinstance(revision, bool) or not isinstance(revision, int) or revision < 1:
            raise SandboxRequestError("Revision must be a positive integer.")
        if not isinstance(scope_digest, str) or not _DIGEST.fullmatch(scope_digest):
            raise SandboxRequestError("A lowercase SHA-256 task scope digest is required.")
        if not isinstance(actor_id, str) or not actor_id.strip() or len(actor_id) > 100:
            raise SandboxRequestError("A bounded non-empty actor ID is required.")
        if isinstance(now_epoch, bool) or not isinstance(now_epoch, int) or now_epoch < 0:
            raise SandboxRequestError("Timestamp must be a non-negative integer.")
        encoded, digest = _canonical_json(request_json)
        required = {"task_spec_digest","plan","source_revision","image_digest",
                    "command","resource_limits","writable_paths"}
        if not required.issubset(request_json.keys()) or request_json["task_spec_digest"] != scope_digest:
            raise SandboxRequestError("Request must contain complete evidence bound to the exact TaskSpec scope.")
        connection = self._connect()
        cursor = None
        try:
            cursor = connection.cursor()
            cursor.execute("SELECT pg_advisory_xact_lock(731904221, hashtext(%s))", (request_id,))
            cursor.execute(
                "SELECT COALESCE(MAX(revision),0) FROM sandbox_execution_requests WHERE request_id=%s",
                (request_id,),
            )
            expected = int(cursor.fetchone()[0]) + 1
            if revision != expected:
                raise SandboxRequestError("Request revisions must be created sequentially.")
            cursor.execute(
                """INSERT INTO sandbox_execution_requests
                   (request_id,revision,task_id,scope_digest,request_digest,request_json,
                    state,created_by,created_at,updated_at)
                   VALUES(%s,%s,%s,%s,%s,%s::jsonb,'proposed',%s,to_timestamp(%s),to_timestamp(%s))
                   RETURNING request_id,revision,task_id,scope_digest,request_digest,
                             request_json,state,created_by,created_at,updated_at,approval_event_id""",
                (request_id,revision,task_id,scope_digest,digest,encoded,actor_id,now_epoch,now_epoch),
            )
            result = self._request(cursor.fetchone())
            cursor.execute(
                """INSERT INTO sandbox_execution_request_events
                   (request_id,revision,event_type,actor_id,payload_json,occurred_at)
                   VALUES(%s,%s,'request_created',%s,%s::jsonb,to_timestamp(%s))""",
                (request_id,revision,actor_id,json.dumps({"request_digest":digest}),now_epoch),
            )
            connection.commit()
            return result
        except Exception as exc:
            connection.rollback()
            if isinstance(exc, SandboxRequestError):
                raise
            raise SandboxRequestError(
                f"Could not create sandbox request revision: {type(exc).__name__}"
            ) from exc
        finally:
            if cursor is not None:
                cursor.close()
            connection.close()

    def link_human_approval(self, request_id: str, revision: int, approval_event_id: int,
                            actor_id: str, scope_digest: str, *, now_epoch: int
                            ) -> SandboxExecutionRequest:
        if isinstance(approval_event_id, bool) or not isinstance(approval_event_id, int) or approval_event_id < 1:
            raise SandboxRequestError("A positive approval event ID is required.")
        if not isinstance(actor_id, str) or not actor_id.strip() or len(actor_id) > 100:
            raise SandboxRequestError("A bounded human actor ID is required.")
        if isinstance(now_epoch, bool) or not isinstance(now_epoch, int) or now_epoch < 0:
            raise SandboxRequestError("Timestamp must be a non-negative integer.")
        connection = self._connect()
        cursor = None
        try:
            cursor = connection.cursor()
            cursor.execute(
                self._select_sql() + " WHERE request_id=%s AND revision=%s FOR UPDATE",
                (request_id,revision),
            )
            request = self._request(cursor.fetchone())
            cursor.execute(
                "SELECT pg_advisory_xact_lock(731904221, hashtext(%s))",
                (request.task_id,),
            )
            if request.state != "awaiting_human_approval" or request.scope_digest != scope_digest:
                raise SandboxRequestError("Request is not awaiting approval for this exact scope.")
            cursor.execute(
                """SELECT approval_id,task_id,stage,actor_id,scope_digest,approved
                   FROM approval_events WHERE approval_id=%s""",
                (approval_event_id,),
            )
            approval = cursor.fetchone()
            cursor.execute(
                """SELECT approval_id FROM approval_events
                   WHERE task_id=%s AND stage='sandbox_execution'
                   ORDER BY approval_id DESC LIMIT 1""",
                (request.task_id,),
            )
            latest = cursor.fetchone()
            if (approval is None or approval[1] != request.task_id
                    or approval[2] != "sandbox_execution" or approval[3] != actor_id
                    or approval[4] != request.scope_digest or not approval[5]
                    or latest is None or latest[0] != approval_event_id):
                raise SandboxRequestError("Latest exact human sandbox approval is required.")
            if request.approval_event_id is not None and request.approval_event_id != approval_event_id:
                raise SandboxRequestError("A different approval event is already linked.")
            cursor.execute(
                """UPDATE sandbox_execution_requests
                   SET state='approved',approval_event_id=%s,updated_at=to_timestamp(%s)
                   WHERE request_id=%s AND revision=%s
                   RETURNING request_id,revision,task_id,scope_digest,request_digest,
                             request_json,state,created_by,created_at,updated_at,approval_event_id""",
                (approval_event_id,now_epoch,request_id,revision),
            )
            result = self._request(cursor.fetchone())
            cursor.execute(
                """INSERT INTO sandbox_execution_request_events
                   (request_id,revision,event_type,actor_id,payload_json,occurred_at)
                   VALUES(%s,%s,'approval_linked',%s,%s::jsonb,to_timestamp(%s))""",
                (request_id,revision,actor_id,
                 json.dumps({"approval_event_id":approval_event_id,"scope_digest":scope_digest}),
                 now_epoch),
            )
            connection.commit()
            return result
        except Exception as exc:
            connection.rollback()
            if isinstance(exc, SandboxRequestError):
                raise
            raise SandboxRequestError(
                f"Could not link human sandbox approval: {type(exc).__name__}"
            ) from exc
        finally:
            if cursor is not None:
                cursor.close()
            connection.close()

    def transition(self, request_id: str, revision: int, expected_state: str,
                   new_state: str, actor_id: str, *, now_epoch: int,
                   reason: str | None = None) -> SandboxExecutionRequest:
        if expected_state not in _STATES or new_state not in _STATES or new_state not in _TRANSITIONS[expected_state]:
            raise SandboxRequestError("Illegal sandbox request state transition.")
        if not isinstance(actor_id, str) or not actor_id.strip() or len(actor_id) > 100:
            raise SandboxRequestError("A bounded non-empty actor ID is required.")
        if isinstance(now_epoch, bool) or not isinstance(now_epoch, int) or now_epoch < 0:
            raise SandboxRequestError("Timestamp must be a non-negative integer.")
        if reason is not None and (not isinstance(reason, str) or len(reason) > 500):
            raise SandboxRequestError("Transition reason must be at most 500 characters.")
        connection = self._connect()
        cursor = None
        try:
            cursor = connection.cursor()
            cursor.execute(
                self._select_sql() + " WHERE request_id=%s AND revision=%s FOR UPDATE",
                (request_id,revision),
            )
            request = self._request(cursor.fetchone())
            cursor.execute(
                "SELECT pg_advisory_xact_lock(731904221, hashtext(%s))",
                (request.task_id,),
            )
            if request.state != expected_state:
                raise SandboxRequestError("Sandbox request state changed; refresh before retrying.")
            if new_state in {"executing","completed"}:
                cursor.execute(
                    """SELECT approval_id,scope_digest,approved FROM approval_events
                       WHERE task_id=%s AND stage='sandbox_execution'
                       ORDER BY approval_id DESC LIMIT 1""",
                    (request.task_id,),
                )
                latest = cursor.fetchone()
                if (request.approval_event_id is None or latest is None
                        or latest[0] != request.approval_event_id
                        or latest[1] != request.scope_digest or not latest[2]):
                    raise SandboxRequestError("Current exact human approval is no longer valid.")
            cursor.execute(
                """UPDATE sandbox_execution_requests SET state=%s,updated_at=to_timestamp(%s)
                   WHERE request_id=%s AND revision=%s AND state=%s
                   RETURNING request_id,revision,task_id,scope_digest,request_digest,
                             request_json,state,created_by,created_at,updated_at,approval_event_id""",
                (new_state,now_epoch,request_id,revision,expected_state),
            )
            result = self._request(cursor.fetchone())
            payload = json.dumps({"from":expected_state,"to":new_state,"reason":reason})
            cursor.execute(
                """INSERT INTO sandbox_execution_request_events
                   (request_id,revision,event_type,actor_id,payload_json,occurred_at)
                   VALUES(%s,%s,'state_changed',%s,%s::jsonb,to_timestamp(%s))""",
                (request_id,revision,actor_id,payload,now_epoch),
            )
            connection.commit()
            return result
        except Exception as exc:
            connection.rollback()
            if isinstance(exc, SandboxRequestError):
                raise
            raise SandboxRequestError(
                f"Could not transition sandbox request: {type(exc).__name__}"
            ) from exc
        finally:
            if cursor is not None:
                cursor.close()
            connection.close()

    def get(self, request_id: str, revision: int | None = None):
        if not isinstance(request_id, str) or not _REQUEST_ID.fullmatch(request_id):
            raise SandboxRequestError("Invalid request ID.")
        connection = self._connect()
        cursor = None
        try:
            cursor = connection.cursor()
            if revision is None:
                cursor.execute(
                    self._select_sql() + " WHERE request_id=%s ORDER BY revision DESC LIMIT 1",
                    (request_id,),
                )
            else:
                cursor.execute(
                    self._select_sql() + " WHERE request_id=%s AND revision=%s",
                    (request_id,revision),
                )
            row = cursor.fetchone()
            return self._request(row) if row else None
        finally:
            if cursor is not None:
                cursor.close()
            connection.close()

    def events(self, request_id: str, revision: int):
        connection = self._connect()
        cursor = None
        try:
            cursor = connection.cursor()
            cursor.execute(
                """SELECT event_id,request_id,revision,event_type,actor_id,payload_json,occurred_at
                   FROM sandbox_execution_request_events
                   WHERE request_id=%s AND revision=%s ORDER BY event_id""",
                (request_id,revision),
            )
            rows = cursor.fetchall()
            result = []
            for row in rows:
                payload = row[5] if isinstance(row[5], dict) else json.loads(row[5])
                result.append(SandboxExecutionRequestEvent(
                    event_id=row[0],request_id=row[1],revision=row[2],
                    event_type=row[3],actor_id=row[4],payload=payload,
                    occurred_at=self._epoch(row[6]),
                ))
            return tuple(result)
        finally:
            if cursor is not None:
                cursor.close()
            connection.close()

    def close(self) -> None:
        """Connections are scoped to individual operations."""
        return None
