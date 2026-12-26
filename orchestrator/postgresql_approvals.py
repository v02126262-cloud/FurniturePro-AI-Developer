"""PostgreSQL append-only human approval ledger."""
from __future__ import annotations

from datetime import datetime, timezone
from typing import Any, Callable
import re

from .approvals import (
    ApprovalError, ApprovalRecord, ApprovalStage, MAX_ACTOR_ID_CHARS,
    _SCOPE_DIGEST, _TASK_ID, _utc,
)


class PostgreSQLApprovalLedger:
    """DB-API adapter preserving latest-decision-per-scope approval semantics."""

    def __init__(self, connection_factory: Callable[[], Any]):
        if not callable(connection_factory):
            raise ApprovalError("An explicit PostgreSQL connection factory is required.")
        self._connection_factory = connection_factory

    def _connect(self):
        try:
            connection = self._connection_factory()
        except Exception as exc:
            raise ApprovalError(f"Could not connect to PostgreSQL: {type(exc).__name__}") from exc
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
            raise ApprovalError(
                f"Could not validate PostgreSQL approval-ledger connection: {type(exc).__name__}"
            ) from exc
        if not callable(cursor_factory):
            close_after_validation_failure()
            raise ApprovalError("Connection factory must return a DB-API connection.")
        if autocommit:
            close_after_validation_failure()
            raise ApprovalError(
                "PostgreSQL approval-ledger connections must have autocommit disabled."
            )
        return connection

    @staticmethod
    def _record(row) -> ApprovalRecord:
        if row is None or len(row) != 7:
            raise ApprovalError("PostgreSQL returned a malformed approval record.")
        decided_at = row[6]
        if isinstance(decided_at, datetime):
            if decided_at.tzinfo is None:
                raise ApprovalError("PostgreSQL returned a naive approval timestamp.")
            decided_at = decided_at.astimezone(timezone.utc).isoformat()
        return ApprovalRecord(
            approval_id=row[0], task_id=row[1], stage=ApprovalStage(row[2]),
            actor_id=row[3], scope_digest=row[4], approved=bool(row[5]),
            decided_at=decided_at,
        )

    def record_decision(self, task_id: str, stage: ApprovalStage, actor_id: str,
                        scope_digest: str, approved: bool, *,
                        now: datetime | None = None) -> ApprovalRecord:
        if not isinstance(task_id, str) or not _TASK_ID.fullmatch(task_id):
            raise ApprovalError("task_id must be 1-64 safe ASCII letters, digits, dots, underscores, or hyphens.")
        if not isinstance(stage, ApprovalStage):
            raise ApprovalError("A valid approval stage is required.")
        if not isinstance(actor_id, str) or not actor_id.strip() or len(actor_id) > MAX_ACTOR_ID_CHARS:
            raise ApprovalError("actor_id must be non-empty text within the length limit.")
        if not isinstance(scope_digest, str) or not _SCOPE_DIGEST.fullmatch(scope_digest):
            raise ApprovalError("scope_digest must be a lowercase SHA-256 hex digest.")
        if not isinstance(approved, bool):
            raise ApprovalError("approved must be a boolean.")
        stamp = _utc(now)
        connection = self._connect()
        cursor = None
        try:
            cursor = connection.cursor()
            cursor.execute(
                "SELECT pg_advisory_xact_lock(731904221, hashtext(%s))",
                (task_id,),
            )
            cursor.execute(
                """INSERT INTO approval_events(
                       task_id,stage,actor_id,scope_digest,approved,decided_at
                   ) VALUES (%s,%s,%s,%s,%s,%s)
                   RETURNING approval_id,task_id,stage,actor_id,scope_digest,approved,decided_at""",
                (task_id, stage.value, actor_id, scope_digest, approved, stamp),
            )
            record = self._record(cursor.fetchone())
            connection.commit()
            return record
        except Exception as exc:
            connection.rollback()
            if isinstance(exc, ApprovalError):
                raise
            raise ApprovalError(f"Could not record approval decision: {type(exc).__name__}") from exc
        finally:
            if cursor is not None:
                cursor.close()
            connection.close()

    def latest(self, task_id: str, stage: ApprovalStage) -> ApprovalRecord | None:
        if not isinstance(stage, ApprovalStage):
            raise ApprovalError("A valid approval stage is required.")
        connection = self._connect()
        cursor = None
        try:
            cursor = connection.cursor()
            cursor.execute(
                """SELECT approval_id,task_id,stage,actor_id,scope_digest,approved,decided_at
                   FROM approval_events WHERE task_id=%s AND stage=%s
                   ORDER BY approval_id DESC LIMIT 1""",
                (task_id, stage.value),
            )
            row = cursor.fetchone()
            return self._record(row) if row else None
        except Exception as exc:
            if isinstance(exc, ApprovalError):
                raise
            raise ApprovalError(f"Could not read approval decision: {type(exc).__name__}") from exc
        finally:
            if cursor is not None:
                cursor.close()
            connection.close()

    def is_approved(self, task_id: str, stage: ApprovalStage, scope_digest: str) -> bool:
        record = self.latest(task_id, stage)
        return bool(record and record.approved and record.scope_digest == scope_digest)

    def require_approved(self, task_id: str, stage: ApprovalStage,
                         scope_digest: str) -> ApprovalRecord:
        record = self.latest(task_id, stage)
        if not record or not record.approved or record.scope_digest != scope_digest:
            stage_name = stage.value if isinstance(stage, ApprovalStage) else "unknown"
            raise ApprovalError(
                f"Current human approval is required for stage '{stage_name}' and this exact task scope."
            )
        return record
