"""Durable, append-only human approval evidence for bounded task scopes.

The ledger records decisions only; it never creates workflow approvals or starts work.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from enum import Enum
import hashlib
import json
from pathlib import Path
import re
import sqlite3

from .task_contract import TaskSpec

_TASK_ID = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")
_SCOPE_DIGEST = re.compile(r"^[0-9a-f]{64}$")
MAX_ACTOR_ID_CHARS = 100


class ApprovalError(RuntimeError):
    """Raised when approval evidence is invalid or a required approval is absent."""


class ApprovalStage(str, Enum):
    INTAKE = "intake"
    PLAN = "plan"
    IMPLEMENTATION = "implementation"
    FINAL_ACCEPTANCE = "final_acceptance"
    SANDBOX_EXECUTION = "sandbox_execution"


@dataclass(frozen=True)
class ApprovalRecord:
    approval_id: int
    task_id: str
    stage: ApprovalStage
    actor_id: str
    scope_digest: str
    approved: bool
    decided_at: str


def scope_fingerprint(spec: TaskSpec) -> str:
    """Hash the exact project, task text, and allowed paths approved by a human."""
    if not isinstance(spec, TaskSpec):
        raise ApprovalError("A validated TaskSpec is required for scope fingerprinting.")
    payload = {
        "project": spec.project,
        "task": spec.task,
        "allowed_paths": list(spec.allowed_paths),
    }
    encoded = json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def _utc(value: datetime | None = None) -> datetime:
    moment = value or datetime.now(timezone.utc)
    if not isinstance(moment, datetime) or moment.tzinfo is None:
        raise ApprovalError("Approval timestamps must be timezone-aware.")
    return moment.astimezone(timezone.utc)


class SQLiteApprovalLedger:
    """Explicit SQLite ledger; latest decision per task/stage/scope governs access."""

    def __init__(self, db_path: str | Path):
        if not isinstance(db_path, (str, Path)) or not str(db_path).strip():
            raise ApprovalError("An explicit non-empty approval database path is required.")
        self.db_path = str(db_path)
        try:
            self._connection = sqlite3.connect(self.db_path, timeout=10)
            self._connection.row_factory = sqlite3.Row
            self._connection.execute("PRAGMA busy_timeout = 10000")
            self._connection.execute("PRAGMA journal_mode = WAL")
            self._connection.execute(
                """
                CREATE TABLE IF NOT EXISTS approval_events (
                    approval_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    task_id TEXT NOT NULL,
                    stage TEXT NOT NULL CHECK(stage IN ('intake','plan','implementation','final_acceptance','sandbox_execution')),
                    actor_id TEXT NOT NULL,
                    scope_digest TEXT NOT NULL,
                    approved INTEGER NOT NULL CHECK(approved IN (0,1)),
                    decided_at TEXT NOT NULL
                )
                """
            )
            schema_row = self._connection.execute(
                "SELECT sql FROM sqlite_master WHERE type='table' AND name='approval_events'"
            ).fetchone()
            if schema_row and "'sandbox_execution'" not in schema_row["sql"]:
                self._connection.execute("BEGIN IMMEDIATE")
                self._connection.execute("DROP TRIGGER IF EXISTS approval_events_no_update")
                self._connection.execute("DROP TRIGGER IF EXISTS approval_events_no_delete")
                self._connection.execute("DROP INDEX IF EXISTS approval_events_lookup_idx")
                self._connection.execute("ALTER TABLE approval_events RENAME TO approval_events_legacy")
                self._connection.execute(
                    """
                    CREATE TABLE approval_events (
                        approval_id INTEGER PRIMARY KEY AUTOINCREMENT,
                        task_id TEXT NOT NULL,
                        stage TEXT NOT NULL CHECK(stage IN ('intake','plan','implementation','final_acceptance','sandbox_execution')),
                        actor_id TEXT NOT NULL,
                        scope_digest TEXT NOT NULL,
                        approved INTEGER NOT NULL CHECK(approved IN (0,1)),
                        decided_at TEXT NOT NULL
                    )
                    """
                )
                self._connection.execute(
                    "INSERT INTO approval_events SELECT * FROM approval_events_legacy"
                )
                self._connection.execute("DROP TABLE approval_events_legacy")
                self._connection.commit()
            self._connection.execute(
                "CREATE INDEX IF NOT EXISTS approval_events_lookup_idx "
                "ON approval_events(task_id, stage, approval_id)"
            )
            self._connection.executescript(
                """
                CREATE TRIGGER IF NOT EXISTS approval_events_no_update
                BEFORE UPDATE ON approval_events
                BEGIN
                    SELECT RAISE(ABORT, 'approval ledger is append-only');
                END;
                CREATE TRIGGER IF NOT EXISTS approval_events_no_delete
                BEFORE DELETE ON approval_events
                BEGIN
                    SELECT RAISE(ABORT, 'approval ledger is append-only');
                END;
                """
            )
        except (sqlite3.Error, OSError) as exc:
            raise ApprovalError(f"Could not initialize approval ledger: {type(exc).__name__}") from exc

    def record_decision(
        self, task_id: str, stage: ApprovalStage, actor_id: str,
        scope_digest: str, approved: bool, *, now: datetime | None = None,
    ) -> ApprovalRecord:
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
        stamp = _utc(now).isoformat()
        try:
            with self._connection:
                cursor = self._connection.execute(
                    "INSERT INTO approval_events(task_id,stage,actor_id,scope_digest,approved,decided_at) "
                    "VALUES(?,?,?,?,?,?)",
                    (task_id, stage.value, actor_id, scope_digest, int(approved), stamp),
                )
                row = self._connection.execute(
                    "SELECT * FROM approval_events WHERE approval_id=?", (cursor.lastrowid,)
                ).fetchone()
            return self._record(row)
        except sqlite3.Error as exc:
            raise ApprovalError(f"Could not record approval decision: {type(exc).__name__}") from exc

    @staticmethod
    def _record(row: sqlite3.Row) -> ApprovalRecord:
        return ApprovalRecord(
            approval_id=row["approval_id"], task_id=row["task_id"],
            stage=ApprovalStage(row["stage"]), actor_id=row["actor_id"],
            scope_digest=row["scope_digest"], approved=bool(row["approved"]),
            decided_at=row["decided_at"],
        )

    def latest(self, task_id: str, stage: ApprovalStage) -> ApprovalRecord | None:
        if not isinstance(stage, ApprovalStage):
            raise ApprovalError("A valid approval stage is required.")
        try:
            row = self._connection.execute(
                "SELECT * FROM approval_events WHERE task_id=? AND stage=? "
                "ORDER BY approval_id DESC LIMIT 1",
                (task_id, stage.value),
            ).fetchone()
            return self._record(row) if row else None
        except sqlite3.Error as exc:
            raise ApprovalError(f"Could not read approval decision: {type(exc).__name__}") from exc

    def is_approved(self, task_id: str, stage: ApprovalStage, scope_digest: str) -> bool:
        record = self.latest(task_id, stage)
        return bool(record and record.approved and record.scope_digest == scope_digest)

    def require_approved(self, task_id: str, stage: ApprovalStage, scope_digest: str) -> ApprovalRecord:
        record = self.latest(task_id, stage)
        if not record or not record.approved or record.scope_digest != scope_digest:
            raise ApprovalError(f"Current human approval is required for stage '{stage.value}' and this exact task scope.")
        return record

    def close(self) -> None:
        self._connection.close()

    def __enter__(self) -> "SQLiteApprovalLedger":
        return self

    def __exit__(self, exc_type, exc, traceback) -> None:
        self.close()
