"""Durable, revisioned requests for separately approved sandbox execution.

This store records proposals and lifecycle evidence only. It never grants human
approval, validates Docker authority, or starts a sandbox.
"""
from __future__ import annotations

from dataclasses import dataclass
import hashlib
import json
from pathlib import Path
import re
import sqlite3
from threading import Lock
from typing import Mapping

from .approvals import SQLiteApprovalLedger

_REQUEST_ID = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$")
_TASK_ID = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")
_DIGEST = re.compile(r"^[0-9a-f]{64}$")
_STATES = frozenset({
    "proposed", "awaiting_human_approval", "approved", "rejected",
    "executing", "completed", "blocked",
})
_TRANSITIONS = {
    "proposed": frozenset({"awaiting_human_approval", "blocked"}),
    "awaiting_human_approval": frozenset({"approved", "rejected", "blocked"}),
    "approved": frozenset({"executing", "rejected", "blocked"}),
    "executing": frozenset({"completed", "blocked"}),
    "rejected": frozenset(),
    "completed": frozenset(),
    "blocked": frozenset(),
}
_MAX_JSON_BYTES = 64 * 1024
_INIT_LOCK = Lock()


class SandboxRequestError(RuntimeError):
    """Raised when a sandbox request is invalid or its history conflicts."""


@dataclass(frozen=True)
class SandboxExecutionRequest:
    request_id: str
    revision: int
    task_id: str
    scope_digest: str
    request_digest: str
    request_json: Mapping[str, object]
    state: str
    created_by: str
    created_at: int
    updated_at: int
    approval_event_id: int | None


@dataclass(frozen=True)
class SandboxExecutionRequestEvent:
    event_id: int
    request_id: str
    revision: int
    event_type: str
    actor_id: str
    payload: Mapping[str, object]
    occurred_at: int


def _canonical_json(value: Mapping[str, object]) -> tuple[str, str]:
    if not isinstance(value, Mapping):
        raise SandboxRequestError("Request content must be a JSON object.")
    try:
        encoded = json.dumps(dict(value), ensure_ascii=False, sort_keys=True,
                             separators=(",", ":"), allow_nan=False)
        raw = encoded.encode("utf-8")
    except (TypeError, ValueError) as exc:
        raise SandboxRequestError("Request content must contain finite JSON values only.") from exc
    if len(raw) > _MAX_JSON_BYTES:
        raise SandboxRequestError("Request content exceeds the 64 KiB limit.")
    return encoded, hashlib.sha256(raw).hexdigest()


class SQLiteSandboxExecutionRequestStore:
    """SQLite single-host store with immutable revisions and append-only events."""

    def __init__(self, db_path: str | Path):
        if not isinstance(db_path, (str, Path)) or not str(db_path).strip():
            raise SandboxRequestError("An explicit durable database path is required.")
        if str(db_path) == ":memory:":
            raise SandboxRequestError("Sandbox requests require a durable database file.")
        self.db_path = str(Path(db_path).expanduser().resolve())
        try:
            # The state-guard trigger queries approval_events even before any
            # approval exists. Ensure the shared ledger schema before installing it.
            with SQLiteApprovalLedger(self.db_path):
                pass
            with _INIT_LOCK:
                self._db = sqlite3.connect(self.db_path, timeout=10, isolation_level=None)
                self._db.row_factory = sqlite3.Row
                self._db.execute("PRAGMA busy_timeout=10000")
                mode = self._db.execute("PRAGMA journal_mode").fetchone()[0]
                if str(mode).lower() != "wal":
                    self._db.execute("PRAGMA journal_mode=WAL")
                self._db.execute("PRAGMA synchronous=FULL")
                self._db.executescript("""
                CREATE TABLE IF NOT EXISTS sandbox_execution_requests (
                    request_id TEXT NOT NULL,
                    revision INTEGER NOT NULL CHECK(revision > 0),
                    task_id TEXT NOT NULL,
                    scope_digest TEXT NOT NULL CHECK(length(scope_digest)=64),
                    request_digest TEXT NOT NULL CHECK(length(request_digest)=64),
                    request_json TEXT NOT NULL,
                    state TEXT NOT NULL CHECK(state IN
                        ('proposed','awaiting_human_approval','approved','rejected',
                         'executing','completed','blocked')),
                    created_by TEXT NOT NULL,
                    created_at INTEGER NOT NULL CHECK(created_at >= 0),
                    updated_at INTEGER NOT NULL CHECK(updated_at >= created_at),
                    approval_event_id INTEGER,
                    PRIMARY KEY(request_id, revision),
                    CHECK((state IN ('approved','executing','completed') AND approval_event_id IS NOT NULL)
                       OR (state NOT IN ('approved','executing','completed')))
                );
                CREATE TABLE IF NOT EXISTS sandbox_execution_request_events (
                    event_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    request_id TEXT NOT NULL,
                    revision INTEGER NOT NULL,
                    event_type TEXT NOT NULL CHECK(event_type IN
                        ('request_created','approval_linked','state_changed')),
                    actor_id TEXT NOT NULL,
                    payload_json TEXT NOT NULL,
                    occurred_at INTEGER NOT NULL CHECK(occurred_at >= 0),
                    FOREIGN KEY(request_id, revision)
                        REFERENCES sandbox_execution_requests(request_id, revision)
                        ON DELETE RESTRICT
                );
                CREATE INDEX IF NOT EXISTS sandbox_request_task_idx
                    ON sandbox_execution_requests(task_id, request_id, revision);
                CREATE INDEX IF NOT EXISTS sandbox_request_events_idx
                    ON sandbox_execution_request_events(request_id, revision, event_id);
                CREATE TRIGGER IF NOT EXISTS sandbox_request_content_immutable
                    BEFORE UPDATE OF task_id,scope_digest,request_digest,request_json,created_by,created_at
                    ON sandbox_execution_requests
                    BEGIN SELECT RAISE(ABORT, 'sandbox request revision content is immutable'); END;
                CREATE TRIGGER IF NOT EXISTS sandbox_request_state_guard
                    BEFORE UPDATE OF state,approval_event_id ON sandbox_execution_requests
                    WHEN NOT (
                        (OLD.state = 'proposed' AND NEW.state IN ('awaiting_human_approval','blocked'))
                        OR (OLD.state = 'awaiting_human_approval' AND NEW.state IN ('approved','rejected','blocked'))
                        OR (OLD.state = 'approved' AND NEW.state IN ('executing','rejected','blocked'))
                        OR (OLD.state = 'executing' AND NEW.state IN ('completed','blocked'))
                    )
                    OR (
                        NEW.state IN ('approved','executing','completed')
                        AND NOT EXISTS (
                            SELECT 1 FROM approval_events a
                            WHERE a.approval_id=NEW.approval_event_id
                              AND a.task_id=NEW.task_id
                              AND a.stage='sandbox_execution'
                              AND a.scope_digest=NEW.scope_digest
                              AND a.approved=1
                              AND a.approval_id=(
                                  SELECT MAX(latest.approval_id) FROM approval_events latest
                                  WHERE latest.task_id=NEW.task_id
                                    AND latest.stage='sandbox_execution'
                              )
                        )
                    )
                    BEGIN SELECT RAISE(ABORT, 'sandbox request transition requires latest exact human approval'); END;
                CREATE TRIGGER IF NOT EXISTS sandbox_request_revision_no_delete
                    BEFORE DELETE ON sandbox_execution_requests
                    BEGIN SELECT RAISE(ABORT, 'sandbox request revisions cannot be deleted'); END;
                CREATE TRIGGER IF NOT EXISTS sandbox_request_events_no_update
                    BEFORE UPDATE ON sandbox_execution_request_events
                    BEGIN SELECT RAISE(ABORT, 'sandbox request events are append-only'); END;
                CREATE TRIGGER IF NOT EXISTS sandbox_request_events_no_delete
                    BEFORE DELETE ON sandbox_execution_request_events
                    BEGIN SELECT RAISE(ABORT, 'sandbox request events are append-only'); END;
                """ )
        except sqlite3.Error as exc:
            db = getattr(self, "_db", None)
            if db is not None:
                db.close()
            raise SandboxRequestError(
                f"Could not initialize sandbox request store: {type(exc).__name__}"
            ) from exc

    @staticmethod
    def _validate_identity(request_id: str, task_id: str, revision: int,
                           scope_digest: str, actor_id: str, now_epoch: int) -> None:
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

    @staticmethod
    def _request(row) -> SandboxExecutionRequest:
        if row is None:
            raise SandboxRequestError("Sandbox request does not exist.")
        try:
            payload = json.loads(row["request_json"])
        except (TypeError, ValueError) as exc:
            raise SandboxRequestError("Persisted sandbox request JSON is corrupt.") from exc
        return SandboxExecutionRequest(
            request_id=row["request_id"], revision=row["revision"], task_id=row["task_id"],
            scope_digest=row["scope_digest"], request_digest=row["request_digest"],
            request_json=payload, state=row["state"], created_by=row["created_by"],
            created_at=row["created_at"], updated_at=row["updated_at"],
            approval_event_id=row["approval_event_id"],
        )

    def create_revision(self, request_id: str, revision: int, task_id: str,
                        scope_digest: str, request_json: Mapping[str, object],
                        actor_id: str, *, now_epoch: int) -> SandboxExecutionRequest:
        self._validate_identity(request_id, task_id, revision, scope_digest, actor_id, now_epoch)
        encoded, digest = _canonical_json(request_json)
        required = {
            "task_spec_digest", "plan", "source_revision", "image_digest",
            "command", "resource_limits", "writable_paths",
        }
        if not required.issubset(request_json.keys()):
            raise SandboxRequestError("Request must include TaskSpec, plan, source, image, command, limits and writable-path evidence.")
        if request_json["task_spec_digest"] != scope_digest:
            raise SandboxRequestError("TaskSpec digest must match the approved task scope digest.")
        try:
            self._db.execute("BEGIN IMMEDIATE")
            latest = self._db.execute(
                "SELECT MAX(revision) AS revision FROM sandbox_execution_requests WHERE request_id=?",
                (request_id,),
            ).fetchone()["revision"]
            expected = 1 if latest is None else latest + 1
            if revision != expected:
                raise SandboxRequestError("Request revisions must be created sequentially without overwriting history.")
            self._db.execute(
                """INSERT INTO sandbox_execution_requests
                   (request_id,revision,task_id,scope_digest,request_digest,request_json,
                    state,created_by,created_at,updated_at,approval_event_id)
                   VALUES(?,?,?,?,?,?,'proposed',?,?,?,NULL)""",
                (request_id, revision, task_id, scope_digest, digest, encoded,
                 actor_id, now_epoch, now_epoch),
            )
            self._append_event(request_id, revision, "request_created", actor_id,
                               {"request_digest": digest}, now_epoch)
            self._db.execute("COMMIT")
            return self.get(request_id, revision)
        except Exception:
            if self._db.in_transaction:
                self._db.execute("ROLLBACK")
            raise

    def link_human_approval(self, request_id: str, revision: int, approval_event_id: int,
                            actor_id: str, scope_digest: str, *, now_epoch: int
                            ) -> SandboxExecutionRequest:
        if isinstance(approval_event_id, bool) or not isinstance(approval_event_id, int) or approval_event_id < 1:
            raise SandboxRequestError("A positive external approval event ID is required.")
        if not isinstance(actor_id, str) or not actor_id.strip() or len(actor_id) > 100:
            raise SandboxRequestError("A bounded non-empty human actor ID is required.")
        if isinstance(now_epoch, bool) or not isinstance(now_epoch, int) or now_epoch < 0:
            raise SandboxRequestError("Timestamp must be a non-negative integer.")
        try:
            self._db.execute("BEGIN IMMEDIATE")
            row = self._get_row(request_id, revision)
            request = self._request(row)
            if request.state != "awaiting_human_approval" or request.scope_digest != scope_digest:
                raise SandboxRequestError("Only a pending request with the exact approval scope can link an approval.")
            approval = self._db.execute(
                """SELECT approval_id,task_id,stage,actor_id,scope_digest,approved
                   FROM approval_events WHERE approval_id=?""",
                (approval_event_id,),
            ).fetchone()
            if approval is None:
                raise SandboxRequestError("Referenced human approval event does not exist in this database.")
            latest = self._db.execute(
                """SELECT approval_id FROM approval_events
                   WHERE task_id=? AND stage='sandbox_execution'
                   ORDER BY approval_id DESC LIMIT 1""",
                (request.task_id,),
            ).fetchone()
            if (approval["task_id"] != request.task_id
                    or approval["stage"] != "sandbox_execution"
                    or approval["scope_digest"] != request.scope_digest
                    or approval["approved"] != 1
                    or approval["actor_id"] != actor_id
                    or latest is None or latest["approval_id"] != approval_event_id):
                raise SandboxRequestError("Approval must be the latest approved human decision for this task and exact scope.")
            if request.approval_event_id is not None:
                if request.approval_event_id != approval_event_id:
                    raise SandboxRequestError("A different approval event is already linked.")
                self._db.execute("COMMIT")
                return request
            self._db.execute(
                """UPDATE sandbox_execution_requests SET state='approved',
                   approval_event_id=?,updated_at=? WHERE request_id=? AND revision=?""",
                (approval_event_id, now_epoch, request_id, revision),
            )
            self._append_event(request_id, revision, "approval_linked", actor_id,
                               {"approval_event_id": approval_event_id,
                                "scope_digest": scope_digest}, now_epoch)
            self._db.execute("COMMIT")
            return self.get(request_id, revision)
        except Exception:
            if self._db.in_transaction:
                self._db.execute("ROLLBACK")
            raise

    def transition(self, request_id: str, revision: int, expected_state: str,
                   new_state: str, actor_id: str, *, now_epoch: int,
                   reason: str | None = None) -> SandboxExecutionRequest:
        if expected_state not in _STATES or new_state not in _STATES:
            raise SandboxRequestError("Unknown sandbox request state.")
        if new_state not in _TRANSITIONS[expected_state]:
            raise SandboxRequestError("Illegal sandbox request state transition.")
        if new_state == "approved":
            raise SandboxRequestError("Approval state can only be entered by linking a verified human approval event.")
        if not isinstance(actor_id, str) or not actor_id.strip() or len(actor_id) > 100:
            raise SandboxRequestError("A bounded non-empty actor ID is required.")
        if isinstance(now_epoch, bool) or not isinstance(now_epoch, int) or now_epoch < 0:
            raise SandboxRequestError("Timestamp must be a non-negative integer.")
        if reason is not None and (not isinstance(reason, str) or len(reason) > 500):
            raise SandboxRequestError("Transition reason must be at most 500 characters.")
        try:
            self._db.execute("BEGIN IMMEDIATE")
            request = self._request(self._get_row(request_id, revision))
            if request.state != expected_state:
                raise SandboxRequestError("Sandbox request state changed; refresh before retrying.")
            if new_state in {"executing", "completed"}:
                latest = self._db.execute(
                    """SELECT approval_id,scope_digest,approved FROM approval_events
                       WHERE task_id=? AND stage='sandbox_execution'
                       ORDER BY approval_id DESC LIMIT 1""",
                    (request.task_id,),
                ).fetchone()
                if (request.approval_event_id is None or latest is None
                        or latest["approval_id"] != request.approval_event_id
                        or latest["scope_digest"] != request.scope_digest
                        or latest["approved"] != 1):
                    raise SandboxRequestError("The linked approval is no longer the latest approved decision for this exact scope.")
            self._db.execute(
                """UPDATE sandbox_execution_requests SET state=?,updated_at=?
                   WHERE request_id=? AND revision=? AND state=?""",
                (new_state, now_epoch, request_id, revision, expected_state),
            )
            self._append_event(request_id, revision, "state_changed", actor_id,
                               {"from": expected_state, "to": new_state, "reason": reason},
                               now_epoch)
            self._db.execute("COMMIT")
            return self.get(request_id, revision)
        except Exception:
            if self._db.in_transaction:
                self._db.execute("ROLLBACK")
            raise

    def _get_row(self, request_id: str, revision: int):
        if not isinstance(request_id, str) or not _REQUEST_ID.fullmatch(request_id):
            raise SandboxRequestError("Invalid request ID.")
        if isinstance(revision, bool) or not isinstance(revision, int) or revision < 1:
            raise SandboxRequestError("Revision must be a positive integer.")
        return self._db.execute(
            "SELECT * FROM sandbox_execution_requests WHERE request_id=? AND revision=?",
            (request_id, revision),
        ).fetchone()

    def _append_event(self, request_id: str, revision: int, event_type: str,
                      actor_id: str, payload: Mapping[str, object], now_epoch: int) -> None:
        encoded, _ = _canonical_json(payload)
        if len(encoded.encode("utf-8")) > 16_384:
            raise SandboxRequestError("Event payload exceeds 16 KiB.")
        self._db.execute(
            """INSERT INTO sandbox_execution_request_events
               (request_id,revision,event_type,actor_id,payload_json,occurred_at)
               VALUES(?,?,?,?,?,?)""",
            (request_id, revision, event_type, actor_id, encoded, now_epoch),
        )

    def get(self, request_id: str, revision: int | None = None) -> SandboxExecutionRequest | None:
        if not isinstance(request_id, str) or not _REQUEST_ID.fullmatch(request_id):
            raise SandboxRequestError("Invalid request ID.")
        if revision is None:
            row = self._db.execute(
                "SELECT * FROM sandbox_execution_requests WHERE request_id=? ORDER BY revision DESC LIMIT 1",
                (request_id,),
            ).fetchone()
        else:
            row = self._get_row(request_id, revision)
        return self._request(row) if row is not None else None

    def events(self, request_id: str, revision: int) -> tuple[SandboxExecutionRequestEvent, ...]:
        self._get_row(request_id, revision)
        rows = self._db.execute(
            """SELECT * FROM sandbox_execution_request_events
               WHERE request_id=? AND revision=? ORDER BY event_id""",
            (request_id, revision),
        ).fetchall()
        return tuple(SandboxExecutionRequestEvent(
            event_id=row["event_id"], request_id=row["request_id"],
            revision=row["revision"], event_type=row["event_type"],
            actor_id=row["actor_id"], payload=json.loads(row["payload_json"]),
            occurred_at=row["occurred_at"],
        ) for row in rows)

    def close(self) -> None:
        db = getattr(self, "_db", None)
        if db is not None:
            db.close()
            self._db = None

    def __enter__(self) -> "SQLiteSandboxExecutionRequestStore":
        if self._db is None:
            raise SandboxRequestError("Sandbox request store is closed.")
        return self

    def __exit__(self, exc_type, exc, traceback) -> None:
        self.close()
