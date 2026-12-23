"""Durable remediation-cycle snapshots and approval-gated idempotent queue dispatch.

The store is an append-only SQLite journal. Queue dispatch uses deterministic
remediation task IDs and verifies an existing queue row after an ambiguous or
duplicate enqueue, so retries cannot silently change task scope. Dispatch only
creates pending queue work; it never claims or executes it.
"""
from __future__ import annotations

from dataclasses import asdict
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import sqlite3

from .approvals import ApprovalStage, scope_fingerprint
from .remediation_cycle import (
    CycleStatus, RemediationCycle, RemediationError, RemediationRequest,
    _validate_cycle, authorize_remediation_request,
)
from .task_contract import TaskSpec
from .task_queue import _encode_spec


class RemediationStoreError(RuntimeError):
    """Raised when durable remediation evidence is invalid or unavailable."""


def _cycle_payload(cycle: RemediationCycle) -> str:
    _validate_cycle(cycle)
    value = {
        "parent_task_id": cycle.parent_task_id,
        "max_attempts": cycle.max_attempts,
        "status": cycle.status.value,
        "latest_audit_passed": cycle.latest_audit_passed,
        "attempts": [asdict(item) for item in cycle.attempts],
    }
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def _require_forward_transition(previous: RemediationCycle, current: RemediationCycle) -> None:
    """Reject snapshot rewrites, attempt-history edits, and terminal-state rollback."""
    _validate_cycle(previous)
    _validate_cycle(current)
    if (previous.parent_task_id != current.parent_task_id
            or previous.max_attempts != current.max_attempts):
        raise RemediationStoreError("Remediation cycle identity and attempt limit are immutable.")
    if previous == current:
        return
    if previous.status in {CycleStatus.PASSED, CycleStatus.EXHAUSTED}:
        raise RemediationStoreError("A terminal remediation cycle cannot be reopened or changed.")
    old_count, new_count = len(previous.attempts), len(current.attempts)
    if new_count == old_count:
        if current.attempts != previous.attempts:
            raise RemediationStoreError("Persisted remediation attempts are immutable.")
        if current.status not in {CycleStatus.PASSED, CycleStatus.EXHAUSTED}:
            raise RemediationStoreError("A cycle without a new attempt may only become terminal.")
        return
    if new_count != old_count + 1:
        raise RemediationStoreError("A remediation cycle may append exactly one attempt per transition.")
    if (current.status != CycleStatus.NEEDS_AUTHORIZATION
            or current.latest_audit_passed is not False
            or current.attempts[:-1] != previous.attempts):
        raise RemediationStoreError("A new remediation attempt must extend the exact prior history.")


def _decode_cycle(payload: str) -> RemediationCycle:
    try:
        value = json.loads(payload)
        if not isinstance(value, dict) or set(value) != {
            "parent_task_id", "max_attempts", "status",
            "latest_audit_passed", "attempts",
        }:
            raise ValueError("unexpected cycle snapshot fields")
        attempts = value["attempts"]
        if not isinstance(attempts, list):
            raise ValueError("attempts must be a list")
        cycle = RemediationCycle(
            parent_task_id=value["parent_task_id"],
            max_attempts=value["max_attempts"],
            attempts=tuple(
                RemediationRequest(
                    remediation_id=item["remediation_id"],
                    parent_task_id=item["parent_task_id"],
                    attempt=item["attempt"],
                    max_attempts=item["max_attempts"],
                    project=item["project"],
                    task=item["task"],
                    allowed_paths=tuple(item["allowed_paths"]),
                    finding_codes=tuple(item["finding_codes"]),
                    prompt=item["prompt"],
                )
                for item in attempts
            ),
            status=CycleStatus(value["status"]),
            latest_audit_passed=value["latest_audit_passed"],
        )
        _validate_cycle(cycle)
        return cycle
    except (KeyError, TypeError, ValueError, RemediationError) as exc:
        raise RemediationStoreError("Stored remediation snapshot failed validation.") from exc


class SQLiteRemediationStore:
    """Append-only cycle history and dispatch receipts in an explicit SQLite DB."""

    def __init__(self, database: str | Path):
        if not isinstance(database, (str, Path)) or not str(database).strip():
            raise RemediationStoreError("An explicit remediation database path is required.")
        self.database = str(database)
        try:
            self._connection = sqlite3.connect(self.database, timeout=10)
            self._connection.row_factory = sqlite3.Row
            self._connection.execute("PRAGMA busy_timeout=10000")
            self._connection.execute("PRAGMA journal_mode=WAL")
            self._connection.executescript(
                """
                CREATE TABLE IF NOT EXISTS remediation_cycle_events (
                    event_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    parent_task_id TEXT NOT NULL,
                    revision INTEGER NOT NULL CHECK(revision > 0),
                    payload_json TEXT NOT NULL,
                    payload_sha256 TEXT NOT NULL CHECK(length(payload_sha256)=64),
                    occurred_at TEXT NOT NULL,
                    UNIQUE(parent_task_id, revision)
                );
                CREATE INDEX IF NOT EXISTS remediation_cycle_latest_idx
                    ON remediation_cycle_events(parent_task_id, revision DESC);
                CREATE TABLE IF NOT EXISTS remediation_dispatch_events (
                    remediation_id TEXT PRIMARY KEY,
                    parent_task_id TEXT NOT NULL,
                    attempt INTEGER NOT NULL CHECK(attempt > 0),
                    task_digest TEXT NOT NULL CHECK(length(task_digest)=64),
                    approval_id INTEGER NOT NULL CHECK(approval_id > 0),
                    dispatched_at TEXT NOT NULL
                );
                CREATE TRIGGER IF NOT EXISTS remediation_cycle_events_no_update
                BEFORE UPDATE ON remediation_cycle_events
                BEGIN SELECT RAISE(ABORT, 'remediation journal is append-only'); END;
                CREATE TRIGGER IF NOT EXISTS remediation_cycle_events_no_delete
                BEFORE DELETE ON remediation_cycle_events
                BEGIN SELECT RAISE(ABORT, 'remediation journal is append-only'); END;
                CREATE TRIGGER IF NOT EXISTS remediation_dispatch_events_no_update
                BEFORE UPDATE ON remediation_dispatch_events
                BEGIN SELECT RAISE(ABORT, 'remediation dispatch journal is append-only'); END;
                CREATE TRIGGER IF NOT EXISTS remediation_dispatch_events_no_delete
                BEFORE DELETE ON remediation_dispatch_events
                BEGIN SELECT RAISE(ABORT, 'remediation dispatch journal is append-only'); END;
                """
            )
        except (sqlite3.Error, OSError) as exc:
            raise RemediationStoreError(
                f"Could not initialize remediation store: {type(exc).__name__}"
            ) from exc

    def save_cycle(
        self, cycle: RemediationCycle, *, expected_revision: int = 0,
        now: datetime | None = None,
    ) -> int:
        """Append a cycle snapshot with compare-and-swap revision protection."""
        payload = _cycle_payload(cycle)
        if (not isinstance(expected_revision, int) or isinstance(expected_revision, bool)
                or expected_revision < 0):
            raise RemediationStoreError("expected_revision must be a non-negative integer.")
        moment = now or datetime.now(timezone.utc)
        if not isinstance(moment, datetime) or moment.tzinfo is None:
            raise RemediationStoreError("Remediation timestamps must be timezone-aware.")
        stamp = moment.astimezone(timezone.utc).isoformat()
        digest = hashlib.sha256(payload.encode("utf-8")).hexdigest()
        try:
            self._connection.execute("BEGIN IMMEDIATE")
            row = self._connection.execute(
                "SELECT revision,payload_json FROM remediation_cycle_events "
                "WHERE parent_task_id=? ORDER BY revision DESC LIMIT 1",
                (cycle.parent_task_id,),
            ).fetchone()
            current = row["revision"] if row else 0
            # A caller may lose the response after COMMIT. Replaying the exact
            # same immutable snapshot is idempotent even with the old expected
            # revision; a different stale payload still loses the CAS check.
            if row and row["payload_json"] == payload:
                self._connection.rollback()
                return current
            if current != expected_revision:
                raise RemediationStoreError("Remediation cycle revision changed; reload before saving.")
            if row is not None:
                _require_forward_transition(_decode_cycle(row["payload_json"]), cycle)
            revision = current + 1
            self._connection.execute(
                """INSERT INTO remediation_cycle_events(
                       parent_task_id,revision,payload_json,payload_sha256,occurred_at
                   ) VALUES(?,?,?,?,?)""",
                (cycle.parent_task_id, revision, payload, digest, stamp),
            )
            self._connection.commit()
            return revision
        except RemediationStoreError:
            self._connection.rollback()
            raise
        except sqlite3.Error as exc:
            self._connection.rollback()
            raise RemediationStoreError(
                f"Could not persist remediation cycle: {type(exc).__name__}"
            ) from exc

    def load_cycle(self, parent_task_id: str) -> tuple[RemediationCycle, int] | None:
        try:
            row = self._connection.execute(
                """SELECT revision,payload_json,payload_sha256
                   FROM remediation_cycle_events WHERE parent_task_id=?
                   ORDER BY revision DESC LIMIT 1""",
                (parent_task_id,),
            ).fetchone()
            if row is None:
                return None
            actual = hashlib.sha256(row["payload_json"].encode("utf-8")).hexdigest()
            if actual != row["payload_sha256"]:
                raise RemediationStoreError("Stored remediation snapshot digest mismatch.")
            return _decode_cycle(row["payload_json"]), row["revision"]
        except sqlite3.Error as exc:
            raise RemediationStoreError(
                f"Could not load remediation cycle: {type(exc).__name__}"
            ) from exc

    @staticmethod
    def _main_database_path(connection: sqlite3.Connection) -> str:
        rows = connection.execute("PRAGMA database_list").fetchall()
        main = next((row["file"] for row in rows if row["name"] == "main"), "")
        if not main:
            raise RemediationStoreError("Dispatch requires a shared file-backed SQLite database.")
        return str(Path(main).resolve())

    def dispatch_approved_request(
        self, parent_task_id: str, remediation_id: str,
        approval_store, queue_store, *, now: datetime | None = None,
    ):
        """Atomically authorize and enqueue against one shared SQLite database.

        BEGIN IMMEDIATE serializes cycle writes, approval decisions, and queue
        mutations across independent connections to this same database file.
        Queue task, queue event, and dispatch receipt commit or roll back together.
        """
        approval_connection = getattr(approval_store, "_connection", None)
        queue_connection = getattr(queue_store, "_connection", None)
        if not isinstance(approval_connection, sqlite3.Connection) or not isinstance(queue_connection, sqlite3.Connection):
            raise RemediationStoreError("Native SQLite approval and queue adapters are required.")
        try:
            expected_db = self._main_database_path(self._connection)
            if (self._main_database_path(approval_connection) != expected_db
                    or self._main_database_path(queue_connection) != expected_db):
                raise RemediationStoreError("Cycle, approval, and queue stores must share one SQLite database file.")
        except sqlite3.Error as exc:
            raise RemediationStoreError("Could not verify the shared dispatch database.") from exc

        get = getattr(queue_store, "get", None)
        if not callable(get):
            raise RemediationStoreError("A durable queue reader is required.")
        timestamp = now or datetime.now(timezone.utc)
        if not isinstance(timestamp, datetime) or timestamp.tzinfo is None:
            raise RemediationStoreError("Dispatch timestamp must be timezone-aware.")
        stamp = timestamp.astimezone(timezone.utc).isoformat()

        try:
            self._connection.execute("BEGIN IMMEDIATE")

            existing_receipt = self._connection.execute(
                "SELECT * FROM remediation_dispatch_events WHERE remediation_id=?",
                (remediation_id,),
            ).fetchone()
            cycle_row = self._connection.execute(
                """SELECT revision,payload_json,payload_sha256
                   FROM remediation_cycle_events WHERE parent_task_id=?
                   ORDER BY revision DESC LIMIT 1""",
                (parent_task_id,),
            ).fetchone()
            if cycle_row is None:
                raise RemediationStoreError("Unknown remediation cycle.")
            actual = hashlib.sha256(cycle_row["payload_json"].encode("utf-8")).hexdigest()
            if actual != cycle_row["payload_sha256"]:
                raise RemediationStoreError("Stored remediation snapshot digest mismatch.")
            cycle = _decode_cycle(cycle_row["payload_json"])

            if existing_receipt is not None:
                request = next(
                    (item for item in cycle.attempts if item.remediation_id == remediation_id),
                    None,
                )
                if (request is None or existing_receipt["parent_task_id"] != parent_task_id
                        or existing_receipt["attempt"] != request.attempt):
                    raise RemediationStoreError("Existing dispatch receipt conflicts with this cycle.")
                spec = TaskSpec(
                    task=request.prompt, project=request.project,
                    allowed_paths=request.allowed_paths,
                )
                digest = scope_fingerprint(spec)
                if existing_receipt["task_digest"] != digest:
                    raise RemediationStoreError("Existing dispatch receipt has a different task scope.")
                queued = get(remediation_id)
                if queued is None or queued.spec != spec:
                    raise RemediationStoreError("Dispatched queue task is missing or has changed scope.")
                self._connection.commit()
                return queued

            try:
                request = authorize_remediation_request(cycle, remediation_id)
            except RemediationError as exc:
                raise RemediationStoreError("No matching pending remediation request.") from exc

            spec = TaskSpec(
                task=request.prompt, project=request.project,
                allowed_paths=request.allowed_paths,
            )
            digest = scope_fingerprint(spec)

            approval_row = self._connection.execute(
                """SELECT * FROM approval_events
                   WHERE task_id=? AND stage=?
                   ORDER BY approval_id DESC LIMIT 1""",
                (request.remediation_id, ApprovalStage.IMPLEMENTATION.value),
            ).fetchone()
            if (approval_row is None or not bool(approval_row["approved"])
                    or approval_row["scope_digest"] != digest):
                raise RemediationStoreError("Latest exact-scope human implementation approval is required.")
            approval = approval_store._record(approval_row)
            if not isinstance(approval.approval_id, int) or approval.approval_id < 1:
                raise RemediationStoreError("Approval ledger returned an invalid approval receipt.")

            # A pre-existing task without a receipt can only be reconciled when
            # its complete immutable scope matches the currently approved request.
            queued = get(remediation_id)
            if queued is not None:
                if queued.spec != spec:
                    raise RemediationStoreError("Existing queue task has changed remediation scope.")
            else:
                self._connection.execute(
                    """INSERT INTO queued_tasks(
                           task_id,spec_json,status,created_at,updated_at,
                           worker_id,lease_until,attempts
                       ) VALUES(?,?,'pending',?,?,NULL,NULL,0)""",
                    (remediation_id, _encode_spec(spec), stamp, stamp),
                )
                self._connection.execute(
                    """INSERT INTO queue_events(
                           task_id,event_type,actor_id,occurred_at,previous_status,
                           new_status,attempt,reason
                       ) VALUES(?,'enqueued','system',?,NULL,'pending',0,NULL)""",
                    (remediation_id, stamp),
                )

            self._connection.execute(
                """INSERT INTO remediation_dispatch_events(
                       remediation_id,parent_task_id,attempt,task_digest,
                       approval_id,dispatched_at
                   ) VALUES(?,?,?,?,?,?)""",
                (remediation_id, parent_task_id, request.attempt, digest,
                 approval.approval_id, stamp),
            )
            self._connection.commit()
            queued = get(remediation_id)
            if queued is None or queued.spec != spec:
                # The row was committed atomically with the receipt; a failed
                # read is reported, and a caller retry will reconcile by receipt.
                raise RemediationStoreError("Committed queue task could not be read back.")
            return queued
        except RemediationStoreError:
            if self._connection.in_transaction:
                self._connection.rollback()
            raise
        except (sqlite3.Error, AttributeError, TypeError, ValueError) as exc:
            if self._connection.in_transaction:
                self._connection.rollback()
            raise RemediationStoreError(
                f"Could not atomically dispatch remediation request: {type(exc).__name__}"
            ) from exc

    def dispatch_receipt(self, remediation_id: str):
        try:
            row = self._connection.execute(
                "SELECT * FROM remediation_dispatch_events WHERE remediation_id=?",
                (remediation_id,),
            ).fetchone()
            return dict(row) if row else None
        except sqlite3.Error as exc:
            raise RemediationStoreError("Could not read remediation dispatch receipt.") from exc

    def close(self) -> None:
        self._connection.close()

    def __enter__(self) -> "SQLiteRemediationStore":
        return self

    def __exit__(self, exc_type, exc, traceback) -> None:
        self.close()
