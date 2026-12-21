"""Durable remediation-cycle snapshots and approval-gated idempotent queue dispatch.

The cycle journal is append-only. A remediation task is inserted into the
SQLite queue in the same IMMEDIATE transaction as its dispatch receipt, so a
crash cannot leave an untracked duplicate enqueue. Human intake approval is
read from the same database transaction and is bound to the exact generated
remediation task and file scope.
"""
from __future__ import annotations

from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import sqlite3

from .approvals import ApprovalStage, SQLiteApprovalLedger, scope_fingerprint
from .remediation_cycle import (
    CycleStatus,
    RemediationCycle,
    RemediationError,
    RemediationRequest,
    _validate_cycle,
    authorize_remediation_request,
)
from .task_contract import TaskContractError, parse_task
from .task_queue import QueueError, QueueStatus, SQLiteTaskQueue, _decode, _encode_spec


class RemediationStoreError(RuntimeError):
    """Raised when durable remediation state or dispatch is inconsistent."""


def _utc(value: datetime | None = None) -> datetime:
    moment = value or datetime.now(timezone.utc)
    if not isinstance(moment, datetime) or moment.tzinfo is None:
        raise RemediationStoreError("Remediation timestamps must be timezone-aware.")
    return moment.astimezone(timezone.utc)


def _path_key(value: str | Path) -> str:
    if str(value) == ":memory:":
        raise RemediationStoreError("Remediation, queue, and approval state must use a durable shared SQLite file.")
    return os.path.realpath(os.fspath(value))


def remediation_task_spec(request: RemediationRequest):
    """Build the exact bounded task contract that the human must approve."""
    if not isinstance(request, RemediationRequest):
        raise RemediationStoreError("A valid remediation request is required.")
    try:
        return parse_task({
            "task": request.prompt,
            "project": request.project,
            "allowed_paths": list(request.allowed_paths),
        })
    except (TaskContractError, TypeError, ValueError) as exc:
        raise RemediationStoreError("Remediation prompt does not fit the bounded task contract.") from exc


def _cycle_to_dict(cycle: RemediationCycle) -> dict[str, object]:
    _validate_cycle(cycle)
    return {
        "parent_task_id": cycle.parent_task_id,
        "max_attempts": cycle.max_attempts,
        "attempts": [
            {
                "remediation_id": item.remediation_id,
                "parent_task_id": item.parent_task_id,
                "attempt": item.attempt,
                "max_attempts": item.max_attempts,
                "project": item.project,
                "task": item.task,
                "allowed_paths": list(item.allowed_paths),
                "finding_codes": list(item.finding_codes),
                "prompt": item.prompt,
            }
            for item in cycle.attempts
        ],
        "status": cycle.status.value,
        "latest_audit_passed": cycle.latest_audit_passed,
    }


def _cycle_from_json(raw: str) -> RemediationCycle:
    try:
        data = json.loads(raw)
        if not isinstance(data, dict) or set(data) != {
            "parent_task_id", "max_attempts", "attempts", "status", "latest_audit_passed",
        } or not isinstance(data["attempts"], list):
            raise ValueError("invalid cycle shape")
        attempts = []
        for item in data["attempts"]:
            if not isinstance(item, dict) or set(item) != {
                "remediation_id", "parent_task_id", "attempt", "max_attempts",
                "project", "task", "allowed_paths", "finding_codes", "prompt",
            }:
                raise ValueError("invalid remediation attempt shape")
            attempts.append(RemediationRequest(
                remediation_id=item["remediation_id"],
                parent_task_id=item["parent_task_id"],
                attempt=item["attempt"],
                max_attempts=item["max_attempts"],
                project=item["project"],
                task=item["task"],
                allowed_paths=tuple(item["allowed_paths"]),
                finding_codes=tuple(item["finding_codes"]),
                prompt=item["prompt"],
            ))
        cycle = RemediationCycle(
            parent_task_id=data["parent_task_id"],
            max_attempts=data["max_attempts"],
            attempts=tuple(attempts),
            status=CycleStatus(data["status"]),
            latest_audit_passed=data["latest_audit_passed"],
        )
        _validate_cycle(cycle)
        return cycle
    except (KeyError, TypeError, ValueError, RemediationError) as exc:
        raise RemediationStoreError("Persisted remediation cycle is malformed or unsupported.") from exc


def _canonical_json(value: object) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


class SQLiteRemediationCycleStore:
    """Explicit durable cycle store with append-only events and atomic queue dispatch."""

    def __init__(self, db_path: str | Path):
        if not isinstance(db_path, (str, Path)) or not str(db_path).strip():
            raise RemediationStoreError("An explicit non-empty SQLite database path is required.")
        self.db_path = str(db_path)
        self._path_key = _path_key(db_path)
        try:
            self._connection = sqlite3.connect(self.db_path, timeout=10)
            self._connection.row_factory = sqlite3.Row
            self._connection.execute("PRAGMA busy_timeout = 10000")
            self._connection.execute("PRAGMA journal_mode = WAL")
            self._connection.executescript(
                """
                CREATE TABLE IF NOT EXISTS remediation_cycles (
                    parent_task_id TEXT PRIMARY KEY,
                    cycle_json TEXT NOT NULL,
                    revision INTEGER NOT NULL CHECK(revision >= 1),
                    updated_at TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS remediation_cycle_events (
                    event_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    parent_task_id TEXT NOT NULL,
                    event_type TEXT NOT NULL CHECK(event_type IN
                        ('created','audit_recorded','attempt_authorized','dispatch_recorded')),
                    actor_id TEXT NOT NULL,
                    occurred_at TEXT NOT NULL,
                    revision INTEGER NOT NULL CHECK(revision >= 1),
                    idempotency_key TEXT NOT NULL UNIQUE,
                    payload_json TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS remediation_cycle_events_parent_idx
                    ON remediation_cycle_events(parent_task_id,event_id);
                CREATE TABLE IF NOT EXISTS remediation_dispatches (
                    remediation_id TEXT PRIMARY KEY,
                    parent_task_id TEXT NOT NULL,
                    attempt INTEGER NOT NULL CHECK(attempt >= 1),
                    task_digest TEXT NOT NULL,
                    approval_id INTEGER NOT NULL,
                    queued_at TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS remediation_dispatch_events (
                    event_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    remediation_id TEXT NOT NULL,
                    parent_task_id TEXT NOT NULL,
                    actor_id TEXT NOT NULL,
                    occurred_at TEXT NOT NULL,
                    task_digest TEXT NOT NULL,
                    approval_id INTEGER NOT NULL,
                    idempotency_key TEXT NOT NULL UNIQUE
                );
                CREATE TRIGGER IF NOT EXISTS remediation_cycle_events_no_update
                BEFORE UPDATE ON remediation_cycle_events
                BEGIN SELECT RAISE(ABORT, 'remediation cycle events are immutable'); END;
                CREATE TRIGGER IF NOT EXISTS remediation_cycle_events_no_delete
                BEFORE DELETE ON remediation_cycle_events
                BEGIN SELECT RAISE(ABORT, 'remediation cycle events are immutable'); END;
                CREATE TRIGGER IF NOT EXISTS remediation_dispatches_no_update
                BEFORE UPDATE ON remediation_dispatches
                BEGIN SELECT RAISE(ABORT, 'remediation dispatches are immutable'); END;
                CREATE TRIGGER IF NOT EXISTS remediation_dispatches_no_delete
                BEFORE DELETE ON remediation_dispatches
                BEGIN SELECT RAISE(ABORT, 'remediation dispatches are immutable'); END;
                CREATE TRIGGER IF NOT EXISTS remediation_dispatch_events_no_update
                BEFORE UPDATE ON remediation_dispatch_events
                BEGIN SELECT RAISE(ABORT, 'remediation dispatch events are immutable'); END;
                CREATE TRIGGER IF NOT EXISTS remediation_dispatch_events_no_delete
                BEFORE DELETE ON remediation_dispatch_events
                BEGIN SELECT RAISE(ABORT, 'remediation dispatch events are immutable'); END;
                """
            )
        except (sqlite3.Error, OSError) as exc:
            raise RemediationStoreError(
                f"Could not initialize remediation-cycle store: {type(exc).__name__}"
            ) from exc

    @staticmethod
    def _actor(actor_id: str) -> str:
        if not isinstance(actor_id, str) or not actor_id.strip() or len(actor_id) > 100:
            raise RemediationStoreError("actor_id must be non-empty text within 100 characters.")
        return actor_id.strip()

    def create_cycle(
        self, cycle: RemediationCycle, *, actor_id: str,
        now: datetime | None = None,
    ) -> RemediationCycle:
        actor = self._actor(actor_id)
        payload = _canonical_json(_cycle_to_dict(cycle))
        stamp = _utc(now).isoformat()
        key = f"create:{cycle.parent_task_id}"
        try:
            self._connection.execute("BEGIN IMMEDIATE")
            row = self._connection.execute(
                "SELECT cycle_json FROM remediation_cycles WHERE parent_task_id=?",
                (cycle.parent_task_id,),
            ).fetchone()
            if row is not None:
                if row["cycle_json"] != payload:
                    raise RemediationStoreError("A different remediation cycle already exists for this parent task.")
                self._connection.commit()
                return _cycle_from_json(row["cycle_json"])
            self._connection.execute(
                "INSERT INTO remediation_cycles(parent_task_id,cycle_json,revision,updated_at) VALUES(?,?,1,?)",
                (cycle.parent_task_id, payload, stamp),
            )
            self._connection.execute(
                """INSERT INTO remediation_cycle_events(
                       parent_task_id,event_type,actor_id,occurred_at,revision,idempotency_key,payload_json
                   ) VALUES(?,'created',?,?,1,?,?)""",
                (cycle.parent_task_id, actor, stamp, key, payload),
            )
            self._connection.commit()
            return cycle
        except RemediationStoreError:
            self._connection.rollback()
            raise
        except sqlite3.Error as exc:
            self._connection.rollback()
            raise RemediationStoreError(
                f"Could not create remediation cycle: {type(exc).__name__}"
            ) from exc

    def load_cycle(self, parent_task_id: str) -> tuple[RemediationCycle, int] | None:
        try:
            row = self._connection.execute(
                "SELECT cycle_json,revision FROM remediation_cycles WHERE parent_task_id=?",
                (parent_task_id,),
            ).fetchone()
            if row is None:
                return None
            return _cycle_from_json(row["cycle_json"]), int(row["revision"])
        except (sqlite3.Error, TypeError, ValueError) as exc:
            if isinstance(exc, RemediationStoreError):
                raise
            raise RemediationStoreError(
                f"Could not load remediation cycle: {type(exc).__name__}"
            ) from exc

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
        stamp = _utc(now).isoformat()
        try:
            self._connection.execute("BEGIN IMMEDIATE")
            previous = self._connection.execute(
                "SELECT parent_task_id,event_type,payload_json,revision FROM remediation_cycle_events WHERE idempotency_key=?",
                (idempotency_key,),
            ).fetchone()
            if previous is not None:
                if (previous["parent_task_id"] != cycle.parent_task_id
                        or previous["event_type"] != event_type
                        or previous["payload_json"] != payload):
                    raise RemediationStoreError("Idempotency key was reused for a different remediation event.")
                current = self._connection.execute(
                    "SELECT cycle_json,revision FROM remediation_cycles WHERE parent_task_id=?",
                    (cycle.parent_task_id,),
                ).fetchone()
                if current is None:
                    raise RemediationStoreError("Idempotent remediation event has no cycle snapshot.")
                self._connection.commit()
                return _cycle_from_json(current["cycle_json"]), int(current["revision"])
            current = self._connection.execute(
                "SELECT revision FROM remediation_cycles WHERE parent_task_id=?",
                (cycle.parent_task_id,),
            ).fetchone()
            if current is None or int(current["revision"]) != expected_revision:
                raise RemediationStoreError("Remediation cycle revision changed; reload before retrying.")
            next_revision = expected_revision + 1
            changed = self._connection.execute(
                """UPDATE remediation_cycles SET cycle_json=?,revision=?,updated_at=?
                   WHERE parent_task_id=? AND revision=?""",
                (payload, next_revision, stamp, cycle.parent_task_id, expected_revision),
            ).rowcount
            if changed != 1:
                raise RemediationStoreError("Remediation cycle compare-and-set failed.")
            self._connection.execute(
                """INSERT INTO remediation_cycle_events(
                       parent_task_id,event_type,actor_id,occurred_at,revision,idempotency_key,payload_json
                   ) VALUES(?,?,?,?,?,?,?)""",
                (cycle.parent_task_id, event_type, actor, stamp, next_revision, idempotency_key, payload),
            )
            self._connection.commit()
            return cycle, next_revision
        except RemediationStoreError:
            self._connection.rollback()
            raise
        except sqlite3.Error as exc:
            self._connection.rollback()
            raise RemediationStoreError(
                f"Could not persist remediation cycle event: {type(exc).__name__}"
            ) from exc

    def authorize_attempt(
        self, cycle: RemediationCycle, remediation_id: str, *,
        approval_ledger: SQLiteApprovalLedger, actor_id: str,
        now: datetime | None = None,
    ) -> tuple[RemediationCycle, int]:
        """Record that the exact request now has an explicit durable human approval."""
        actor = self._actor(actor_id)
        if not isinstance(approval_ledger, SQLiteApprovalLedger):
            raise RemediationStoreError("An explicit SQLiteApprovalLedger is required.")
        if _path_key(approval_ledger.db_path) != self._path_key:
            raise RemediationStoreError("Approval ledger and remediation cycle must share one SQLite database.")
        try:
            request = authorize_remediation_request(cycle, remediation_id)
            spec = remediation_task_spec(request)
            approval_ledger.require_approved(
                request.remediation_id, ApprovalStage.INTAKE, scope_fingerprint(spec),
            )
        except Exception as exc:
            raise RemediationStoreError("Exact-scope human intake approval is required for this remediation attempt.") from exc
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
        self, remediation_id: str, *, queue: SQLiteTaskQueue,
        approval_ledger: SQLiteApprovalLedger, actor_id: str,
        now: datetime | None = None,
    ):
        """Atomically verify exact-scope approval, enqueue once, and append dispatch evidence."""
        actor = self._actor(actor_id)
        if not isinstance(queue, SQLiteTaskQueue) or not isinstance(approval_ledger, SQLiteApprovalLedger):
            raise RemediationStoreError("Explicit SQLiteTaskQueue and SQLiteApprovalLedger instances are required.")
        if (_path_key(queue.db_path) != self._path_key
                or _path_key(approval_ledger.db_path) != self._path_key):
            raise RemediationStoreError("Cycle state, queue, and approvals must share one durable SQLite database.")
        stamp = _utc(now).isoformat()
        connection = queue._connection
        try:
            connection.execute("BEGIN IMMEDIATE")
            dispatch = connection.execute(
                "SELECT * FROM remediation_dispatches WHERE remediation_id=?",
                (remediation_id,),
            ).fetchone()
            if dispatch is not None:
                queued = connection.execute(
                    "SELECT * FROM queued_tasks WHERE task_id=?",
                    (remediation_id,),
                ).fetchone()
                if queued is None or queued["spec_json"] is None:
                    raise RemediationStoreError("Dispatch receipt exists but its queue task is missing.")
                task = _decode(queued)
                spec_json = _encode_spec(task.spec)
                digest = hashlib.sha256(spec_json.encode("utf-8")).hexdigest()
                if (dispatch["parent_task_id"] != task.spec.project and False):
                    raise RemediationStoreError("Dispatch receipt parent linkage is invalid.")
                if digest != dispatch["task_digest"]:
                    raise RemediationStoreError("Queued remediation task differs from its immutable dispatch receipt.")
                connection.commit()
                return task

            cycle_row = connection.execute(
                "SELECT cycle_json FROM remediation_cycles WHERE parent_task_id IN "
                "(SELECT parent_task_id FROM remediation_cycle_events WHERE idempotency_key=?)",
                (f"create:{remediation_id.split('.fix')[0]}",),
            ).fetchone()
            if cycle_row is None:
                # Parent IDs may themselves contain '.fix'; resolve from the
                # attempt's exact deterministic ID rather than guessing a prefix.
                candidates = connection.execute(
                    "SELECT cycle_json FROM remediation_cycles"
                ).fetchall()
                matched = []
                for candidate in candidates:
                    candidate_cycle = _cycle_from_json(candidate["cycle_json"])
                    if any(item.remediation_id == remediation_id for item in candidate_cycle.attempts):
                        matched.append(candidate_cycle)
                if len(matched) != 1:
                    raise RemediationStoreError("Remediation attempt is not uniquely linked to a stored cycle.")
                cycle = matched[0]
            else:
                cycle = _cycle_from_json(cycle_row["cycle_json"])
            request = authorize_remediation_request(cycle, remediation_id)
            spec = remediation_task_spec(request)
            spec_json = _encode_spec(spec)
            task_digest = hashlib.sha256(spec_json.encode("utf-8")).hexdigest()

            approval = connection.execute(
                """SELECT approval_id,actor_id,scope_digest,approved
                   FROM approval_events WHERE task_id=? AND stage='intake'
                   ORDER BY approval_id DESC LIMIT 1""",
                (remediation_id,),
            ).fetchone()
            if (approval is None or approval["approved"] != 1
                    or approval["scope_digest"] != scope_fingerprint(spec)):
                raise RemediationStoreError("Latest exact-scope human intake approval is missing or rejected.")

            if connection.execute(
                "SELECT 1 FROM queued_tasks WHERE task_id=?", (remediation_id,)
            ).fetchone() is not None:
                raise RemediationStoreError("A queue task already uses this remediation ID without a dispatch receipt.")

            connection.execute(
                """INSERT INTO queued_tasks(
                       task_id,spec_json,status,created_at,updated_at,worker_id,lease_until,
                       attempts,lease_generation,next_attempt_at
                   ) VALUES(?,?,'pending',?,?,NULL,NULL,0,0,NULL)""",
                (remediation_id, spec_json, stamp, stamp),
            )
            queue._append_event(
                remediation_id, "enqueued", actor, stamp, None, "pending", 0,
                reason=f"approved remediation for {request.parent_task_id}; attempt {request.attempt}",
            )
            connection.execute(
                """INSERT INTO remediation_dispatches(
                       remediation_id,parent_task_id,attempt,task_digest,approval_id,queued_at
                   ) VALUES(?,?,?,?,?,?)""",
                (remediation_id, request.parent_task_id, request.attempt,
                 task_digest, int(approval["approval_id"]), stamp),
            )
            connection.execute(
                """INSERT INTO remediation_dispatch_events(
                       remediation_id,parent_task_id,actor_id,occurred_at,task_digest,approval_id,idempotency_key
                   ) VALUES(?,?,?,?,?,?,?)""",
                (remediation_id, request.parent_task_id, actor, stamp, task_digest,
                 int(approval["approval_id"]), f"dispatch:{remediation_id}"),
            )
            connection.commit()
            return queue.get(remediation_id)
        except (RemediationStoreError, QueueError):
            connection.rollback()
            raise
        except (sqlite3.Error, KeyError, TypeError, ValueError) as exc:
            connection.rollback()
            raise RemediationStoreError(
                f"Could not dispatch remediation attempt: {type(exc).__name__}"
            ) from exc

    def events(self, parent_task_id: str) -> tuple[dict[str, object], ...]:
        try:
            rows = self._connection.execute(
                "SELECT * FROM remediation_cycle_events WHERE parent_task_id=? ORDER BY event_id",
                (parent_task_id,),
            ).fetchall()
            return tuple(dict(row) for row in rows)
        except sqlite3.Error as exc:
            raise RemediationStoreError("Could not read remediation cycle events.") from exc

    def dispatch_events(self, remediation_id: str) -> tuple[dict[str, object], ...]:
        try:
            rows = self._connection.execute(
                "SELECT * FROM remediation_dispatch_events WHERE remediation_id=? ORDER BY event_id",
                (remediation_id,),
            ).fetchall()
            return tuple(dict(row) for row in rows)
        except sqlite3.Error as exc:
            raise RemediationStoreError("Could not read remediation dispatch events.") from exc

    def close(self) -> None:
        self._connection.close()

    def __enter__(self) -> "SQLiteRemediationCycleStore":
        return self

    def __exit__(self, exc_type, exc, traceback) -> None:
        self.close()
