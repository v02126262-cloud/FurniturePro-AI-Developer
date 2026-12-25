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
    record_remediation_result,
)
from .task_contract import TaskContractError, TaskSpec, parse_task
from .task_queue import QueueError, SQLiteTaskQueue, _decode, _encode_spec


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


def remediation_task_spec(request: RemediationRequest) -> TaskSpec:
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


def _request_to_dict(item: RemediationRequest) -> dict[str, object]:
    return {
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


def _request_from_dict(item: object) -> RemediationRequest:
    if not isinstance(item, dict) or set(item) != {
        "remediation_id", "parent_task_id", "attempt", "max_attempts",
        "project", "task", "allowed_paths", "finding_codes", "prompt",
    }:
        raise ValueError("invalid remediation attempt shape")
    if not isinstance(item["allowed_paths"], list) or not isinstance(item["finding_codes"], list):
        raise ValueError("invalid remediation attempt collections")
    return RemediationRequest(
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


def _cycle_to_dict(cycle: RemediationCycle) -> dict[str, object]:
    try:
        _validate_cycle(cycle)
    except RemediationError as exc:
        raise RemediationStoreError("Remediation cycle failed structural validation.") from exc
    return {
        "parent_task_id": cycle.parent_task_id,
        "max_attempts": cycle.max_attempts,
        "attempts": [_request_to_dict(item) for item in cycle.attempts],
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
        attempts = [_request_from_dict(item) for item in data["attempts"]]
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
            self._connection.execute("PRAGMA foreign_keys = ON")
            self._connection.execute("PRAGMA journal_mode = WAL")
            self._connection.executescript(
                """
                CREATE TABLE IF NOT EXISTS remediation_cycles (
                    parent_task_id TEXT PRIMARY KEY,
                    cycle_json TEXT NOT NULL,
                    revision INTEGER NOT NULL CHECK(revision >= 1),
                    updated_at TEXT NOT NULL
                );
                CREATE TRIGGER IF NOT EXISTS remediation_cycles_revision_guard
                BEFORE UPDATE ON remediation_cycles
                WHEN NEW.parent_task_id != OLD.parent_task_id
                     OR NEW.revision != OLD.revision + 1
                BEGIN SELECT RAISE(ABORT, 'remediation cycle revision must advance exactly once'); END;
                CREATE TRIGGER IF NOT EXISTS remediation_cycles_no_delete
                BEFORE DELETE ON remediation_cycles
                BEGIN SELECT RAISE(ABORT, 'remediation cycle snapshots cannot be deleted'); END;
                CREATE TABLE IF NOT EXISTS remediation_cycle_events (
                    event_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    parent_task_id TEXT NOT NULL,
                    event_type TEXT NOT NULL CHECK(event_type IN
                        ('created','audit_recorded','attempt_authorized')),
                    actor_id TEXT NOT NULL,
                    occurred_at TEXT NOT NULL,
                    revision INTEGER NOT NULL CHECK(revision >= 1),
                    idempotency_key TEXT NOT NULL UNIQUE,
                    payload_json TEXT NOT NULL,
                    UNIQUE(parent_task_id,revision),
                    FOREIGN KEY(parent_task_id) REFERENCES remediation_cycles(parent_task_id) ON DELETE RESTRICT
                );
                CREATE TRIGGER IF NOT EXISTS remediation_cycle_event_snapshot_guard
                BEFORE INSERT ON remediation_cycle_events
                WHEN NOT EXISTS (
                    SELECT 1 FROM remediation_cycles
                    WHERE parent_task_id=NEW.parent_task_id
                      AND revision=NEW.revision AND cycle_json=NEW.payload_json
                )
                BEGIN SELECT RAISE(ABORT, 'remediation event must match its cycle snapshot'); END;
                CREATE INDEX IF NOT EXISTS remediation_cycle_events_parent_idx
                    ON remediation_cycle_events(parent_task_id,event_id);
                CREATE TABLE IF NOT EXISTS remediation_attempt_index (
                    remediation_id TEXT PRIMARY KEY,
                    parent_task_id TEXT NOT NULL,
                    attempt INTEGER NOT NULL CHECK(attempt >= 1),
                    request_json TEXT NOT NULL,
                    request_digest TEXT NOT NULL,
                    FOREIGN KEY(parent_task_id) REFERENCES remediation_cycles(parent_task_id) ON DELETE RESTRICT
                );
                CREATE TRIGGER IF NOT EXISTS remediation_attempt_index_no_update
                BEFORE UPDATE ON remediation_attempt_index
                BEGIN SELECT RAISE(ABORT, 'remediation attempt index is immutable'); END;
                CREATE TRIGGER IF NOT EXISTS remediation_attempt_index_no_delete
                BEFORE DELETE ON remediation_attempt_index
                BEGIN SELECT RAISE(ABORT, 'remediation attempt index is immutable'); END;
                CREATE TABLE IF NOT EXISTS remediation_dispatches (
                    remediation_id TEXT PRIMARY KEY,
                    parent_task_id TEXT NOT NULL,
                    attempt INTEGER NOT NULL CHECK(attempt >= 1),
                    task_digest TEXT NOT NULL,
                    approval_id INTEGER NOT NULL,
                    queued_at TEXT NOT NULL,
                    FOREIGN KEY(parent_task_id) REFERENCES remediation_cycles(parent_task_id) ON DELETE RESTRICT,
                    FOREIGN KEY(remediation_id) REFERENCES remediation_attempt_index(remediation_id) ON DELETE RESTRICT
                );
                CREATE TABLE IF NOT EXISTS remediation_dispatch_events (
                    event_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    remediation_id TEXT NOT NULL,
                    parent_task_id TEXT NOT NULL,
                    actor_id TEXT NOT NULL,
                    occurred_at TEXT NOT NULL,
                    task_digest TEXT NOT NULL,
                    approval_id INTEGER NOT NULL,
                    idempotency_key TEXT NOT NULL UNIQUE,
                    FOREIGN KEY(remediation_id) REFERENCES remediation_dispatches(remediation_id) ON DELETE RESTRICT,
                    FOREIGN KEY(parent_task_id) REFERENCES remediation_cycles(parent_task_id) ON DELETE RESTRICT
                );
                CREATE TRIGGER IF NOT EXISTS remediation_dispatch_event_receipt_guard
                BEFORE INSERT ON remediation_dispatch_events
                WHEN NOT EXISTS (
                    SELECT 1 FROM remediation_dispatches
                    WHERE remediation_id=NEW.remediation_id
                      AND parent_task_id=NEW.parent_task_id
                      AND task_digest=NEW.task_digest
                      AND approval_id=NEW.approval_id
                )
                BEGIN SELECT RAISE(ABORT, 'dispatch event must match immutable dispatch receipt'); END;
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
    def _insert_attempt_index(connection, request: RemediationRequest) -> None:
        payload = _canonical_json(_request_to_dict(request))
        digest = hashlib.sha256(payload.encode("utf-8")).hexdigest()
        try:
            connection.execute(
                """INSERT INTO remediation_attempt_index(
                       remediation_id,parent_task_id,attempt,request_json,request_digest
                   ) VALUES(?,?,?,?,?)""",
                (request.remediation_id, request.parent_task_id, request.attempt, payload, digest),
            )
        except sqlite3.IntegrityError as exc:
            raise RemediationStoreError("A remediation attempt ID already exists in the immutable index.") from exc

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
            for request in cycle.attempts:
                self._insert_attempt_index(self._connection, request)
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
        handoff=None, now: datetime | None = None,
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
                "SELECT cycle_json,revision FROM remediation_cycles WHERE parent_task_id=?",
                (cycle.parent_task_id,),
            ).fetchone()
            if current is None or int(current["revision"]) != expected_revision:
                raise RemediationStoreError("Remediation cycle revision changed; reload before retrying.")
            previous_cycle = _cycle_from_json(current["cycle_json"])
            if previous_cycle.status in {CycleStatus.PASSED, CycleStatus.EXHAUSTED}:
                raise RemediationStoreError("A terminal remediation cycle cannot be changed.")
            if event_type == "attempt_authorized":
                if cycle != previous_cycle:
                    raise RemediationStoreError("Authorization events cannot alter remediation cycle state.")
                request = authorize_remediation_request(
                    previous_cycle, previous_cycle.attempts[-1].remediation_id,
                )
                approval = self._connection.execute(
                    """SELECT scope_digest,approved FROM approval_events
                       WHERE task_id=? AND stage='intake'
                       ORDER BY approval_id DESC LIMIT 1""",
                    (request.remediation_id,),
                ).fetchone()
                if (approval is None or approval["approved"] != 1
                        or approval["scope_digest"] != scope_fingerprint(remediation_task_spec(request))):
                    raise RemediationStoreError("Latest exact-scope human approval is required before authorization is recorded.")
            else:
                if handoff is None:
                    raise RemediationStoreError("A fresh audit handoff is required to record an audit result.")
                original = previous_cycle.attempts[0]
                try:
                    expected_cycle = record_remediation_result(
                        previous_cycle,
                        spec=TaskSpec(original.task, original.project, original.allowed_paths),
                        handoff=handoff,
                    )
                except RemediationError as exc:
                    raise RemediationStoreError("Fresh audit handoff failed remediation validation.") from exc
                if cycle != expected_cycle:
                    raise RemediationStoreError("Remediation cycle state does not match the supplied fresh audit handoff.")
            if (len(cycle.attempts) < len(previous_cycle.attempts)
                    or cycle.attempts[:len(previous_cycle.attempts)] != previous_cycle.attempts):
                raise RemediationStoreError("Persisted remediation attempts are immutable and append-only.")
            for request in cycle.attempts[len(previous_cycle.attempts):]:
                self._insert_attempt_index(self._connection, request)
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
            connection.execute("PRAGMA foreign_keys = ON")
            connection.execute("BEGIN IMMEDIATE")
            attempt_row = connection.execute(
                """SELECT parent_task_id,attempt,request_json,request_digest
                   FROM remediation_attempt_index WHERE remediation_id=?""",
                (remediation_id,),
            ).fetchone()
            if attempt_row is None:
                raise RemediationStoreError("Remediation attempt is not present in the immutable attempt index.")
            cycle_row = connection.execute(
                "SELECT cycle_json FROM remediation_cycles WHERE parent_task_id=?",
                (attempt_row["parent_task_id"],),
            ).fetchone()
            if cycle_row is None:
                raise RemediationStoreError("Indexed remediation attempt has no parent cycle.")
            cycle = _cycle_from_json(cycle_row["cycle_json"])
            matches = tuple(item for item in cycle.attempts if item.remediation_id == remediation_id)
            if len(matches) != 1 or _canonical_json(_request_to_dict(matches[0])) != attempt_row["request_json"]:
                raise RemediationStoreError("Indexed remediation request conflicts with its parent cycle.")
            request = matches[0]
            request_payload = _canonical_json(_request_to_dict(request))
            request_digest = hashlib.sha256(request_payload.encode("utf-8")).hexdigest()
            if (attempt_row["request_json"] != request_payload
                    or attempt_row["request_digest"] != request_digest):
                raise RemediationStoreError("Immutable remediation attempt index failed its digest check.")
            spec = remediation_task_spec(request)
            spec_json = _encode_spec(spec)
            task_digest = hashlib.sha256(spec_json.encode("utf-8")).hexdigest()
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
                digest = hashlib.sha256(_encode_spec(task.spec).encode("utf-8")).hexdigest()
                receipt_events = connection.execute(
                    "SELECT * FROM remediation_dispatch_events WHERE remediation_id=?",
                    (remediation_id,),
                ).fetchall()
                if (dispatch["parent_task_id"] != request.parent_task_id
                        or dispatch["attempt"] != request.attempt
                        or dispatch["task_digest"] != digest
                        or digest != task_digest
                        or len(receipt_events) != 1
                        or receipt_events[0]["parent_task_id"] != request.parent_task_id
                        or receipt_events[0]["task_digest"] != task_digest
                        or receipt_events[0]["approval_id"] != dispatch["approval_id"]
                        or receipt_events[0]["idempotency_key"] != f"dispatch:{remediation_id}"):
                    raise RemediationStoreError("Queued remediation task or dispatch journal differs from its immutable receipt.")
                connection.commit()
                return task

            # Only the current outstanding request may be dispatched for the first time.
            try:
                authorize_remediation_request(cycle, remediation_id)
            except RemediationError as exc:
                raise RemediationStoreError("Only the current pending remediation attempt may be dispatched.") from exc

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
