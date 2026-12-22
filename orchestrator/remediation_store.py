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

    def dispatch_approved_request(
        self, parent_task_id: str, remediation_id: str,
        approval_store, queue_store, *, now: datetime | None = None,
    ):
        """Require exact implementation approval, then idempotently enqueue one child.

        The deterministic remediation ID is the queue idempotency key. If the
        enqueue succeeded but the caller lost its response, a retry verifies
        the existing row's complete TaskSpec before recording its receipt.
        """
        loaded = self.load_cycle(parent_task_id)
        if loaded is None:
            raise RemediationStoreError("Unknown remediation cycle.")
        cycle, _revision = loaded
        try:
            request = authorize_remediation_request(cycle, remediation_id)
        except RemediationError as exc:
            raise RemediationStoreError("No matching pending remediation request.") from exc

        spec = TaskSpec(
            task=request.prompt,
            project=request.project,
            allowed_paths=request.allowed_paths,
        )
        digest = scope_fingerprint(spec)
        require = getattr(approval_store, "require_approved", None)
        enqueue = getattr(queue_store, "enqueue", None)
        get = getattr(queue_store, "get", None)
        if not callable(require) or not callable(enqueue) or not callable(get):
            raise RemediationStoreError("Approval and durable queue adapters are required.")
        # Approval is checked immediately before the only queue mutation.
        try:
            approval = require(
                request.remediation_id, ApprovalStage.IMPLEMENTATION, digest,
            )
        except Exception as exc:
            raise RemediationStoreError("Exact human implementation approval is required.") from exc
        if not isinstance(getattr(approval, "approval_id", None), int) or approval.approval_id < 1:
            raise RemediationStoreError("Approval adapter returned an invalid approval receipt.")

        timestamp = now or datetime.now(timezone.utc)
        if not isinstance(timestamp, datetime) or timestamp.tzinfo is None:
            raise RemediationStoreError("Dispatch timestamp must be timezone-aware.")
        stamp = timestamp.astimezone(timezone.utc).isoformat()
        try:
            existing_receipt = self._connection.execute(
                "SELECT * FROM remediation_dispatch_events WHERE remediation_id=?",
                (request.remediation_id,),
            ).fetchone()
            if existing_receipt:
                if (existing_receipt["parent_task_id"] != parent_task_id
                        or existing_receipt["attempt"] != request.attempt
                        or existing_receipt["task_digest"] != digest):
                    raise RemediationStoreError("Existing dispatch receipt conflicts with this request.")
                queued = get(request.remediation_id)
                if queued is None or queued.spec != spec:
                    raise RemediationStoreError("Dispatched queue task is missing or has changed scope.")
                return queued

            try:
                queued = enqueue(request.remediation_id, {
                    "task": spec.task, "project": spec.project,
                    "allowed_paths": list(spec.allowed_paths),
                }, now=timestamp)
            except Exception:
                # The first enqueue may have committed even if its response was
                # lost. Treat only an exact existing row as idempotent success.
                queued = get(request.remediation_id)
                if queued is None or queued.spec != spec:
                    raise
            if getattr(queued, "spec", None) != spec:
                raise RemediationStoreError("Queue adapter returned a different task scope.")

            with self._connection:
                self._connection.execute(
                    """INSERT INTO remediation_dispatch_events(
                           remediation_id,parent_task_id,attempt,task_digest,
                           approval_id,dispatched_at
                       ) VALUES(?,?,?,?,?,?)""",
                    (request.remediation_id, parent_task_id, request.attempt,
                     digest, approval.approval_id, stamp),
                )
            return queued
        except RemediationStoreError:
            raise
        except sqlite3.IntegrityError:
            # A concurrent dispatcher may have recorded the same receipt.
            receipt = self._connection.execute(
                "SELECT * FROM remediation_dispatch_events WHERE remediation_id=?",
                (request.remediation_id,),
            ).fetchone()
            queued = get(request.remediation_id)
            if (receipt is None or queued is None or queued.spec != spec
                    or receipt["task_digest"] != digest):
                raise RemediationStoreError("Concurrent remediation dispatch conflicted.")
            return queued
        except Exception as exc:
            raise RemediationStoreError(
                f"Could not dispatch remediation request: {type(exc).__name__}"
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
