"""Persistent, lease-based task queue backed by SQLite.

The queue is safe for multiple workers sharing one durable database file.
It validates task metadata before enqueueing and never executes task content.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from enum import Enum
from pathlib import Path
import json
import re
import sqlite3
import threading

from .task_contract import TaskSpec, parse_task

_TASK_ID = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")
MAX_WORKER_ID_CHARS = 100


class QueueError(RuntimeError):
    """Raised when a queue operation violates ownership or state rules."""


class QueueStatus(str, Enum):
    PENDING = "pending"
    CLAIMED = "claimed"
    COMPLETED = "completed"
    BLOCKED = "blocked"


@dataclass(frozen=True)
class LeaseClaim:
    """Immutable fencing identity for one specific queue claim."""
    task_id: str
    worker_id: str
    lease_generation: int
    lease_until: str

    def __post_init__(self):
        if not isinstance(self.task_id, str) or not self.task_id.strip():
            raise ValueError("Lease claim task_id is required.")
        if not isinstance(self.worker_id, str) or not self.worker_id.strip():
            raise ValueError("Lease claim worker_id is required.")
        if not isinstance(self.lease_generation, int) or isinstance(self.lease_generation, bool) or self.lease_generation < 1:
            raise ValueError("Lease claim generation must be a positive integer.")
        if not isinstance(self.lease_until, str) or not self.lease_until.strip():
            raise ValueError("Lease claim expiry is required.")
        try:
            expiry = datetime.fromisoformat(self.lease_until)
        except ValueError as exc:
            raise ValueError("Lease claim expiry must be an ISO-8601 timestamp.") from exc
        if expiry.tzinfo is None:
            raise ValueError("Lease claim expiry must be timezone-aware.")


@dataclass(frozen=True)
class ExecutionOwnershipSnapshot:
    """One read-snapshot view of the task row and its worker registration."""
    task_exists: bool
    task_status: str | None
    task_worker_id: str | None
    task_lease_generation: int | None
    task_lease_until: str | None
    worker_exists: bool
    worker_generation: int | None
    worker_state: str | None
    worker_last_seen_at: str | None


@dataclass(frozen=True)
class QueueEvent:
    event_id: int
    task_id: str
    event_type: str
    actor_id: str
    occurred_at: str
    previous_status: str | None
    new_status: str
    attempt: int
    reason: str | None
    lease_generation: int = 0


@dataclass(frozen=True)
class QueuedTask:
    task_id: str
    spec: TaskSpec
    status: QueueStatus
    created_at: str
    updated_at: str
    worker_id: str | None
    lease_until: str | None
    attempts: int
    lease_generation: int = 0
    next_attempt_at: str | None = None


def _utc(value: datetime | None = None) -> datetime:
    moment = value or datetime.now(timezone.utc)
    if not isinstance(moment, datetime) or moment.tzinfo is None:
        raise ValueError("Queue timestamps must be timezone-aware.")
    return moment.astimezone(timezone.utc)


def _encode_spec(spec: TaskSpec) -> str:
    return json.dumps(
        {"task": spec.task, "project": spec.project, "allowed_paths": list(spec.allowed_paths), "required_capabilities": list(spec.required_capabilities), "required_roles": list(spec.required_roles), "priority": spec.priority},
        ensure_ascii=False, sort_keys=True, separators=(",", ":"),
    )


def _decode(row: sqlite3.Row) -> QueuedTask:
    data = json.loads(row["spec_json"])
    spec = parse_task(data)
    return QueuedTask(
        task_id=row["task_id"], spec=spec, status=QueueStatus(row["status"]),
        created_at=row["created_at"], updated_at=row["updated_at"],
        worker_id=row["worker_id"], lease_until=row["lease_until"],
        attempts=row["attempts"], lease_generation=row["lease_generation"],
        next_attempt_at=row["next_attempt_at"],
    )


class LeaseHeartbeat:
    """Background lease renewer using its own SQLite connection/thread."""

    def __init__(
        self, db_path: str, task_id: str | LeaseClaim, worker_id: str | None = None,
        lease_seconds: int = 900, interval_seconds: float | None = None,
        worker_registration=None, worker_stale_after_seconds: int | None = None,
    ):
        if not isinstance(lease_seconds, int) or isinstance(lease_seconds, bool) or not 30 <= lease_seconds <= 86_400:
            raise QueueError("lease_seconds must be between 30 and 86400.")
        interval = interval_seconds if interval_seconds is not None else lease_seconds / 3
        if not isinstance(interval, (int, float)) or isinstance(interval, bool) or interval <= 0 or interval >= lease_seconds:
            raise QueueError("heartbeat interval must be positive and shorter than the lease.")
        self.db_path = db_path
        self.claim = task_id if isinstance(task_id, LeaseClaim) else None
        if self.claim is not None:
            if worker_id is not None:
                raise QueueError("Do not supply worker_id separately with a LeaseClaim.")
            self.task_id = self.claim.task_id
            self.worker_id = self.claim.worker_id
        else:
            if not isinstance(task_id, str) or not isinstance(worker_id, str) or not worker_id.strip():
                raise QueueError("Legacy heartbeat requires task_id and worker_id.")
            self.task_id = task_id
            self.worker_id = worker_id
        self.lease_seconds = lease_seconds
        self.worker_registration = worker_registration
        self.worker_stale_after_seconds = worker_stale_after_seconds
        if worker_registration is not None and (self.claim is None
                or getattr(worker_registration, "worker_id", None) != self.worker_id
                or not isinstance(getattr(worker_registration, "generation", None), int)
                or isinstance(getattr(worker_registration, "generation", None), bool)
                or not isinstance(worker_stale_after_seconds, int)
                or isinstance(worker_stale_after_seconds, bool)
                or not 15 <= worker_stale_after_seconds <= 86_400):
            raise QueueError("A valid worker registration is required for generation-fenced lease heartbeats.")
        self.interval_seconds = float(interval)
        self._stop = threading.Event()
        self._ready = threading.Event()
        self._lost = threading.Event()
        self._error: QueueError | None = None
        self._thread: threading.Thread | None = None

    def start(self) -> "LeaseHeartbeat":
        if self._thread is not None:
            raise QueueError("Lease heartbeat has already been started.")
        self._thread = threading.Thread(target=self._run, name="task-lease-heartbeat", daemon=True)
        self._thread.start()
        if not self._ready.wait(timeout=5.0):
            self._stop.set()
            self._lost.set()
            self._error = QueueError("Lease heartbeat did not initialize in time.")
            self._thread.join(timeout=5.0)
        self.require_live()
        return self

    def _run(self) -> None:
        queue = None
        try:
            queue = SQLiteTaskQueue(self.db_path)
            self._ready.set()
            while not self._stop.wait(self.interval_seconds):
                try:
                    if self.claim is not None:
                        self.claim = queue.renew_claim(
                            self.claim, lease_seconds=self.lease_seconds,
                            worker_registration=self.worker_registration,
                            worker_stale_after_seconds=self.worker_stale_after_seconds,
                        )
                    else:
                        queue.renew_lease(
                            self.task_id, self.worker_id, lease_seconds=self.lease_seconds
                        )
                except QueueError as exc:
                    self._error = exc
                    self._lost.set()
                    return
        except Exception as exc:
            self._error = QueueError(f"Lease heartbeat failed: {type(exc).__name__}")
            self._lost.set()
            self._ready.set()
        finally:
            if queue is not None:
                try:
                    queue.close()
                except Exception as exc:
                    # A lost cleanup must not be mistaken for a healthy lease.
                    if self._error is None:
                        self._error = QueueError(
                            f"Lease heartbeat cleanup failed: {type(exc).__name__}"
                        )
                    self._lost.set()

    def require_live(self) -> None:
        if self._lost.is_set():
            raise QueueError("The task lease heartbeat failed; this worker must stop.") from self._error

    def stop(self) -> None:
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=max(5.0, self.interval_seconds + 1.0))
            if self._thread.is_alive():
                self._lost.set()
                self._error = QueueError("Lease heartbeat thread did not stop cleanly.")
        self.require_live()

    def __enter__(self) -> "LeaseHeartbeat":
        return self.start()

    def __exit__(self, exc_type, exc, traceback) -> None:
        try:
            self.stop()
        except QueueError:
            # Preserve the provider/application exception already in flight.
            # When the body succeeded, surface heartbeat failure to the caller.
            if exc_type is None:
                raise


class SQLiteTaskQueue:
    """Transactional queue with expiring worker leases and immutable task payloads."""

    def __init__(self, db_path: str | Path):
        if not isinstance(db_path, (str, Path)) or not str(db_path).strip():
            raise QueueError("An explicit non-empty queue database path is required.")
        self.db_path = str(db_path)
        try:
            self._connection = sqlite3.connect(self.db_path, timeout=10)
            self._connection.row_factory = sqlite3.Row
            self._connection.execute("PRAGMA busy_timeout = 10000")
            self._connection.execute("PRAGMA journal_mode = WAL")
            self._connection.execute(
                """
                CREATE TABLE IF NOT EXISTS queued_tasks (
                    task_id TEXT PRIMARY KEY,
                    spec_json TEXT NOT NULL,
                    status TEXT NOT NULL CHECK(status IN ('pending','claimed','completed','blocked')),
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL,
                    worker_id TEXT,
                    lease_until TEXT,
                    attempts INTEGER NOT NULL DEFAULT 0 CHECK(attempts >= 0)
                )
                """
            )
            task_columns = {row["name"] for row in self._connection.execute("PRAGMA table_info(queued_tasks)")}
            if "lease_generation" not in task_columns:
                self._connection.execute("ALTER TABLE queued_tasks ADD COLUMN lease_generation INTEGER NOT NULL DEFAULT 0 CHECK(lease_generation >= 0)")
            if "next_attempt_at" not in task_columns:
                self._connection.execute("ALTER TABLE queued_tasks ADD COLUMN next_attempt_at TEXT")
            self._connection.execute(
                "CREATE INDEX IF NOT EXISTS queued_tasks_status_idx ON queued_tasks(status, created_at)"
            )
            self._connection.execute(
                """
                CREATE TABLE IF NOT EXISTS queue_events (
                    event_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    task_id TEXT NOT NULL,
                    event_type TEXT NOT NULL CHECK(event_type IN
                        ('enqueued','claimed','reclaimed','lease_renewed','completed','blocked','requeued','retry_scheduled')),
                    actor_id TEXT NOT NULL,
                    occurred_at TEXT NOT NULL,
                    previous_status TEXT,
                    new_status TEXT NOT NULL,
                    attempt INTEGER NOT NULL CHECK(attempt >= 0),
                    reason TEXT
                )
                """
            )
            schema_row = self._connection.execute(
                "SELECT sql FROM sqlite_master WHERE type='table' AND name='queue_events'"
            ).fetchone()
            if schema_row and "'retry_scheduled'" not in schema_row["sql"]:
                old_event_columns = {
                    row["name"] for row in self._connection.execute("PRAGMA table_info(queue_events)")
                }
                self._connection.execute("BEGIN IMMEDIATE")
                self._connection.execute("DROP TRIGGER IF EXISTS queue_events_no_update")
                self._connection.execute("DROP TRIGGER IF EXISTS queue_events_no_delete")
                self._connection.execute("DROP INDEX IF EXISTS queue_events_task_idx")
                self._connection.execute("ALTER TABLE queue_events RENAME TO queue_events_legacy")
                self._connection.execute(
                    """
                    CREATE TABLE queue_events (
                        event_id INTEGER PRIMARY KEY AUTOINCREMENT,
                        task_id TEXT NOT NULL,
                        event_type TEXT NOT NULL CHECK(event_type IN
                            ('enqueued','claimed','reclaimed','lease_renewed','completed','blocked','requeued','retry_scheduled')),
                        actor_id TEXT NOT NULL,
                        occurred_at TEXT NOT NULL,
                        previous_status TEXT,
                        new_status TEXT NOT NULL,
                        attempt INTEGER NOT NULL CHECK(attempt >= 0),
                        reason TEXT,
                        lease_generation INTEGER NOT NULL DEFAULT 0 CHECK(lease_generation >= 0)
                    )
                    """
                )
                preserved = ("event_id", "task_id", "event_type", "actor_id", "occurred_at",
                             "previous_status", "new_status", "attempt")
                target_columns = list(preserved) + ["reason", "lease_generation"]
                expressions = [name for name in preserved]
                expressions += ["reason" if "reason" in old_event_columns else "NULL",
                                "lease_generation" if "lease_generation" in old_event_columns else "0"]
                self._connection.execute(
                    "INSERT INTO queue_events(" + ",".join(target_columns) + ") SELECT "
                    + ",".join(expressions) + " FROM queue_events_legacy"
                )
                self._connection.execute("DROP TABLE queue_events_legacy")
                self._connection.commit()
            event_columns = {
                row["name"] for row in self._connection.execute("PRAGMA table_info(queue_events)")
            }
            if "reason" not in event_columns:
                self._connection.execute("ALTER TABLE queue_events ADD COLUMN reason TEXT")
            if "lease_generation" not in event_columns:
                self._connection.execute("ALTER TABLE queue_events ADD COLUMN lease_generation INTEGER NOT NULL DEFAULT 0 CHECK(lease_generation >= 0)")
            self._connection.execute(
                "CREATE INDEX IF NOT EXISTS queue_events_task_idx ON queue_events(task_id, event_id)"
            )
            self._connection.executescript(
                """
                CREATE TRIGGER IF NOT EXISTS queue_events_no_update
                BEFORE UPDATE ON queue_events
                BEGIN
                    SELECT RAISE(ABORT, 'queue event journal is append-only');
                END;
                CREATE TRIGGER IF NOT EXISTS queue_events_no_delete
                BEFORE DELETE ON queue_events
                BEGIN
                    SELECT RAISE(ABORT, 'queue event journal is append-only');
                END;
                """
            )
        except (sqlite3.Error, OSError) as exc:
            raise QueueError(f"Could not initialize task queue: {type(exc).__name__}") from exc

    def _append_event(
        self, task_id: str, event_type: str, actor_id: str, occurred_at: str,
        previous_status: str | None, new_status: str, attempt: int,
        reason: str | None = None,
    ) -> None:
        """Append a lifecycle fact with the task's current fencing generation."""
        current = self._connection.execute(
            "SELECT lease_generation FROM queued_tasks WHERE task_id=?", (task_id,)
        ).fetchone()
        generation = current["lease_generation"] if current else 0
        self._connection.execute(
            """INSERT INTO queue_events(
                task_id,event_type,actor_id,occurred_at,previous_status,new_status,attempt,reason,lease_generation
            ) VALUES(?,?,?,?,?,?,?,?,?)""",
            (task_id, event_type, actor_id, occurred_at, previous_status, new_status, attempt, reason, generation),
        )

    def events_for(self, task_id: str) -> tuple[QueueEvent, ...]:
        """Return the immutable lifecycle journal in append order."""
        try:
            rows = self._connection.execute(
                "SELECT * FROM queue_events WHERE task_id=? ORDER BY event_id", (task_id,)
            ).fetchall()
            return tuple(QueueEvent(
                event_id=row["event_id"], task_id=row["task_id"],
                event_type=row["event_type"], actor_id=row["actor_id"],
                occurred_at=row["occurred_at"], previous_status=row["previous_status"],
                new_status=row["new_status"], attempt=row["attempt"], reason=row["reason"],
                lease_generation=row["lease_generation"],
            ) for row in rows)
        except sqlite3.Error as exc:
            raise QueueError(f"Could not read queue event journal: {type(exc).__name__}") from exc

    def enqueue(self, task_id: str, data: dict, *, now: datetime | None = None) -> QueuedTask:
        """Validate and enqueue a new task. Duplicate IDs are rejected, never overwritten."""
        if not isinstance(task_id, str) or not _TASK_ID.fullmatch(task_id):
            raise QueueError("task_id must be 1-64 safe ASCII letters, digits, dots, underscores, or hyphens.")
        try:
            spec = parse_task(data)
        except (TypeError, ValueError) as exc:
            raise QueueError(f"Invalid task contract: {exc}") from exc
        timestamp = _utc(now).isoformat()
        try:
            with self._connection:
                self._connection.execute(
                    "INSERT INTO queued_tasks(task_id,spec_json,status,created_at,updated_at,worker_id,lease_until,attempts) VALUES(?,?, 'pending',?,?,NULL,NULL,0)",
                    (task_id, _encode_spec(spec), timestamp, timestamp),
                )
                self._append_event(task_id, "enqueued", "system", timestamp, None, "pending", 0)
            return self.get(task_id)
        except sqlite3.IntegrityError as exc:
            raise QueueError("A task with this ID already exists.") from exc
        except sqlite3.Error as exc:
            raise QueueError(f"Could not enqueue task: {type(exc).__name__}") from exc

    def get(self, task_id: str) -> QueuedTask | None:
        try:
            row = self._connection.execute(
                "SELECT * FROM queued_tasks WHERE task_id=?", (task_id,)
            ).fetchone()
            return _decode(row) if row else None
        except (sqlite3.Error, ValueError, KeyError, TypeError) as exc:
            raise QueueError(f"Could not read queued task: {type(exc).__name__}") from exc

    def claim_next(
        self, worker_id: str, *, lease_seconds: int = 900,
        now: datetime | None = None,
        capabilities: tuple[str, ...] | frozenset[str] | list[str] | set[str] = (),
        roles: tuple[str, ...] | frozenset[str] | list[str] | set[str] = (),
        worker_registration=None, worker_stale_after_seconds: int | None = None,
    ) -> QueuedTask | None:
        """Atomically claim oldest pending or expired task eligible for this worker."""
        if not isinstance(worker_id, str) or not worker_id.strip() or len(worker_id) > MAX_WORKER_ID_CHARS:
            raise QueueError("worker_id must be non-empty text within the length limit.")
        if not isinstance(lease_seconds, int) or isinstance(lease_seconds, bool) or not 30 <= lease_seconds <= 86_400:
            raise QueueError("lease_seconds must be between 30 and 86400.")
        moment = _utc(now)
        stamp = moment.isoformat()
        lease = (moment + timedelta(seconds=lease_seconds)).isoformat()
        try:
            self._connection.execute("BEGIN IMMEDIATE")
            if worker_registration is not None:
                registered_id = getattr(worker_registration, "worker_id", None)
                generation = getattr(worker_registration, "generation", None)
                if (registered_id != worker_id or not isinstance(generation, int)
                        or isinstance(generation, bool) or generation < 1
                        or not isinstance(worker_stale_after_seconds, int)
                        or isinstance(worker_stale_after_seconds, bool)
                        or not 15 <= worker_stale_after_seconds <= 86_400):
                    raise QueueError("A valid worker registration and stale timeout are required for fenced claiming.")
                presence = self._connection.execute(
                    "SELECT generation,state,last_seen_at FROM worker_presence WHERE worker_id=?",
                    (worker_id,),
                ).fetchone()
                # Queue `now` may be a deterministic test/replay timestamp; process
                # presence freshness must use the actual wall clock independently.
                presence_now = datetime.now(timezone.utc)
                cutoff = (presence_now - timedelta(seconds=worker_stale_after_seconds)).isoformat()
                if (presence is None or presence["state"] != "active"
                        or presence["generation"] != generation
                        or presence["last_seen_at"] <= cutoff):
                    raise QueueError("Worker Fleet registration was superseded or stale; task claim refused.")
            if (isinstance(capabilities, (str, bytes)) or isinstance(roles, (str, bytes))
                    or not isinstance(capabilities, (tuple, list, set, frozenset))
                    or not isinstance(roles, (tuple, list, set, frozenset))):
                raise QueueError("Worker capabilities and roles must be label collections.")
            worker_caps, worker_roles = set(capabilities), set(roles)
            if any(not isinstance(x, str) for x in worker_caps | worker_roles):
                raise QueueError("Worker capability labels must be text.")
            candidates = self._connection.execute(
                """SELECT * FROM queued_tasks
                   WHERE (status='pending' AND (next_attempt_at IS NULL OR
                          (julianday(next_attempt_at) IS NOT NULL AND julianday(next_attempt_at) <= julianday(?))))
                      OR (status='claimed' AND (lease_until IS NULL OR julianday(lease_until) IS NULL OR lease_until <= ?))
                   ORDER BY created_at, task_id""", (stamp, stamp),
            ).fetchall()
            # Higher-priority work is claimed first; FIFO and task ID make ties
            # deterministic. Legacy rows without priority default to zero.
            candidates.sort(
                key=lambda candidate: (
                    -_decode(candidate).spec.priority,
                    candidate["created_at"],
                    candidate["task_id"],
                )
            )
            row = None
            for candidate in candidates:
                spec = _decode(candidate).spec
                if set(spec.required_capabilities).issubset(worker_caps) and set(spec.required_roles).issubset(worker_roles):
                    row = candidate
                    break
            if row is None:
                self._connection.commit()
                return None
            self._connection.execute(
                """
                UPDATE queued_tasks
                SET status='claimed', worker_id=?, lease_until=?, updated_at=?, attempts=attempts+1,
                    lease_generation=lease_generation+1, next_attempt_at=NULL
                WHERE task_id=? AND lease_generation < 9223372036854775807
                """, (worker_id, lease, stamp, row["task_id"]),
            )
            if self._connection.execute("SELECT changes()").fetchone()[0] != 1:
                raise QueueError("Lease generation reached the SQLite integer limit; refusing to wrap.")
            was_expired_claim = row["status"] == QueueStatus.CLAIMED.value
            self._append_event(
                row["task_id"], "reclaimed" if was_expired_claim else "claimed",
                worker_id, stamp, row["status"], "claimed", row["attempts"] + 1,
            )
            self._connection.commit()
            return self.get(row["task_id"])
        except QueueError:
            self._connection.rollback()
            raise
        except sqlite3.Error as exc:
            self._connection.rollback()
            raise QueueError(f"Could not claim queued task: {type(exc).__name__}") from exc

    def claim_next_fenced(
        self, worker_id: str, *, lease_seconds: int = 900,
        now: datetime | None = None, capabilities=(), roles=(),
        worker_registration=None, worker_stale_after_seconds: int | None = None,
    ) -> LeaseClaim | None:
        task = self.claim_next(
            worker_id, lease_seconds=lease_seconds, now=now,
            capabilities=capabilities, roles=roles,
            worker_registration=worker_registration,
            worker_stale_after_seconds=worker_stale_after_seconds,
        )
        if task is None:
            return None
        return LeaseClaim(task.task_id, worker_id, task.lease_generation, task.lease_until)

    def _require_claim_row(self, claim: LeaseClaim, stamp: str) -> sqlite3.Row:
        if not isinstance(claim, LeaseClaim):
            raise QueueError("A LeaseClaim is required.")
        row = self._connection.execute(
            "SELECT * FROM queued_tasks WHERE task_id=?", (claim.task_id,)
        ).fetchone()
        if row is None:
            raise QueueError("Unknown task ID.")
        if (row["status"] != QueueStatus.CLAIMED.value
                or row["worker_id"] != claim.worker_id
                or row["lease_generation"] != claim.lease_generation):
            raise QueueError("The lease claim was superseded; this worker must stop.")
        if row["lease_until"] is None or row["lease_until"] <= stamp:
            raise QueueError("The task lease expired; this worker must stop.")
        return row

    def _require_worker_registration(
        self, worker_id: str, registration, stale_after_seconds: int | None,
    ) -> None:
        if registration is None:
            return
        generation = getattr(registration, "generation", None)
        if (getattr(registration, "worker_id", None) != worker_id
                or not isinstance(generation, int) or isinstance(generation, bool)
                or generation < 1 or not isinstance(stale_after_seconds, int)
                or isinstance(stale_after_seconds, bool)
                or not 15 <= stale_after_seconds <= 86_400):
            raise QueueError("A valid Worker Fleet registration is required.")
        row = self._connection.execute(
            "SELECT generation,state,last_seen_at FROM worker_presence WHERE worker_id=?",
            (worker_id,),
        ).fetchone()
        cutoff = (datetime.now(timezone.utc) - timedelta(seconds=stale_after_seconds)).isoformat()
        if (row is None or row["generation"] != generation
                or row["state"] != "active" or row["last_seen_at"] <= cutoff):
            raise QueueError("Worker Fleet registration was superseded or stale; lease mutation refused.")

    def assert_fenced_claim(
        self, claim: LeaseClaim, worker_registration,
        *, worker_stale_after_seconds: int, now: datetime | None = None,
    ) -> QueuedTask:
        """Verify task and Worker Fleet generations from one SQLite snapshot."""
        from .worker_fleet import WorkerRegistration

        moment = _utc(now)
        stamp = moment.isoformat()
        if not isinstance(claim, LeaseClaim):
            raise QueueError("A LeaseClaim is required.")
        if not isinstance(worker_registration, WorkerRegistration):
            raise QueueError("An exact WorkerRegistration is required.")
        if (worker_registration.worker_id != claim.worker_id
                or not isinstance(worker_registration.generation, int)
                or isinstance(worker_registration.generation, bool)
                or worker_registration.generation < 1
                or not isinstance(worker_stale_after_seconds, int)
                or isinstance(worker_stale_after_seconds, bool)
                or not 15 <= worker_stale_after_seconds <= 86_400):
            raise QueueError("A matching live Worker Fleet registration is required.")
        cutoff = (moment - timedelta(seconds=worker_stale_after_seconds)).isoformat()
        try:
            self._connection.execute("BEGIN")
            task_row = self._require_claim_row(claim, stamp)
            worker_row = self._connection.execute(
                "SELECT generation,state,last_seen_at FROM worker_presence WHERE worker_id=?",
                (claim.worker_id,),
            ).fetchone()
            if (worker_row is None
                    or worker_row["generation"] != worker_registration.generation
                    or worker_row["state"] != "active"
                    or worker_row["last_seen_at"] <= cutoff):
                raise QueueError(
                    "Worker Fleet registration was superseded or stale; Docker identity refused."
                )
            result = _decode(task_row)
            self._connection.commit()
            return result
        except QueueError:
            self._connection.rollback()
            raise
        except sqlite3.Error as exc:
            self._connection.rollback()
            raise QueueError(
                f"Could not verify task and Worker Fleet generations: {type(exc).__name__}"
            ) from exc

    def inspect_execution_ownership(
        self, task_id: str, worker_id: str,
    ) -> ExecutionOwnershipSnapshot:
        """Read task and worker-generation evidence from one SQLite snapshot.

        This method is read-only. Missing task/worker rows are represented in
        the snapshot so callers can reject them with precise reconciliation
        evidence instead of treating absence as proof of cleanup.
        """
        if not isinstance(task_id, str) or not _TASK_ID.fullmatch(task_id):
            raise QueueError("task_id must be a canonical task identifier.")
        if (not isinstance(worker_id, str) or not worker_id.strip()
                or len(worker_id) > MAX_WORKER_ID_CHARS
                or any(ord(ch) < 33 or ord(ch) > 126 for ch in worker_id)):
            raise QueueError("worker_id must be a canonical worker identifier.")
        try:
            self._connection.execute("BEGIN")
            task = self._connection.execute(
                "SELECT status,worker_id,lease_generation,lease_until "
                "FROM queued_tasks WHERE task_id=?", (task_id,),
            ).fetchone()
            worker = self._connection.execute(
                "SELECT generation,state,last_seen_at FROM worker_presence WHERE worker_id=?",
                (worker_id,),
            ).fetchone()
            result = ExecutionOwnershipSnapshot(
                task_exists=task is not None,
                task_status=task["status"] if task else None,
                task_worker_id=task["worker_id"] if task else None,
                task_lease_generation=task["lease_generation"] if task else None,
                task_lease_until=task["lease_until"] if task else None,
                worker_exists=worker is not None,
                worker_generation=worker["generation"] if worker else None,
                worker_state=worker["state"] if worker else None,
                worker_last_seen_at=worker["last_seen_at"] if worker else None,
            )
            self._connection.commit()
            return result
        except sqlite3.Error as exc:
            self._connection.rollback()
            raise QueueError(
                f"Could not inspect execution ownership snapshot: {type(exc).__name__}"
            ) from exc

    def assert_claim(self, claim: LeaseClaim, *, now: datetime | None = None) -> QueuedTask:
        stamp = _utc(now).isoformat()
        try:
            return _decode(self._require_claim_row(claim, stamp))
        except QueueError:
            raise
        except sqlite3.Error as exc:
            raise QueueError(f"Could not verify fenced claim: {type(exc).__name__}") from exc

    def renew_claim(
        self, claim: LeaseClaim, *, lease_seconds: int = 900,
        now: datetime | None = None, worker_registration=None,
        worker_stale_after_seconds: int | None = None,
    ) -> LeaseClaim:
        if not isinstance(lease_seconds, int) or isinstance(lease_seconds, bool) or not 30 <= lease_seconds <= 86_400:
            raise QueueError("lease_seconds must be between 30 and 86400.")
        moment = _utc(now); stamp = moment.isoformat()
        lease = (moment + timedelta(seconds=lease_seconds)).isoformat()
        try:
            self._connection.execute("BEGIN IMMEDIATE")
            row = self._require_claim_row(claim, stamp)
            self._require_worker_registration(
                claim.worker_id, worker_registration, worker_stale_after_seconds,
            )
            self._connection.execute(
                "UPDATE queued_tasks SET lease_until=?,updated_at=? WHERE task_id=? AND lease_generation=?",
                (lease, stamp, claim.task_id, claim.lease_generation),
            )
            self._append_event(claim.task_id, "lease_renewed", claim.worker_id, stamp, "claimed", "claimed", row["attempts"])
            self._connection.commit()
            return LeaseClaim(claim.task_id, claim.worker_id, claim.lease_generation, lease)
        except QueueError:
            self._connection.rollback(); raise
        except sqlite3.Error as exc:
            self._connection.rollback()
            raise QueueError(f"Could not renew fenced claim: {type(exc).__name__}") from exc

    def finish_claim(
        self, claim: LeaseClaim, *, blocked: bool = False,
        reason: str | None = None, now: datetime | None = None,
        worker_registration=None, worker_stale_after_seconds: int | None = None,
    ) -> QueuedTask:
        status = QueueStatus.BLOCKED if blocked else QueueStatus.COMPLETED
        if reason is not None and (not isinstance(reason, str) or not reason.strip() or len(reason) > 1000):
            raise QueueError("reason must be non-empty text within 1000 characters when supplied.")
        stamp = _utc(now).isoformat()
        try:
            self._connection.execute("BEGIN IMMEDIATE")
            self._require_worker_registration(
                claim.worker_id, worker_registration, worker_stale_after_seconds,
            )
            row = self._require_claim_row(claim, stamp)
            self._connection.execute(
                "UPDATE queued_tasks SET status=?,updated_at=?,worker_id=NULL,lease_until=NULL WHERE task_id=? AND lease_generation=?",
                (status.value, stamp, claim.task_id, claim.lease_generation),
            )
            self._append_event(claim.task_id, status.value, claim.worker_id, stamp, "claimed", status.value, row["attempts"], reason)
            self._connection.commit()
            return self.get(claim.task_id)
        except QueueError:
            self._connection.rollback(); raise
        except sqlite3.Error as exc:
            self._connection.rollback()
            raise QueueError(f"Could not finish fenced claim: {type(exc).__name__}") from exc

    def schedule_retry(
        self, claim: LeaseClaim, *, failure_class: str,
        policy=None, now: datetime | None = None,
        minimum_delay_seconds: int = 0,
        worker_registration=None, worker_stale_after_seconds: int | None = None,
    ):
        """Persist a fenced retry schedule or block a task requiring review."""
        from .retry_policy import RetryPolicy, decide_retry

        moment = _utc(now)
        stamp = moment.isoformat()
        if policy is not None and not isinstance(policy, RetryPolicy):
            raise QueueError("policy must be a RetryPolicy.")
        try:
            self._connection.execute("BEGIN IMMEDIATE")
            self._require_worker_registration(
                claim.worker_id, worker_registration, worker_stale_after_seconds,
            )
            row = self._require_claim_row(claim, stamp)
            try:
                decision = decide_retry(
                    claim.task_id, attempts=row["attempts"],
                    failure_class=failure_class, now=moment, policy=policy,
                    minimum_delay_seconds=minimum_delay_seconds,
                )
            except (TypeError, ValueError) as exc:
                raise QueueError(f"Invalid retry decision input: {exc}") from exc

            if decision.action == "retry_recommended":
                self._connection.execute(
                    """UPDATE queued_tasks
                       SET status='pending', worker_id=NULL, lease_until=NULL,
                           next_attempt_at=?, updated_at=?
                       WHERE task_id=? AND status='claimed' AND worker_id=?
                         AND lease_generation=?""",
                    (decision.next_attempt_at, stamp, claim.task_id,
                     claim.worker_id, claim.lease_generation),
                )
                if self._connection.execute("SELECT changes()").fetchone()[0] != 1:
                    raise QueueError("The fenced claim changed before retry scheduling.")
                event_reason = f"{failure_class}; retry_at={decision.next_attempt_at}"
                self._append_event(
                    claim.task_id, "retry_scheduled", claim.worker_id, stamp,
                    "claimed", "pending", row["attempts"], event_reason,
                )
            else:
                reason = f"retry_policy:{decision.reason}"
                self._connection.execute(
                    """UPDATE queued_tasks
                       SET status='blocked', worker_id=NULL, lease_until=NULL,
                           next_attempt_at=NULL, updated_at=?
                       WHERE task_id=? AND status='claimed' AND worker_id=?
                         AND lease_generation=?""",
                    (stamp, claim.task_id, claim.worker_id, claim.lease_generation),
                )
                if self._connection.execute("SELECT changes()").fetchone()[0] != 1:
                    raise QueueError("The fenced claim changed before blocking.")
                self._append_event(
                    claim.task_id, "blocked", claim.worker_id, stamp,
                    "claimed", "blocked", row["attempts"], reason,
                )
            self._connection.commit()
            return decision
        except QueueError:
            self._connection.rollback()
            raise
        except sqlite3.Error as exc:
            self._connection.rollback()
            raise QueueError(f"Could not persist retry decision: {type(exc).__name__}") from exc

    def schedule_provider_failure(
        self, claim: LeaseClaim, failure, *,
        policy=None, now: datetime | None = None,
        worker_registration=None, worker_stale_after_seconds: int | None = None,
    ):
        """Apply a provider failure only when its typed metadata proves retry safety."""
        from .providers import ProviderFailure

        if not isinstance(failure, ProviderFailure):
            raise QueueError("A typed ProviderFailure is required.")
        if failure.safe_to_retry:
            if failure.failure_class != "rate_limited" or failure.request_outcome != "rejected":
                raise QueueError("Provider failure metadata does not prove a safe retry.")
            return self.schedule_retry(
                claim, failure_class="rate_limited", policy=policy, now=now,
                minimum_delay_seconds=failure.retry_after_seconds or 0,
                worker_registration=worker_registration,
                worker_stale_after_seconds=worker_stale_after_seconds,
            )
        # A transport error can be labelled transient by a provider but still be
        # ambiguous. Never pass such a label to the retry policy as retryable.
        return self.schedule_retry(
            claim, failure_class="unknown", policy=policy, now=now,
            worker_registration=worker_registration,
            worker_stale_after_seconds=worker_stale_after_seconds,
        )

    def heartbeat(
        self, task_id: str, worker_id: str, *, lease_seconds: int = 900,
        interval_seconds: float | None = None,
        worker_registration=None, worker_stale_after_seconds: int | None = None,
    ) -> LeaseHeartbeat:
        """Create a background renewer; use it as a context manager around provider work."""
        return LeaseHeartbeat(
            self.db_path, task_id, worker_id, lease_seconds, interval_seconds,
            worker_registration, worker_stale_after_seconds,
        )

    def assert_lease(
        self, task_id: str, worker_id: str, *, now: datetime | None = None,
    ) -> QueuedTask:
        """Fail closed unless this worker still owns an unexpired claim."""
        stamp = _utc(now).isoformat()
        try:
            row = self._connection.execute(
                "SELECT * FROM queued_tasks WHERE task_id=?", (task_id,)
            ).fetchone()
            if row is None:
                raise QueueError("Unknown task ID.")
            if row["status"] != QueueStatus.CLAIMED.value or row["worker_id"] != worker_id:
                raise QueueError("The worker no longer owns this task claim.")
            if row["lease_until"] is None or row["lease_until"] <= stamp:
                raise QueueError("The task lease expired; the worker may not persist results.")
            return _decode(row)
        except QueueError:
            raise
        except sqlite3.Error as exc:
            raise QueueError(f"Could not verify task lease: {type(exc).__name__}") from exc

    def renew_lease(
        self, task_id: str, worker_id: str, *, lease_seconds: int = 900,
        now: datetime | None = None,
    ) -> QueuedTask:
        """Extend a live claim; an expired or superseded worker cannot renew it."""
        if not isinstance(worker_id, str) or not worker_id.strip() or len(worker_id) > MAX_WORKER_ID_CHARS:
            raise QueueError("worker_id must be non-empty text within the length limit.")
        if not isinstance(lease_seconds, int) or isinstance(lease_seconds, bool) or not 30 <= lease_seconds <= 86_400:
            raise QueueError("lease_seconds must be between 30 and 86400.")
        moment = _utc(now)
        stamp = moment.isoformat()
        lease = (moment + timedelta(seconds=lease_seconds)).isoformat()
        try:
            self._connection.execute("BEGIN IMMEDIATE")
            row = self._connection.execute(
                "SELECT status,worker_id,lease_until FROM queued_tasks WHERE task_id=?",
                (task_id,),
            ).fetchone()
            if row is None:
                raise QueueError("Unknown task ID.")
            if row["status"] != QueueStatus.CLAIMED.value or row["worker_id"] != worker_id:
                raise QueueError("Only the current lease owner may renew a claim.")
            if row["lease_until"] is None or row["lease_until"] <= stamp:
                raise QueueError("The task lease expired; reclaim it before renewing.")
            self._connection.execute(
                "UPDATE queued_tasks SET lease_until=?,updated_at=? WHERE task_id=?",
                (lease, stamp, task_id),
            )
            current = self._connection.execute(
                "SELECT attempts FROM queued_tasks WHERE task_id=?", (task_id,)
            ).fetchone()
            self._append_event(task_id, "lease_renewed", worker_id, stamp, "claimed", "claimed", current["attempts"])
            self._connection.commit()
            return self.get(task_id)
        except QueueError:
            self._connection.rollback()
            raise
        except sqlite3.Error as exc:
            self._connection.rollback()
            raise QueueError(f"Could not renew task lease: {type(exc).__name__}") from exc

    def _finish(
        self, task_id: str, worker_id: str, status: QueueStatus,
        *, now: datetime | None = None, reason: str | None = None,
    ) -> QueuedTask:
        if reason is not None and (not isinstance(reason, str) or not reason.strip() or len(reason) > 1000):
            raise QueueError("reason must be non-empty text within 1000 characters when supplied.")
        stamp = _utc(now).isoformat()
        try:
            self._connection.execute("BEGIN IMMEDIATE")
            row = self._connection.execute(
                "SELECT status,worker_id,lease_until FROM queued_tasks WHERE task_id=?",
                (task_id,),
            ).fetchone()
            if row is None:
                raise QueueError("Unknown task ID.")
            if row["status"] != QueueStatus.CLAIMED.value or row["worker_id"] != worker_id:
                raise QueueError("Only the current lease owner may finish a claimed task.")
            if row["lease_until"] is None or row["lease_until"] <= stamp:
                raise QueueError("The task lease expired; reclaim it before finishing.")
            self._connection.execute(
                "UPDATE queued_tasks SET status=?,updated_at=?,worker_id=NULL,lease_until=NULL WHERE task_id=?",
                (status.value, stamp, task_id),
            )
            current = self._connection.execute(
                "SELECT attempts FROM queued_tasks WHERE task_id=?", (task_id,)
            ).fetchone()
            self._append_event(task_id, status.value, worker_id, stamp, "claimed", status.value, current["attempts"], reason)
            self._connection.commit()
            return self.get(task_id)
        except QueueError:
            self._connection.rollback()
            raise
        except sqlite3.Error as exc:
            self._connection.rollback()
            raise QueueError(f"Could not update queued task: {type(exc).__name__}") from exc

    def complete_claim(
        self, claim: LeaseClaim, *, now: datetime | None = None,
        worker_registration=None, worker_stale_after_seconds: int | None = None,
    ) -> QueuedTask:
        """Complete a task only for the exact live claim and worker generation."""
        return self.finish_claim(
            claim, now=now, worker_registration=worker_registration,
            worker_stale_after_seconds=worker_stale_after_seconds,
        )

    def block_claim(
        self, claim: LeaseClaim, *, reason: str | None = None,
        now: datetime | None = None, worker_registration=None,
        worker_stale_after_seconds: int | None = None,
    ) -> QueuedTask:
        """Block a task only for the exact live claim and worker generation."""
        return self.finish_claim(
            claim, blocked=True, reason=reason, now=now,
            worker_registration=worker_registration,
            worker_stale_after_seconds=worker_stale_after_seconds,
        )

    def requeue(
        self, task_id: str, actor_id: str, *, now: datetime | None = None,
        reason: str | None = None,
    ) -> QueuedTask:
        """Return a blocked task to pending through an explicit audited actor action."""
        if not isinstance(actor_id, str) or not actor_id.strip() or len(actor_id) > MAX_WORKER_ID_CHARS:
            raise QueueError("actor_id must be non-empty text within the length limit.")
        if reason is not None and (not isinstance(reason, str) or not reason.strip() or len(reason) > 1000):
            raise QueueError("reason must be non-empty text within 1000 characters when supplied.")
        stamp = _utc(now).isoformat()
        try:
            self._connection.execute("BEGIN IMMEDIATE")
            row = self._connection.execute(
                "SELECT status,attempts FROM queued_tasks WHERE task_id=?", (task_id,)
            ).fetchone()
            if row is None:
                raise QueueError("Unknown task ID.")
            if row["status"] != QueueStatus.BLOCKED.value:
                raise QueueError("Only a blocked task can be requeued.")
            self._connection.execute(
                "UPDATE queued_tasks SET status='pending',updated_at=?,worker_id=NULL,lease_until=NULL WHERE task_id=?",
                (stamp, task_id),
            )
            self._append_event(
                task_id, "requeued", actor_id, stamp, "blocked", "pending", row["attempts"], reason,
            )
            self._connection.commit()
            return self.get(task_id)
        except QueueError:
            self._connection.rollback()
            raise
        except sqlite3.Error as exc:
            self._connection.rollback()
            raise QueueError(f"Could not requeue task: {type(exc).__name__}") from exc

    def complete(self, task_id: str, worker_id: str, *, now: datetime | None = None) -> QueuedTask:
        return self._finish(task_id, worker_id, QueueStatus.COMPLETED, now=now)

    def block(
        self, task_id: str, worker_id: str, *, now: datetime | None = None,
        reason: str | None = None,
    ) -> QueuedTask:
        return self._finish(task_id, worker_id, QueueStatus.BLOCKED, now=now, reason=reason)

    def close(self) -> None:
        self._connection.close()

    def __enter__(self) -> "SQLiteTaskQueue":
        return self

    def __exit__(self, exc_type, exc, traceback) -> None:
        self.close()
