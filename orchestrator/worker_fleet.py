"""SQLite-backed worker presence registry with generation fencing.

This registry tracks process presence only. Queue leases remain the source of
truth for task ownership; a heartbeat here never renews a task lease.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
import sqlite3


class WorkerFleetError(RuntimeError):
    """Raised when a worker presence transition is invalid."""


@dataclass(frozen=True)
class WorkerRegistration:
    worker_id: str
    generation: int


@dataclass(frozen=True)
class WorkerPresence:
    worker_id: str
    generation: int
    state: str
    started_at: str
    last_seen_at: str


def _utc(value: datetime | None = None) -> datetime:
    moment = value or datetime.now(timezone.utc)
    if not isinstance(moment, datetime) or moment.tzinfo is None:
        raise WorkerFleetError("Worker timestamps must be timezone-aware.")
    return moment.astimezone(timezone.utc)


def _worker_id(value: str) -> str:
    if (not isinstance(value, str) or not value.strip()
            or len(value) > 100 or any(ord(ch) < 33 or ord(ch) > 126 for ch in value)):
        raise WorkerFleetError("worker_id must be 1-100 printable non-space ASCII characters.")
    return value


def _stored_generation(value: object) -> int:
    if not isinstance(value, int) or isinstance(value, bool) or value < 1:
        raise WorkerFleetError("Persisted worker generation is malformed.")
    return value


def _stored_timestamp(value: object) -> str:
    if not isinstance(value, str):
        raise WorkerFleetError("Persisted worker timestamp is malformed.")
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError as exc:
        raise WorkerFleetError("Persisted worker timestamp is malformed.") from exc
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise WorkerFleetError("Persisted worker timestamp must be timezone-aware.")
    if parsed.astimezone(timezone.utc).isoformat() != value:
        raise WorkerFleetError("Persisted worker timestamp is not canonical UTC.")
    return value


def _stored_presence(row: sqlite3.Row) -> WorkerPresence:
    worker_id = _worker_id(row["worker_id"])
    generation = _stored_generation(row["generation"])
    state = row["state"]
    if state not in ("active", "stopped", "stale"):
        raise WorkerFleetError("Persisted worker state is malformed.")
    return WorkerPresence(
        worker_id, generation, state,
        _stored_timestamp(row["started_at"]),
        _stored_timestamp(row["last_seen_at"]),
    )


def _active_presences(connection: sqlite3.Connection) -> tuple[WorkerPresence, ...]:
    rows = connection.execute(
        "SELECT * FROM worker_presence WHERE state='active' ORDER BY worker_id"
    ).fetchall()
    return tuple(_stored_presence(row) for row in rows)


def _registration(value: WorkerRegistration) -> WorkerRegistration:
    if not isinstance(value, WorkerRegistration):
        raise WorkerFleetError("An exact WorkerRegistration is required.")
    _worker_id(value.worker_id)
    if (not isinstance(value.generation, int)
            or isinstance(value.generation, bool) or value.generation < 1):
        raise WorkerFleetError("Worker registration generation must be a positive integer.")
    return value


class SQLiteWorkerFleet:
    """Track active/stopped/stale worker processes in a durable SQLite table.

    Every instance owns its own SQLite connection. Multiple processes may open
    the same local database file; writes are serialized with BEGIN IMMEDIATE.
    """

    def __init__(self, db_path: str | Path, *, stale_after_seconds: int = 90):
        if (not isinstance(stale_after_seconds, int) or isinstance(stale_after_seconds, bool)
                or not 15 <= stale_after_seconds <= 86_400):
            raise WorkerFleetError("stale_after_seconds must be between 15 and 86400.")
        if not isinstance(db_path, (str, Path)) or not str(db_path).strip():
            raise WorkerFleetError("An explicit non-empty SQLite database path is required.")
        self.stale_after_seconds = stale_after_seconds
        self.db_path = str(db_path)
        connection = None
        try:
            connection = sqlite3.connect(str(db_path), timeout=5)
            connection.row_factory = sqlite3.Row
            connection.execute("PRAGMA busy_timeout=5000")
            connection.execute("""
                CREATE TABLE IF NOT EXISTS worker_presence (
                    worker_id TEXT PRIMARY KEY,
                    generation INTEGER NOT NULL CHECK(generation >= 1),
                    state TEXT NOT NULL CHECK(state IN ('active','stopped','stale')),
                    started_at TEXT NOT NULL,
                    last_seen_at TEXT NOT NULL
                )
            """)
            connection.commit()
            self._connection = connection
        except (sqlite3.Error, OSError) as exc:
            if connection is not None:
                try:
                    connection.close()
                except sqlite3.Error:
                    pass
            raise WorkerFleetError(f"Could not initialize worker registry: {type(exc).__name__}") from exc

    def close(self) -> None:
        self._connection.close()

    def register(
        self, worker_id: str, *, now: datetime | None = None,
        max_active_workers: int | None = None,
    ) -> WorkerRegistration:
        worker_id = _worker_id(worker_id)
        moment = _utc(now)
        stamp = moment.isoformat()
        cutoff = (moment - timedelta(seconds=self.stale_after_seconds)).isoformat()
        if (max_active_workers is not None
                and (not isinstance(max_active_workers, int)
                     or isinstance(max_active_workers, bool)
                     or not 1 <= max_active_workers <= 10_000)):
            raise WorkerFleetError("max_active_workers must be between 1 and 10000.")
        try:
            self._connection.execute("BEGIN IMMEDIATE")
            row = self._connection.execute(
                "SELECT * FROM worker_presence WHERE worker_id=?",
                (worker_id,),
            ).fetchone()
            if row is not None:
                _stored_presence(row)
            if row and row["state"] == "active" and row["last_seen_at"] > cutoff:
                raise WorkerFleetError("Worker ID is already registered and has a fresh heartbeat.")
            if max_active_workers is not None:
                active = sum(
                    presence.last_seen_at > cutoff
                    for presence in _active_presences(self._connection)
                )
                if active >= max_active_workers:
                    raise WorkerFleetError("Global active worker capacity is exhausted.")
            generation = (_stored_generation(row["generation"]) + 1) if row else 1
            self._connection.execute(
                """INSERT INTO worker_presence(worker_id,generation,state,started_at,last_seen_at)
                   VALUES(?,?,'active',?,?)
                   ON CONFLICT(worker_id) DO UPDATE SET
                     generation=excluded.generation,state='active',
                     started_at=excluded.started_at,last_seen_at=excluded.last_seen_at""",
                (worker_id, generation, stamp, stamp),
            )
            self._connection.commit()
            return WorkerRegistration(worker_id, generation)
        except WorkerFleetError:
            self._connection.rollback()
            raise
        except sqlite3.Error as exc:
            self._connection.rollback()
            raise WorkerFleetError(f"Could not register worker: {type(exc).__name__}") from exc

    def heartbeat(
        self, registration: WorkerRegistration, *, now: datetime | None = None,
    ) -> WorkerPresence:
        _registration(registration)
        moment = _utc(now)
        stamp = moment.isoformat()
        cutoff = (moment - timedelta(seconds=self.stale_after_seconds)).isoformat()
        try:
            self._connection.execute("BEGIN IMMEDIATE")
            row = self._connection.execute(
                "SELECT * FROM worker_presence WHERE worker_id=?",
                (registration.worker_id,),
            ).fetchone()
            if row is None:
                raise WorkerFleetError("Worker registration is stale or has been superseded.")
            persisted = _stored_presence(row)
            if (persisted.state != "active"
                    or persisted.generation != registration.generation
                    or persisted.last_seen_at <= cutoff):
                raise WorkerFleetError("Worker registration is stale or has been superseded.")
            self._connection.execute(
                "UPDATE worker_presence SET last_seen_at=? WHERE worker_id=? AND generation=? AND state='active'",
                (stamp, registration.worker_id, registration.generation),
            )
            self._connection.commit()
            return WorkerPresence(
                registration.worker_id, registration.generation, "active",
                persisted.started_at, stamp,
            )
        except WorkerFleetError:
            self._connection.rollback()
            raise
        except sqlite3.Error as exc:
            self._connection.rollback()
            raise WorkerFleetError(f"Could not record worker heartbeat: {type(exc).__name__}") from exc

    def stop(
        self, registration: WorkerRegistration, *, now: datetime | None = None,
    ) -> None:
        _registration(registration)
        stamp = _utc(now).isoformat()
        try:
            self._connection.execute("BEGIN IMMEDIATE")
            row = self._connection.execute(
                "SELECT * FROM worker_presence WHERE worker_id=?",
                (registration.worker_id,),
            ).fetchone()
            if row is None:
                raise WorkerFleetError("Worker registration is no longer active.")
            persisted = _stored_presence(row)
            if (persisted.state != "active"
                    or persisted.generation != registration.generation):
                raise WorkerFleetError("Worker registration is no longer active.")
            cursor = self._connection.execute(
                """UPDATE worker_presence SET state='stopped',last_seen_at=?
                   WHERE worker_id=? AND generation=? AND state='active'""",
                (stamp, registration.worker_id, registration.generation),
            )
            if cursor.rowcount != 1:
                raise WorkerFleetError("Worker registration is no longer active.")
            self._connection.commit()
        except WorkerFleetError:
            self._connection.rollback()
            raise
        except sqlite3.Error as exc:
            self._connection.rollback()
            raise WorkerFleetError(f"Could not stop worker registration: {type(exc).__name__}") from exc

    def list_workers(self, *, now: datetime | None = None) -> tuple[WorkerPresence, ...]:
        moment = _utc(now)
        cutoff = (moment - timedelta(seconds=self.stale_after_seconds)).isoformat()
        try:
            rows = self._connection.execute(
                "SELECT * FROM worker_presence ORDER BY worker_id"
            ).fetchall()
            result = []
            for row in rows:
                presence = _stored_presence(row)
                state = presence.state
                if state == "active" and presence.last_seen_at <= cutoff:
                    state = "stale"
                result.append(WorkerPresence(
                    presence.worker_id, presence.generation, state,
                    presence.started_at, presence.last_seen_at,
                ))
            return tuple(result)
        except sqlite3.Error as exc:
            raise WorkerFleetError(f"Could not list workers: {type(exc).__name__}") from exc

    def mark_stale(self, *, now: datetime | None = None) -> int:
        moment = _utc(now)
        cutoff = (moment - timedelta(seconds=self.stale_after_seconds)).isoformat()
        try:
            # Acquire the write reservation before reading heartbeats. A deferred
            # read followed by UPDATE could stale a worker whose heartbeat commits
            # between the scan and the state transition.
            self._connection.execute("BEGIN IMMEDIATE")
            active = _active_presences(self._connection)
            stale_ids = [
                presence.worker_id for presence in active
                if presence.last_seen_at <= cutoff
            ]
            if not stale_ids:
                self._connection.commit()
                return 0
            placeholders = ",".join("?" for _ in stale_ids)
            cursor = self._connection.execute(
                f"UPDATE worker_presence SET state='stale' "
                f"WHERE state='active' AND worker_id IN ({placeholders})",
                stale_ids,
            )
            self._connection.commit()
            return int(cursor.rowcount)
        except WorkerFleetError:
            self._connection.rollback()
            raise
        except sqlite3.Error as exc:
            self._connection.rollback()
            raise WorkerFleetError(f"Could not mark stale workers: {type(exc).__name__}") from exc


class _FleetHeartbeatThread:
    """Keep process presence fresh during long provider calls."""

    def __init__(self, db_path: str, registration: WorkerRegistration,
                 stale_after_seconds: int, interval_seconds: float):
        import threading
        _registration(registration)
        if (not isinstance(interval_seconds, (int, float))
                or isinstance(interval_seconds, bool) or interval_seconds <= 0
                or interval_seconds >= stale_after_seconds):
            raise WorkerFleetError("heartbeat interval must be positive and shorter than stale timeout.")
        self.db_path = db_path
        self.registration = registration
        self.stale_after_seconds = stale_after_seconds
        self.interval_seconds = float(interval_seconds)
        self._stop = threading.Event()
        self._ready = threading.Event()
        self._error: Exception | None = None
        self._cleanup_error: Exception | None = None
        self._thread = threading.Thread(
            target=self._run, name=f"fleet-heartbeat-{registration.worker_id}",
            daemon=True,
        )

    def start(self) -> "_FleetHeartbeatThread":
        try:
            self._thread.start()
        except RuntimeError as exc:
            self._error = exc
            self._stop.set()
            raise WorkerFleetError("Fleet heartbeat thread could not be started.") from exc
        if not self._ready.wait(timeout=5):
            self._stop.set()
            self._thread.join(timeout=max(5.0, self.interval_seconds + 1.0))
            if self._thread.is_alive():
                raise WorkerFleetError(
                    "Fleet heartbeat thread did not stop after initialization timeout."
                )
            raise WorkerFleetError("Fleet heartbeat thread failed to initialize.")
        if self._error is not None:
            # _run() signals readiness before its finally block closes the
            # registry. Join so startup failure never leaks that thread or
            # returns control before its connection cleanup has completed.
            self._thread.join(timeout=max(5.0, self.interval_seconds + 1.0))
            if self._thread.is_alive():
                raise WorkerFleetError(
                    "Fleet heartbeat thread did not stop after initialization failure."
                ) from self._error
            raise WorkerFleetError("Fleet heartbeat thread could not initialize.") from self._error
        return self

    def _run(self) -> None:
        registry = None
        try:
            registry = SQLiteWorkerFleet(
                self.db_path, stale_after_seconds=self.stale_after_seconds
            )
            self._ready.set()
            while not self._stop.wait(self.interval_seconds):
                try:
                    registry.heartbeat(self.registration)
                except Exception as exc:
                    self._error = exc
                    self._stop.set()
        except Exception as exc:
            self._error = exc
            self._ready.set()
        finally:
            if registry is not None:
                try:
                    registry.close()
                except Exception as exc:
                    # Do not let a background-thread cleanup failure disappear.
                    # Preserve an earlier heartbeat failure as the primary cause.
                    self._cleanup_error = exc
                    if self._error is None:
                        self._error = exc

    def require_live(self) -> None:
        if self._error is not None:
            raise WorkerFleetError("Fleet heartbeat was lost.") from self._error
        if not self._thread.is_alive():
            raise WorkerFleetError("Fleet heartbeat thread is not running.")

    def stop(self) -> None:
        self._stop.set()
        # Thread.join() raises RuntimeError when start() never succeeded.
        # In that case there is no background connection to wait for, but
        # preserve the startup error so the owner can report it and continue
        # cleaning up the durable worker registration.
        if self._thread.ident is not None:
            self._thread.join(timeout=max(5.0, self.interval_seconds + 1.0))
            if self._thread.is_alive():
                raise WorkerFleetError("Fleet heartbeat thread did not stop cleanly.")
        if self._error is not None:
            raise WorkerFleetError("Fleet heartbeat was lost.") from self._error
