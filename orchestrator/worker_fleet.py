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
    moment = datetime.now(timezone.utc) if value is None else value
    if (not isinstance(moment, datetime) or moment.tzinfo is None
            or moment.utcoffset() is None):
        raise WorkerFleetError("Worker timestamps must be timezone-aware.")
    return moment.astimezone(timezone.utc)


def _worker_id(value: str) -> str:
    if (not isinstance(value, str) or not value.strip()
            or len(value) > 100 or any(ord(ch) < 33 or ord(ch) > 126 for ch in value)):
        raise WorkerFleetError("worker_id must be 1-100 printable non-space ASCII characters.")
    return value


def _registration(value: WorkerRegistration) -> WorkerRegistration:
    if not isinstance(value, WorkerRegistration):
        raise WorkerFleetError("An exact WorkerRegistration is required.")
    _worker_id(value.worker_id)
    if (not isinstance(value.generation, int)
            or isinstance(value.generation, bool)
            or not 1 <= value.generation <= 2**63 - 1):
        raise WorkerFleetError("Worker registration generation must be a positive SQLite integer.")
    return value


def _stored_timestamp(value: object) -> str:
    if not isinstance(value, str):
        raise WorkerFleetError("Worker presence timestamps must be canonical UTC text.")
    try:
        parsed = datetime.fromisoformat(value)
        if parsed.tzinfo is None or parsed.utcoffset() is None:
            raise ValueError("naive timestamp")
        normalized = parsed.astimezone(timezone.utc).isoformat()
    except (TypeError, ValueError, OverflowError) as exc:
        raise WorkerFleetError("Worker presence timestamp is invalid.") from exc
    if normalized != value:
        raise WorkerFleetError("Worker presence timestamp is not canonical UTC text.")
    return value


def _validate_presence_row(row: object) -> dict[str, object]:
    # Do not let a caller-modified sqlite connection row_factory change the
    # registry's validation semantics. SELECT * has a fixed schema order.
    names = ("worker_id", "generation", "state", "started_at", "last_seen_at")
    try:
        if isinstance(row, sqlite3.Row):
            values = {name: row[name] for name in names}
        else:
            values = dict(zip(names, row, strict=True))
    except (KeyError, TypeError, ValueError, IndexError) as exc:
        raise WorkerFleetError("Persisted worker row has an invalid shape.") from exc
    _worker_id(values["worker_id"])
    generation = values["generation"]
    if type(generation) is not int or not 1 <= generation <= 2**63 - 1:
        raise WorkerFleetError("Persisted worker generation is invalid.")
    if values["state"] not in {"active", "stopped", "stale"}:
        raise WorkerFleetError("Persisted worker state is invalid.")
    _stored_timestamp(values["started_at"])
    _stored_timestamp(values["last_seen_at"])
    return values


def _validate_worker_presence_schema(connection: sqlite3.Connection) -> None:
    expected_sql = """CREATE TABLE worker_presence (
        worker_id TEXT PRIMARY KEY,
        generation INTEGER NOT NULL CHECK(typeof(generation) = 'integer' AND generation >= 1),
        state TEXT NOT NULL CHECK(state IN ('active','stopped','stale')),
        started_at TEXT NOT NULL,
        last_seen_at TEXT NOT NULL
    )"""
    row = connection.execute(
        "SELECT sql FROM sqlite_master WHERE type='table' AND name='worker_presence'"
    ).fetchone()
    normalize = lambda value: " ".join(value.split()).casefold()
    if row is None or not isinstance(row[0], str) or normalize(row[0]) != normalize(expected_sql):
        raise WorkerFleetError("Worker Fleet registry schema does not match the required definition.")
    unexpected = connection.execute(
        """SELECT type,name FROM sqlite_master
           WHERE tbl_name='worker_presence' AND type IN ('index','trigger')
             AND sql IS NOT NULL ORDER BY type,name"""
    ).fetchall()
    if unexpected:
        raise WorkerFleetError("Worker Fleet registry contains unexpected indexes or triggers.")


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
            self._connection = connection
            connection.row_factory = sqlite3.Row
            connection.execute("PRAGMA busy_timeout=5000")
            connection.execute("""
                CREATE TABLE IF NOT EXISTS worker_presence (
                    worker_id TEXT PRIMARY KEY,
                    generation INTEGER NOT NULL CHECK(typeof(generation) = 'integer' AND generation >= 1),
                    state TEXT NOT NULL CHECK(state IN ('active','stopped','stale')),
                    started_at TEXT NOT NULL,
                    last_seen_at TEXT NOT NULL
                )
            """)
            _validate_worker_presence_schema(connection)
            connection.commit()
        except WorkerFleetError:
            if connection is not None:
                try:
                    connection.close()
                except Exception:
                    pass
            raise
        except (sqlite3.Error, OSError) as exc:
            if connection is not None:
                try:
                    connection.close()
                except Exception:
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
                row = _validate_presence_row(row)
                if row["state"] == "active" and row["last_seen_at"] > cutoff:
                    raise WorkerFleetError("Worker ID is already registered and has a fresh heartbeat.")
            if max_active_workers is not None:
                existing = self._connection.execute(
                    "SELECT * FROM worker_presence"
                ).fetchall()
                existing = [_validate_presence_row(item) for item in existing]
                active = sum(
                    item["state"] == "active" and item["last_seen_at"] > cutoff
                    for item in existing
                )
                if active >= max_active_workers:
                    raise WorkerFleetError("Global active worker capacity is exhausted.")
            if row is not None and row["generation"] >= 2**63 - 1:
                raise WorkerFleetError("Worker registration generation is exhausted.")
            generation = (row["generation"] + 1) if row is not None else 1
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
        registration = _registration(registration)
        moment = _utc(now)
        stamp = moment.isoformat()
        cutoff = (moment - timedelta(seconds=self.stale_after_seconds)).isoformat()
        try:
            self._connection.execute("BEGIN IMMEDIATE")
            row = self._connection.execute(
                "SELECT * FROM worker_presence WHERE worker_id=?",
                (registration.worker_id,),
            ).fetchone()
            if row is not None:
                row = _validate_presence_row(row)
            if (row is None or row["state"] != "active"
                    or row["generation"] != registration.generation
                    or row["last_seen_at"] <= cutoff):
                raise WorkerFleetError("Worker registration is stale or has been superseded.")
            self._connection.execute(
                "UPDATE worker_presence SET last_seen_at=? WHERE worker_id=? AND generation=? AND state='active'",
                (stamp, registration.worker_id, registration.generation),
            )
            self._connection.commit()
            return WorkerPresence(
                registration.worker_id, registration.generation, "active",
                row["started_at"], stamp,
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
        registration = _registration(registration)
        stamp = _utc(now).isoformat()
        try:
            self._connection.execute("BEGIN IMMEDIATE")
            row = self._connection.execute(
                "SELECT * FROM worker_presence WHERE worker_id=?",
                (registration.worker_id,),
            ).fetchone()
            if row is not None:
                row = _validate_presence_row(row)
            if (row is None or row["generation"] != registration.generation
                    or row["state"] != "active"):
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
            for raw_row in rows:
                row = _validate_presence_row(raw_row)
                state = row["state"]
                if state == "active" and row["last_seen_at"] <= cutoff:
                    state = "stale"
                result.append(WorkerPresence(
                    row["worker_id"], row["generation"], state,
                    row["started_at"], row["last_seen_at"],
                ))
            return tuple(result)
        except sqlite3.Error as exc:
            raise WorkerFleetError(f"Could not list workers: {type(exc).__name__}") from exc

    def mark_stale(self, *, now: datetime | None = None) -> int:
        moment = _utc(now)
        cutoff = (moment - timedelta(seconds=self.stale_after_seconds)).isoformat()
        try:
            self._connection.execute("BEGIN IMMEDIATE")
            rows = self._connection.execute(
                "SELECT * FROM worker_presence"
            ).fetchall()
            for row in rows:
                _validate_presence_row(row)
            cursor = self._connection.execute(
                "UPDATE worker_presence SET state='stale' WHERE state='active' AND last_seen_at<=?",
                (cutoff,),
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
                    # Preserve an earlier heartbeat/initialization failure, but
                    # never report a clean shutdown when connection cleanup failed.
                    if self._error is None:
                        self._error = exc
                    self._stop.set()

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
