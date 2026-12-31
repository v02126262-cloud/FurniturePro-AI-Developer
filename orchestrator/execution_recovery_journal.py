"""Durable idempotency and append-only journal for Docker recovery planning.

This is an operator-audit primitive only. It never stops, removes, or starts
containers. A lease fences concurrent/restarted planners for one execution ID.
"""
from __future__ import annotations

from dataclasses import dataclass
import hashlib
import json
from pathlib import Path
import re
import sqlite3
import time
from typing import Mapping

_EXECUTION_ID = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")
_CONTAINER_ID = re.compile(r"^[0-9a-f]{64}$")
_WORKER_ID = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$")
_MAX_SQLITE_INTEGER = (1 << 63) - 1

def _enable_wal_with_retry(connection: sqlite3.Connection, *, timeout_seconds: float = 10.0) -> None:
    """Retry SQLite's brief lock window while concurrent connections enable WAL."""
    deadline = time.monotonic() + timeout_seconds
    while True:
        try:
            connection.execute("PRAGMA journal_mode=WAL")
            return
        except sqlite3.OperationalError as exc:
            message = str(exc).lower()
            if not any(token in message for token in ("locked", "busy")) or time.monotonic() >= deadline:
                raise
            time.sleep(0.025)


_EVENT_TYPES = frozenset({
    "reserved", "candidate_recorded", "rejected_recorded",
    "completed", "blocked", "lease_expired",
})


class RecoveryJournalError(RuntimeError):
    """Raised when a journal operation violates durability or fencing rules."""


@dataclass(frozen=True)
class RecoveryClaim:
    execution_id: str
    container_id: str
    worker_id: str
    generation: int
    lease_until: int


@dataclass(frozen=True)
class RecoveryExecution:
    execution_id: str
    container_id: str
    status: str
    worker_id: str | None
    lease_until: int | None
    generation: int
    updated_at: int


@dataclass(frozen=True)
class RecoveryEvent:
    event_id: int
    idempotency_key: str
    execution_id: str
    container_id: str
    event_type: str
    payload: Mapping[str, object]
    occurred_at: int


class SQLiteDockerRecoveryJournal:
    """SQLite journal with unique event keys and generation-fenced reservations."""

    def __init__(self, db_path: str | Path):
        if not isinstance(db_path, (str, Path)) or not str(db_path).strip():
            raise RecoveryJournalError("An explicit journal database path is required.")
        self.db_path = str(db_path)
        database_path = Path(db_path)
        preexisting_nonempty_file = (
            database_path.exists() and database_path.stat().st_size > 0
        )
        try:
            self._db = sqlite3.connect(
                self.db_path, timeout=10, isolation_level=None,
            )
            self._db.row_factory = sqlite3.Row
            self._db.execute("PRAGMA busy_timeout=10000")
            _enable_wal_with_retry(self._db)
            self._db.execute("PRAGMA synchronous=FULL")
            self._db.execute("BEGIN IMMEDIATE")
            existing_objects = {
                row["name"] for row in self._db.execute(
                    "SELECT name FROM sqlite_master WHERE name NOT LIKE 'sqlite_%'"
                )
            }
            required_objects = {
                "docker_recovery_executions",
                "docker_recovery_events",
                "idx_docker_recovery_events_execution",
                "docker_recovery_events_no_update",
                "docker_recovery_events_no_delete",
            }
            if preexisting_nonempty_file and not required_objects.issubset(existing_objects):
                raise RecoveryJournalError(
                    "Existing Docker recovery journal has missing schema objects."
                )
            self._db.execute("""
                CREATE TABLE IF NOT EXISTS docker_recovery_executions (
                    execution_id TEXT PRIMARY KEY,
                    container_id TEXT NOT NULL,
                    status TEXT NOT NULL CHECK(status IN ('reserved','completed','blocked')),
                    worker_id TEXT,
                    lease_until INTEGER,
                    generation INTEGER NOT NULL CHECK(generation >= 1),
                    updated_at INTEGER NOT NULL
                )
            """)
            self._db.execute("""
                CREATE TABLE IF NOT EXISTS docker_recovery_events (
                    event_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    idempotency_key TEXT NOT NULL UNIQUE,
                    execution_id TEXT NOT NULL,
                    container_id TEXT NOT NULL,
                    event_type TEXT NOT NULL CHECK(event_type IN
                        ('reserved','candidate_recorded','rejected_recorded',
                         'completed','blocked','lease_expired')),
                    payload_json TEXT NOT NULL,
                    occurred_at INTEGER NOT NULL
                )
            """)
            self._db.execute("""
                CREATE INDEX IF NOT EXISTS idx_docker_recovery_events_execution
                ON docker_recovery_events(execution_id, event_id)
            """)
            self._db.execute("""
                CREATE TRIGGER IF NOT EXISTS docker_recovery_events_no_update
                BEFORE UPDATE ON docker_recovery_events
                BEGIN SELECT RAISE(ABORT, 'recovery events are append-only'); END
            """)
            self._db.execute("""
                CREATE TRIGGER IF NOT EXISTS docker_recovery_events_no_delete
                BEFORE DELETE ON docker_recovery_events
                BEGIN SELECT RAISE(ABORT, 'recovery events are append-only'); END
            """)
            self._verify_schema()
            self._db.commit()
        except RecoveryJournalError:
            connection = getattr(self, "_db", None)
            if connection is not None:
                connection.rollback()
                connection.close()
            raise
        except (sqlite3.Error, OSError) as exc:
            connection = getattr(self, "_db", None)
            if connection is not None:
                connection.rollback()
                connection.close()
            raise RecoveryJournalError(
                f"Could not initialize recovery journal: {type(exc).__name__}"
            ) from exc


    @staticmethod
    def _normalize_schema_sql(sql: str | None) -> str:
        return " ".join((sql or "").lower().split()).rstrip(";")

    def _verify_schema(self) -> None:
        """Reject same-named SQLite objects whose definitions were weakened."""
        expected = {
            "docker_recovery_executions": """
                CREATE TABLE docker_recovery_executions (
                    execution_id TEXT PRIMARY KEY,
                    container_id TEXT NOT NULL,
                    status TEXT NOT NULL CHECK(status IN ('reserved','completed','blocked')),
                    worker_id TEXT,
                    lease_until INTEGER,
                    generation INTEGER NOT NULL CHECK(generation >= 1),
                    updated_at INTEGER NOT NULL
                )
            """,
            "docker_recovery_events": """
                CREATE TABLE docker_recovery_events (
                    event_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    idempotency_key TEXT NOT NULL UNIQUE,
                    execution_id TEXT NOT NULL,
                    container_id TEXT NOT NULL,
                    event_type TEXT NOT NULL CHECK(event_type IN
                        ('reserved','candidate_recorded','rejected_recorded',
                         'completed','blocked','lease_expired')),
                    payload_json TEXT NOT NULL,
                    occurred_at INTEGER NOT NULL
                )
            """,
            "idx_docker_recovery_events_execution": """
                CREATE INDEX idx_docker_recovery_events_execution
                ON docker_recovery_events(execution_id, event_id)
            """,
            "docker_recovery_events_no_update": """
                CREATE TRIGGER docker_recovery_events_no_update
                BEFORE UPDATE ON docker_recovery_events
                BEGIN SELECT RAISE(ABORT, 'recovery events are append-only'); END
            """,
            "docker_recovery_events_no_delete": """
                CREATE TRIGGER docker_recovery_events_no_delete
                BEFORE DELETE ON docker_recovery_events
                BEGIN SELECT RAISE(ABORT, 'recovery events are append-only'); END
            """,
        }
        rows = self._db.execute(
            "SELECT name,sql FROM sqlite_master WHERE name NOT LIKE 'sqlite_%'"
        ).fetchall()
        actual = {row["name"]: row["sql"] for row in rows}
        if set(actual) != set(expected):
            raise RecoveryJournalError(
                "Existing Docker recovery journal has unexpected schema objects."
            )
        for name, expected_sql in expected.items():
            if self._normalize_schema_sql(actual[name]) != self._normalize_schema_sql(expected_sql):
                raise RecoveryJournalError(
                    f"Existing Docker recovery journal has an incompatible definition: {name}."
                )

    @staticmethod
    def _validate(execution_id: str, container_id: str, worker_id: str) -> None:
        if not isinstance(execution_id, str) or not _EXECUTION_ID.fullmatch(execution_id):
            raise RecoveryJournalError("Invalid execution ID.")
        if not isinstance(container_id, str) or not _CONTAINER_ID.fullmatch(container_id):
            raise RecoveryJournalError("A canonical full container ID is required.")
        if not isinstance(worker_id, str) or not _WORKER_ID.fullmatch(worker_id):
            raise RecoveryJournalError("Invalid recovery worker ID.")

    @staticmethod
    def _event_key(execution_id: str, generation: int, event_type: str) -> str:
        raw = f"{execution_id}:{generation}:{event_type}".encode("utf-8")
        return hashlib.sha256(raw).hexdigest()

    def _append_event(
        self, *, key: str, execution_id: str, container_id: str,
        event_type: str, payload: Mapping[str, object], now_epoch: int,
    ) -> bool:
        try:
            encoded = json.dumps(
                dict(payload), ensure_ascii=False, sort_keys=True,
                separators=(",", ":"), allow_nan=False,
            )
            encoded_size = len(encoded.encode("utf-8"))
        except (TypeError, ValueError, OverflowError, RecursionError, UnicodeError) as exc:
            raise RecoveryJournalError(
                "Event payload must contain only finite, UTF-8 JSON-serializable values."
            ) from exc
        if encoded_size > 16_384:
            raise RecoveryJournalError("Event payload exceeds the 16 KiB limit.")
        row = self._db.execute(
            "SELECT execution_id,container_id,event_type,payload_json,occurred_at FROM docker_recovery_events WHERE idempotency_key=?",
            (key,),
        ).fetchone()
        if row is not None:
            if (row["execution_id"], row["container_id"], row["event_type"], row["payload_json"]) != (
                execution_id, container_id, event_type, encoded
            ):
                raise RecoveryJournalError("Idempotency key already exists with different event data.")
            return False
        self._db.execute(
            """INSERT INTO docker_recovery_events
               (idempotency_key,execution_id,container_id,event_type,payload_json,occurred_at)
               VALUES(?,?,?,?,?,?)""",
            (key, execution_id, container_id, event_type, encoded, now_epoch),
        )
        return True

    @staticmethod
    def _validate_persisted_execution(row: sqlite3.Row) -> None:
        """Reject corrupted persisted lease state before comparing or incrementing it."""
        execution_id = row["execution_id"]
        container_id = row["container_id"]
        updated_at = row["updated_at"]
        if (not isinstance(execution_id, str)
                or not _EXECUTION_ID.fullmatch(execution_id)
                or not isinstance(container_id, str)
                or not _CONTAINER_ID.fullmatch(container_id)):
            raise RecoveryJournalError("Persisted execution identity is invalid.")
        if (isinstance(updated_at, bool) or not isinstance(updated_at, int)
                or not 0 <= updated_at <= _MAX_SQLITE_INTEGER):
            raise RecoveryJournalError("Persisted execution update timestamp is invalid.")
        status = row["status"]
        generation = row["generation"]
        if status not in ("reserved", "completed", "blocked"):
            raise RecoveryJournalError("Persisted execution state is invalid.")
        if isinstance(generation, bool) or not isinstance(generation, int) or generation < 1:
            raise RecoveryJournalError("Persisted execution generation is invalid.")
        worker_id = row["worker_id"]
        lease_until = row["lease_until"]
        if status == "reserved":
            if (
                not isinstance(worker_id, str)
                or not _WORKER_ID.fullmatch(worker_id)
                or isinstance(lease_until, bool)
                or not isinstance(lease_until, int)
                or lease_until < 0
            ):
                raise RecoveryJournalError("Persisted execution lease state is invalid.")
        elif worker_id is not None or lease_until is not None:
            raise RecoveryJournalError("Persisted terminal execution has an active lease.")

    def claim(
        self, execution_id: str, container_id: str, worker_id: str, *,
        now_epoch: int, lease_seconds: int = 300,
    ) -> RecoveryClaim | None:
        self._validate(execution_id, container_id, worker_id)
        if isinstance(now_epoch, bool) or not isinstance(now_epoch, int) or not 0 <= now_epoch <= _MAX_SQLITE_INTEGER:
            raise RecoveryJournalError("now_epoch must be a non-negative SQLite INTEGER.")
        if isinstance(lease_seconds, bool) or not isinstance(lease_seconds, int) or not 30 <= lease_seconds <= 3600:
            raise RecoveryJournalError("lease_seconds must be between 30 and 3600.")
        if now_epoch > _MAX_SQLITE_INTEGER - lease_seconds:
            raise RecoveryJournalError("now_epoch plus lease_seconds exceeds SQLite INTEGER range.")
        try:
            self._db.execute("BEGIN IMMEDIATE")
            row = self._db.execute(
                "SELECT * FROM docker_recovery_executions WHERE execution_id=?",
                (execution_id,),
            ).fetchone()
            if row is not None:
                if row["container_id"] != container_id:
                    raise RecoveryJournalError("Execution ID is already bound to another container.")
                self._validate_persisted_execution(row)
                if row["status"] in ("completed", "blocked"):
                    self._db.execute("COMMIT")
                    return None
                if row["lease_until"] > now_epoch:
                    self._db.execute("COMMIT")
                    return None
                if row["generation"] >= _MAX_SQLITE_INTEGER:
                    raise RecoveryJournalError(
                        "Persisted execution generation cannot be incremented beyond SQLite INTEGER range."
                    )
                generation = row["generation"] + 1
                if row["worker_id"]:
                    self._append_event(
                        key=self._event_key(execution_id, row["generation"], "lease_expired"),
                        execution_id=execution_id, container_id=container_id,
                        event_type="lease_expired",
                        payload={"previous_worker": row["worker_id"], "generation": row["generation"]},
                        now_epoch=now_epoch,
                    )
                self._db.execute(
                    """UPDATE docker_recovery_executions
                       SET worker_id=?, lease_until=?, generation=?, updated_at=?
                       WHERE execution_id=?""",
                    (worker_id, now_epoch + lease_seconds, generation, now_epoch, execution_id),
                )
            else:
                generation = 1
                self._db.execute(
                    """INSERT INTO docker_recovery_executions
                       (execution_id,container_id,status,worker_id,lease_until,generation,updated_at)
                       VALUES(?,?,'reserved',?,?,?,?)""",
                    (execution_id, container_id, worker_id, now_epoch + lease_seconds, generation, now_epoch),
                )
            self._append_event(
                key=self._event_key(execution_id, generation, "reserved"),
                execution_id=execution_id, container_id=container_id,
                event_type="reserved",
                payload={"worker_id": worker_id, "generation": generation,
                         "lease_until": now_epoch + lease_seconds},
                now_epoch=now_epoch,
            )
            self._db.execute("COMMIT")
            return RecoveryClaim(execution_id, container_id, worker_id, generation,
                                 now_epoch + lease_seconds)
        except RecoveryJournalError:
            if self._db.in_transaction:
                self._db.execute("ROLLBACK")
            raise
        except sqlite3.Error as exc:
            if self._db.in_transaction:
                self._db.execute("ROLLBACK")
            raise RecoveryJournalError(f"Could not reserve recovery execution: {type(exc).__name__}") from exc

    def record(
        self, claim: RecoveryClaim, event_type: str, *,
        payload: Mapping[str, object], now_epoch: int,
    ) -> bool:
        if not isinstance(claim, RecoveryClaim):
            raise RecoveryJournalError("A valid recovery claim is required.")
        self._validate(claim.execution_id, claim.container_id, claim.worker_id)
        if event_type not in ("candidate_recorded", "rejected_recorded"):
            raise RecoveryJournalError("Only candidate/rejection evidence can be recorded through this method.")
        if not isinstance(payload, Mapping):
            raise RecoveryJournalError("Event payload must be a mapping.")
        key = self._event_key(claim.execution_id, claim.generation, event_type)
        try:
            self._db.execute("BEGIN IMMEDIATE")
            self._assert_live_claim(claim, now_epoch)
            inserted = self._append_event(
                key=key, execution_id=claim.execution_id, container_id=claim.container_id,
                event_type=event_type, payload=payload, now_epoch=now_epoch,
            )
            self._db.execute("COMMIT")
            return inserted
        except Exception:
            if self._db.in_transaction:
                self._db.execute("ROLLBACK")
            raise

    def finish(
        self, claim: RecoveryClaim, *, outcome: str, now_epoch: int,
        reason: str = "",
    ) -> bool:
        if not isinstance(claim, RecoveryClaim):
            raise RecoveryJournalError("A valid recovery claim is required.")
        if outcome not in ("completed", "blocked"):
            raise RecoveryJournalError("Outcome must be completed or blocked.")
        if isinstance(now_epoch, bool) or not isinstance(now_epoch, int) or not 0 <= now_epoch <= _MAX_SQLITE_INTEGER:
            raise RecoveryJournalError("now_epoch must be a non-negative SQLite INTEGER.")
        self._validate(claim.execution_id, claim.container_id, claim.worker_id)
        if not isinstance(reason, str) or len(reason) > 500:
            raise RecoveryJournalError("Reason must be a string of at most 500 characters.")
        try:
            self._db.execute("BEGIN IMMEDIATE")
            row = self._db.execute(
                "SELECT * FROM docker_recovery_executions WHERE execution_id=?",
                (claim.execution_id,),
            ).fetchone()
            if row is not None:
                self._validate_persisted_execution(row)
            if row is None or (
                row["container_id"] != claim.container_id
                or row["worker_id"] != claim.worker_id
                or row["generation"] != claim.generation
                or row["status"] != "reserved"
                or row["lease_until"] <= now_epoch
            ):
                raise RecoveryJournalError("Recovery claim is stale, expired, or no longer owned.")
            self._append_event(
                key=self._event_key(claim.execution_id, claim.generation, outcome),
                execution_id=claim.execution_id, container_id=claim.container_id,
                event_type=outcome, payload={"worker_id": claim.worker_id,
                    "generation": claim.generation, "reason": reason},
                now_epoch=now_epoch,
            )
            self._db.execute(
                """UPDATE docker_recovery_executions
                   SET status=?,worker_id=NULL,lease_until=NULL,updated_at=?
                   WHERE execution_id=? AND generation=?""",
                (outcome, now_epoch, claim.execution_id, claim.generation),
            )
            self._db.execute("COMMIT")
            return True
        except RecoveryJournalError:
            if self._db.in_transaction:
                self._db.execute("ROLLBACK")
            raise
        except sqlite3.Error as exc:
            if self._db.in_transaction:
                self._db.execute("ROLLBACK")
            raise RecoveryJournalError(f"Could not finish recovery execution: {type(exc).__name__}") from exc

    def _assert_live_claim(self, claim: RecoveryClaim, now_epoch: int) -> None:
        if isinstance(now_epoch, bool) or not isinstance(now_epoch, int) or not 0 <= now_epoch <= _MAX_SQLITE_INTEGER:
            raise RecoveryJournalError("now_epoch must be a non-negative SQLite INTEGER.")
        row = self._db.execute(
            "SELECT * FROM docker_recovery_executions WHERE execution_id=?",
            (claim.execution_id,),
        ).fetchone()
        if row is not None:
            self._validate_persisted_execution(row)
        if row is None or row["worker_id"] != claim.worker_id or row["generation"] != claim.generation or row["container_id"] != claim.container_id or row["status"] != "reserved" or row["lease_until"] <= now_epoch:
            raise RecoveryJournalError("Recovery claim is stale, expired, or no longer owned.")

    @staticmethod
    def _decode_event_payload(raw: str) -> Mapping[str, object]:
        """Validate persisted event JSON before exposing it to callers."""
        if not isinstance(raw, str):
            raise RecoveryJournalError("Persisted recovery event payload is not text.")
        try:
            if len(raw.encode("utf-8")) > 16_384:
                raise RecoveryJournalError(
                    "Persisted recovery event payload exceeds the 16 KiB limit."
                )

            def reject_duplicate_keys(pairs):
                result = {}
                for key, value in pairs:
                    if key in result:
                        raise ValueError("duplicate JSON object key")
                    result[key] = value
                return result

            def reject_nonstandard_constant(value):
                raise ValueError(f"non-standard JSON constant: {value}")

            payload = json.loads(
                raw,
                object_pairs_hook=reject_duplicate_keys,
                parse_constant=reject_nonstandard_constant,
            )
            if not isinstance(payload, dict):
                raise RecoveryJournalError(
                    "Persisted recovery event payload must be a JSON object."
                )
            canonical = json.dumps(
                payload, ensure_ascii=False, sort_keys=True,
                separators=(",", ":"), allow_nan=False,
            )
        except RecoveryJournalError:
            raise
        except (TypeError, ValueError, UnicodeError, RecursionError) as exc:
            raise RecoveryJournalError(
                "Persisted recovery event payload is malformed."
            ) from exc
        if canonical != raw:
            raise RecoveryJournalError(
                "Persisted recovery event payload is not canonical JSON."
            )
        return payload

    def get_execution(self, execution_id: str) -> RecoveryExecution | None:
        """Read one validated execution row without mutating journal state."""
        if not isinstance(execution_id, str) or not _EXECUTION_ID.fullmatch(execution_id):
            raise RecoveryJournalError("Invalid execution ID.")
        try:
            row = self._db.execute(
                "SELECT * FROM docker_recovery_executions WHERE execution_id=?",
                (execution_id,),
            ).fetchone()
            if row is None:
                return None
            self._validate_persisted_execution(row)
            return RecoveryExecution(
                execution_id=row["execution_id"],
                container_id=row["container_id"],
                status=row["status"],
                worker_id=row["worker_id"],
                lease_until=row["lease_until"],
                generation=row["generation"],
                updated_at=row["updated_at"],
            )
        except RecoveryJournalError:
            raise
        except sqlite3.Error as exc:
            raise RecoveryJournalError(
                f"Could not inspect recovery execution: {type(exc).__name__}"
            ) from exc

    def events(self, execution_id: str) -> tuple[RecoveryEvent, ...]:
        if not isinstance(execution_id, str) or not _EXECUTION_ID.fullmatch(execution_id):
            raise RecoveryJournalError("Invalid execution ID.")
        rows = self._db.execute(
            """SELECT * FROM docker_recovery_events WHERE execution_id=? ORDER BY event_id""",
            (execution_id,),
        ).fetchall()
        events = []
        for row in rows:
            event_id = row["event_id"]
            key = row["idempotency_key"]
            row_execution_id = row["execution_id"]
            container_id = row["container_id"]
            event_type = row["event_type"]
            occurred_at = row["occurred_at"]
            if (isinstance(event_id, bool) or not isinstance(event_id, int) or event_id < 1
                    or not isinstance(key, str) or not re.fullmatch(r"[0-9a-f]{64}", key)
                    or row_execution_id != execution_id
                    or not isinstance(row_execution_id, str)
                    or not _EXECUTION_ID.fullmatch(row_execution_id)
                    or not isinstance(container_id, str) or not _CONTAINER_ID.fullmatch(container_id)
                    or not isinstance(event_type, str) or event_type not in _EVENT_TYPES
                    or isinstance(occurred_at, bool) or not isinstance(occurred_at, int)
                    or not 0 <= occurred_at <= _MAX_SQLITE_INTEGER):
                raise RecoveryJournalError("Persisted recovery event metadata is invalid.")
            events.append(RecoveryEvent(
                event_id, key, row_execution_id, container_id, event_type,
                self._decode_event_payload(row["payload_json"]), occurred_at,
            ))
        return tuple(events)

    def close(self) -> None:
        self._db.close()

    def __enter__(self) -> "SQLiteDockerRecoveryJournal":
        return self

    def __exit__(self, exc_type, exc, traceback) -> None:
        self.close()
