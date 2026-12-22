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
from threading import Lock
from typing import Mapping

_EXECUTION_ID = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")
_CONTAINER_ID = re.compile(r"^[0-9a-f]{64}$")
_WORKER_ID = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$")
_INITIALIZE_LOCK = Lock()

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
        try:
            # SQLite's journal_mode transition takes a database-wide lock. Serialize
            # first-open/schema initialization within this process so two workers
            # opening the same fresh file cannot race the WAL pragma.
            with _INITIALIZE_LOCK:
                self._db = sqlite3.connect(self.db_path, timeout=10, isolation_level=None)
                self._db.row_factory = sqlite3.Row
                self._db.execute("PRAGMA busy_timeout=10000")
                current_mode = self._db.execute("PRAGMA journal_mode").fetchone()[0]
                if str(current_mode).lower() != "wal":
                    self._db.execute("PRAGMA journal_mode=WAL")
                self._db.execute("PRAGMA synchronous=FULL")
                self._db.executescript("""
                CREATE TABLE IF NOT EXISTS docker_recovery_executions (
                    execution_id TEXT PRIMARY KEY,
                    container_id TEXT NOT NULL,
                    status TEXT NOT NULL CHECK(status IN ('reserved','completed','blocked')),
                    worker_id TEXT,
                    lease_until INTEGER,
                    generation INTEGER NOT NULL CHECK(generation >= 1),
                    updated_at INTEGER NOT NULL
                );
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
                );
                CREATE INDEX IF NOT EXISTS idx_docker_recovery_events_execution
                    ON docker_recovery_events(execution_id, event_id);
                CREATE TRIGGER IF NOT EXISTS docker_recovery_events_no_update
                    BEFORE UPDATE ON docker_recovery_events
                    BEGIN SELECT RAISE(ABORT, 'recovery events are append-only'); END;
                CREATE TRIGGER IF NOT EXISTS docker_recovery_events_no_delete
                    BEFORE DELETE ON docker_recovery_events
                    BEGIN SELECT RAISE(ABORT, 'recovery events are append-only'); END;
                """)
        except sqlite3.Error as exc:
            db = getattr(self, "_db", None)
            if db is not None:
                db.close()
            raise RecoveryJournalError(f"Could not initialize recovery journal: {type(exc).__name__}") from exc

    @staticmethod
    def _validate(execution_id: str, container_id: str, worker_id: str) -> None:
        if not isinstance(execution_id, str) or not _EXECUTION_ID.fullmatch(execution_id):
            raise RecoveryJournalError("Invalid execution ID.")
        if not isinstance(container_id, str) or not _CONTAINER_ID.fullmatch(container_id):
            raise RecoveryJournalError("A canonical full container ID is required.")
        if not isinstance(worker_id, str) or not _WORKER_ID.fullmatch(worker_id):
            raise RecoveryJournalError("Invalid recovery worker ID.")

    @classmethod
    def _validate_claim(cls, claim: RecoveryClaim) -> None:
        if not isinstance(claim, RecoveryClaim):
            raise RecoveryJournalError("A valid recovery claim is required.")
        cls._validate(claim.execution_id, claim.container_id, claim.worker_id)
        if isinstance(claim.generation, bool) or not isinstance(claim.generation, int) or claim.generation < 1:
            raise RecoveryJournalError("Recovery claim generation must be a positive integer.")
        if isinstance(claim.lease_until, bool) or not isinstance(claim.lease_until, int) or claim.lease_until < 0:
            raise RecoveryJournalError("Recovery claim lease deadline must be a non-negative integer.")

    @staticmethod
    def _assert_persisted_claim_matches(row, claim: RecoveryClaim, now_epoch: int) -> None:
        """Reject malformed persisted lease fields before comparing or mutating them."""
        if row is None:
            raise RecoveryJournalError("Recovery claim is stale, expired, or no longer owned.")
        worker_id = row["worker_id"]
        generation = row["generation"]
        lease_until = row["lease_until"]
        if (
            row["status"] != "reserved"
            or row["container_id"] != claim.container_id
            or not isinstance(worker_id, str)
            or not _WORKER_ID.fullmatch(worker_id)
            or isinstance(generation, bool)
            or not isinstance(generation, int)
            or generation < 1
            or isinstance(lease_until, bool)
            or not isinstance(lease_until, int)
            or lease_until < 0
        ):
            raise RecoveryJournalError(
                "Persisted recovery lease is malformed; operator review is required."
            )
        if (
            worker_id != claim.worker_id
            or generation != claim.generation
            or lease_until != claim.lease_until
            or lease_until <= now_epoch
        ):
            raise RecoveryJournalError("Recovery claim is stale, expired, or no longer owned.")

    @staticmethod
    def _event_key(execution_id: str, generation: int, event_type: str) -> str:
        raw = f"{execution_id}:{generation}:{event_type}".encode("utf-8")
        return hashlib.sha256(raw).hexdigest()

    def _append_event(
        self, *, key: str, execution_id: str, container_id: str,
        event_type: str, payload: Mapping[str, object], now_epoch: int,
    ) -> bool:
        encoded = json.dumps(dict(payload), ensure_ascii=False, sort_keys=True,
                             separators=(",", ":"), allow_nan=False)
        if len(encoded.encode("utf-8")) > 16_384:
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

    def claim(
        self, execution_id: str, container_id: str, worker_id: str, *,
        now_epoch: int, lease_seconds: int = 300,
    ) -> RecoveryClaim | None:
        self._validate(execution_id, container_id, worker_id)
        if isinstance(now_epoch, bool) or not isinstance(now_epoch, int) or now_epoch < 0:
            raise RecoveryJournalError("now_epoch must be a non-negative integer.")
        if isinstance(lease_seconds, bool) or not isinstance(lease_seconds, int) or not 30 <= lease_seconds <= 3600:
            raise RecoveryJournalError("lease_seconds must be between 30 and 3600.")
        try:
            self._db.execute("BEGIN IMMEDIATE")
            row = self._db.execute(
                "SELECT * FROM docker_recovery_executions WHERE execution_id=?",
                (execution_id,),
            ).fetchone()
            if row is not None:
                if row["container_id"] != container_id:
                    raise RecoveryJournalError("Execution ID is already bound to another container.")
                if row["status"] in ("completed", "blocked"):
                    self._db.execute("COMMIT")
                    return None
                if row["status"] != "reserved":
                    raise RecoveryJournalError("Persisted recovery execution has an invalid status.")
                persisted_generation = row["generation"]
                persisted_lease = row["lease_until"]
                persisted_worker = row["worker_id"]
                if (isinstance(persisted_generation, bool)
                        or not isinstance(persisted_generation, int)
                        or persisted_generation < 1
                        or isinstance(persisted_lease, bool)
                        or not isinstance(persisted_lease, int)
                        or persisted_lease < 0
                        or not isinstance(persisted_worker, str)
                        or not _WORKER_ID.fullmatch(persisted_worker)):
                    raise RecoveryJournalError(
                        "Persisted recovery lease is malformed; operator review is required."
                    )
                if persisted_lease > now_epoch:
                    self._db.execute("COMMIT")
                    return None
                generation = persisted_generation + 1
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
        self._validate_claim(claim)
        if event_type not in ("candidate_recorded", "rejected_recorded"):
            raise RecoveryJournalError("Only candidate/rejection evidence can be recorded through this method.")
        if not isinstance(payload, Mapping):
            raise RecoveryJournalError("Event payload must be a mapping.")
        event_payload = dict(payload)
        for reserved_field, expected_value in (
            ("generation", claim.generation),
            ("worker_id", claim.worker_id),
        ):
            if reserved_field in event_payload and event_payload[reserved_field] != expected_value:
                raise RecoveryJournalError(
                    f"Event payload cannot override journal-owned {reserved_field}."
                )
            event_payload[reserved_field] = expected_value
        key = self._event_key(claim.execution_id, claim.generation, event_type)
        try:
            self._db.execute("BEGIN IMMEDIATE")
            self._assert_live_claim(claim, now_epoch)
            inserted = self._append_event(
                key=key, execution_id=claim.execution_id, container_id=claim.container_id,
                event_type=event_type, payload=event_payload, now_epoch=now_epoch,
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
        if not isinstance(outcome, str) or outcome not in ("completed", "blocked"):
            raise RecoveryJournalError("Outcome must be completed or blocked.")
        if isinstance(now_epoch, bool) or not isinstance(now_epoch, int) or now_epoch < 0:
            raise RecoveryJournalError("now_epoch must be a non-negative integer.")
        self._validate_claim(claim)
        if not isinstance(reason, str) or len(reason) > 500:
            raise RecoveryJournalError("Reason must be a string of at most 500 characters.")
        try:
            self._db.execute("BEGIN IMMEDIATE")
            row = self._db.execute(
                "SELECT * FROM docker_recovery_executions WHERE execution_id=?",
                (claim.execution_id,),
            ).fetchone()
            self._assert_persisted_claim_matches(row, claim, now_epoch)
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
        if isinstance(now_epoch, bool) or not isinstance(now_epoch, int) or now_epoch < 0:
            raise RecoveryJournalError("now_epoch must be a non-negative integer.")
        row = self._db.execute(
            "SELECT worker_id,lease_until,generation,status,container_id FROM docker_recovery_executions WHERE execution_id=?",
            (claim.execution_id,),
        ).fetchone()
        self._assert_persisted_claim_matches(row, claim, now_epoch)

    def events(self, execution_id: str) -> tuple[RecoveryEvent, ...]:
        if not isinstance(execution_id, str) or not _EXECUTION_ID.fullmatch(execution_id):
            raise RecoveryJournalError("Invalid execution ID.")
        rows = self._db.execute(
            """SELECT * FROM docker_recovery_events WHERE execution_id=? ORDER BY event_id""",
            (execution_id,),
        ).fetchall()
        return tuple(RecoveryEvent(
            row["event_id"], row["idempotency_key"], row["execution_id"],
            row["container_id"], row["event_type"], json.loads(row["payload_json"]),
            row["occurred_at"],
        ) for row in rows)

    def close(self) -> None:
        self._db.close()

    def __enter__(self) -> "SQLiteDockerRecoveryJournal":
        return self

    def __exit__(self, exc_type, exc, traceback) -> None:
        self.close()
