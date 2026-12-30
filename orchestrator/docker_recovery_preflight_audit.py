"""Append-only audit records for Docker recovery preflight attempts."""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
import hashlib
import json
import re
from pathlib import Path
import sqlite3
import time

from .docker_execution_reconciliation import (
    RunningContainerAssessment,
    RunningContainerRecoveryPlan,
)
from .docker_recovery_approval import build_docker_recovery_approval_scope
from .docker_recovery_preflight import (
    DockerRecoveryPreflightError,
    DockerRecoveryPreflightResult,
    consume_docker_recovery_preflight,
)
from .task_queue import SQLiteTaskQueue


_ATTEMPT_ID = re.compile(r"^[0-9a-f]{32}$")


def _normalize_schema_sql(sql: str | None) -> str:
    return "".join(
        ch for ch in (sql or "").lower()
        if not ch.isspace() and ch not in '"`[]'
    )


class DockerRecoveryPreflightAuditError(RuntimeError):
    """Raised when a preflight attempt cannot be durably audited."""


@dataclass(frozen=True)
class DockerRecoveryPreflightAuditEvent:
    event_id: int
    attempt_id: str
    outcome: str
    scope_digest: str
    evidence_digest: str
    reason: str | None
    recorded_at: int


class SQLiteDockerRecoveryPreflightAuditJournal:
    """Append-only journal for both successful and rejected preflight attempts."""

    def __init__(self, db_path: str | Path):
        self._closed = False
        if not isinstance(db_path, (str, Path)) or not str(db_path).strip():
            raise DockerRecoveryPreflightAuditError("An explicit preflight audit database path is required.")
        if str(db_path).strip().lower() == ":memory:":
            raise DockerRecoveryPreflightAuditError(
                "The Docker recovery preflight audit journal requires a durable file-backed database."
            )
        try:
            database_path = Path(db_path)
            preexisting_nonempty_file = (
                database_path.exists() and database_path.stat().st_size > 0
            )
            self._db = sqlite3.connect(str(db_path), timeout=10)
            self._db.row_factory = sqlite3.Row
            self._db.execute("PRAGMA busy_timeout=10000")
            journal_mode = self._enable_wal_mode()
            if str(journal_mode).lower() != "wal":
                raise DockerRecoveryPreflightAuditError(
                    "The Docker recovery preflight audit database must support WAL mode."
                )
            self._db.execute("PRAGMA synchronous=FULL")
            synchronous = self._db.execute("PRAGMA synchronous").fetchone()[0]
            if synchronous != 2:
                raise DockerRecoveryPreflightAuditError(
                    "The Docker recovery preflight audit database must use FULL synchronous durability."
                )
            # Serialize first-open initialization across independent processes.
            # The lock must cover both the emptiness check and every DDL statement;
            # otherwise a second opener can observe a partially initialized schema.
            self._db.execute("BEGIN IMMEDIATE")
            existing_schema_object = self._db.execute(
                "SELECT 1 FROM sqlite_master WHERE name NOT LIKE 'sqlite_%' LIMIT 1"
            ).fetchone()
            if existing_schema_object is None and preexisting_nonempty_file:
                raise DockerRecoveryPreflightAuditError(
                    "Existing Docker recovery preflight database has no journal schema."
                )
            if existing_schema_object is None:
                statements = (
                    """CREATE TABLE docker_recovery_preflight_events (
                        event_id INTEGER PRIMARY KEY AUTOINCREMENT,
                        attempt_id TEXT NOT NULL UNIQUE CHECK(length(attempt_id)=32),
                        outcome TEXT NOT NULL CHECK(outcome IN ('success','rejected')),
                        scope_digest TEXT NOT NULL CHECK(length(scope_digest)=64),
                        evidence_digest TEXT NOT NULL CHECK(length(evidence_digest)=64),
                        event_json TEXT NOT NULL,
                        reason TEXT,
                        recorded_at INTEGER NOT NULL
                    )""",
                    """CREATE TABLE docker_recovery_preflight_attempts (
                        attempt_id TEXT PRIMARY KEY CHECK(length(attempt_id)=32),
                        scope_digest TEXT NOT NULL CHECK(length(scope_digest)=64),
                        state TEXT NOT NULL CHECK(state IN ('in_progress','completed')),
                        reserved_at INTEGER NOT NULL,
                        completed_event_id INTEGER,
                        CHECK(
                            (state='in_progress' AND completed_event_id IS NULL)
                            OR (state='completed' AND completed_event_id IS NOT NULL)
                        )
                    )""",
                    """CREATE TRIGGER docker_recovery_preflight_no_update
                    BEFORE UPDATE ON docker_recovery_preflight_events
                    BEGIN SELECT RAISE(ABORT, 'Docker recovery preflight journal is append-only'); END""",
                    """CREATE TRIGGER docker_recovery_preflight_no_delete
                    BEFORE DELETE ON docker_recovery_preflight_events
                    BEGIN SELECT RAISE(ABORT, 'Docker recovery preflight journal is append-only'); END""",
                    """CREATE TRIGGER docker_recovery_preflight_attempts_no_delete
                    BEFORE DELETE ON docker_recovery_preflight_attempts
                    BEGIN SELECT RAISE(ABORT, 'Docker recovery preflight attempt reservations cannot be deleted'); END""",
                    """CREATE TRIGGER docker_recovery_preflight_attempts_transition
                    BEFORE UPDATE ON docker_recovery_preflight_attempts
                    WHEN OLD.attempt_id != NEW.attempt_id
                      OR OLD.scope_digest != NEW.scope_digest
                      OR OLD.reserved_at != NEW.reserved_at
                      OR OLD.state != 'in_progress'
                      OR NEW.state != 'completed'
                      OR OLD.completed_event_id IS NOT NULL
                      OR NEW.completed_event_id IS NULL
                      OR NOT EXISTS (
                          SELECT 1 FROM docker_recovery_preflight_events
                          WHERE event_id=NEW.completed_event_id
                            AND attempt_id=OLD.attempt_id
                            AND scope_digest=OLD.scope_digest
                      )
                    BEGIN SELECT RAISE(ABORT, 'Invalid Docker recovery preflight attempt transition'); END""",
                )
                for statement in statements:
                    self._db.execute(statement)
            self._db.commit()
            self._verify_schema()
            # Run SQLite's full physical/index integrity audit after the journal's
            # typed checks, so malformed persisted rows retain their precise
            # fail-closed diagnostics instead of being masked by CHECK violations.
            integrity_rows = self._db.execute("PRAGMA integrity_check").fetchall()
            if len(integrity_rows) != 1 or integrity_rows[0][0] != "ok":
                raise DockerRecoveryPreflightAuditError(
                    "The Docker recovery preflight audit database failed SQLite integrity validation."
                )
        except (sqlite3.Error, OSError, DockerRecoveryPreflightAuditError) as exc:
            connection = getattr(self, "_db", None)
            if connection is not None:
                try:
                    connection.close()
                except sqlite3.Error:
                    pass
            if isinstance(exc, DockerRecoveryPreflightAuditError):
                raise
            raise DockerRecoveryPreflightAuditError(
                f"Could not initialize Docker recovery preflight journal: {type(exc).__name__}"
            ) from exc

    def _enable_wal_mode(self) -> str:
        # SQLite may return SQLITE_BUSY immediately for journal_mode changes
        # while another process is initializing the same new database.
        # Retry only lock contention; fail closed for all other errors.
        deadline = time.monotonic() + 10
        while True:
            try:
                return str(self._db.execute("PRAGMA journal_mode=WAL").fetchone()[0])
            except sqlite3.OperationalError as exc:
                message = str(exc).lower()
                if "locked" not in message and "busy" not in message:
                    raise
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise
                time.sleep(min(0.05, remaining))

    def _verify_schema(self) -> None:
        expected_objects = {
            "docker_recovery_preflight_events",
            "docker_recovery_preflight_attempts",
            "docker_recovery_preflight_no_update",
            "docker_recovery_preflight_no_delete",
            "docker_recovery_preflight_attempts_no_delete",
            "docker_recovery_preflight_attempts_transition",
        }
        actual_objects = {
            row["name"] for row in self._db.execute(
                "SELECT name FROM sqlite_master WHERE name NOT LIKE 'sqlite_%'"
            ).fetchall()
        }
        if actual_objects != expected_objects:
            raise DockerRecoveryPreflightAuditError(
                "Existing preflight audit database has unexpected or missing schema objects."
            )
r recovery preflight attempts."""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
import hashlib
import json
import re
from pathlib import Path
import sqlite3
import time

from .docker_execution_reconciliation import (
    RunningContainerAssessment,
    RunningContainerRecoveryPlan,
)
from .docker_recovery_approval import build_docker_recovery_approval_scope
from .docker_recovery_preflight import (
    DockerRecoveryPreflightError,
    DockerRecoveryPreflightResult,
    consume_docker_recovery_preflight,
)
from .task_queue import SQLiteTaskQueue


_ATTEMPT_ID = re.compile(r"^[0-9a-f]{32}$")


def _normalize_schema_sql(sql: str | None) -> str:
    return "".join(
        ch for ch in (sql or "").lower()
        if not ch.isspace() and ch not in '"`[]'
    )


class DockerRecoveryPreflightAuditError(RuntimeError):
    """Raised when a preflight attempt cannot be durably audited."""


@dataclass(frozen=True)
class DockerRecoveryPreflightAuditEvent:
    event_id: int
    attempt_id: str
    outcome: str
    scope_digest: str
    evidence_digest: str
    reason: str | None
    recorded_at: int


class SQLiteDockerRecoveryPreflightAuditJournal:
    """Append-only journal for both successful and rejected preflight attempts."""

    def __init__(self, db_path: str | Path):
        self._closed = False
        if not isinstance(db_path, (str, Path)) or not str(db_path).strip():
            raise DockerRecoveryPreflightAuditError("An explicit preflight audit database path is required.")
        if str(db_path).strip().lower() == ":memory:":
            raise DockerRecoveryPreflightAuditError(
                "The Docker recovery preflight audit journal requires a durable file-backed database."
            )
        try:
            database_path = Path(db_path)
            preexisting_nonempty_file = (
                database_path.exists() and database_path.stat().st_size > 0
            )
            self._db = sqlite3.connect(str(db_path), timeout=10)
            self._db.row_factory = sqlite3.Row
            self._db.execute("PRAGMA busy_timeout=10000")
            journal_mode = self._enable_wal_mode()
            if str(journal_mode).lower() != "wal":
                raise DockerRecoveryPreflightAuditError(
                    "The Docker recovery preflight audit database must support WAL mode."
                )
            self._db.execute("PRAGMA synchronous=FULL")
            synchronous = self._db.execute("PRAGMA synchronous").fetchone()[0]
            if synchronous != 2:
                raise DockerRecoveryPreflightAuditError(
                    "The Docker recovery preflight audit database must use FULL synchronous durability."
                )
            # Serialize first-open initialization across independent processes.
            # The lock must cover both the emptiness check and every DDL statement;
            # otherwise a second opener can observe a partially initialized schema.
            self._db.execute("BEGIN IMMEDIATE")
            existing_schema_object = self._db.execute(
                "SELECT 1 FROM sqlite_master WHERE name NOT LIKE 'sqlite_%' LIMIT 1"
            ).fetchone()
            if existing_schema_object is None and preexisting_nonempty_file:
                raise DockerRecoveryPreflightAuditError(
                    "Existing Docker recovery preflight database has no journal schema."
                )
            if existing_schema_object is None:
                statements = (
                    """CREATE TABLE docker_recovery_preflight_events (
                        event_id INTEGER PRIMARY KEY AUTOINCREMENT,
                        attempt_id TEXT NOT NULL UNIQUE CHECK(length(attempt_id)=32),
                        outcome TEXT NOT NULL CHECK(outcome IN ('success','rejected')),
                        scope_digest TEXT NOT NULL CHECK(length(scope_digest)=64),
                        evidence_digest TEXT NOT NULL CHECK(length(evidence_digest)=64),
                        event_json TEXT NOT NULL,
                        reason TEXT,
                        recorded_at INTEGER NOT NULL
                    )""",
                    """CREATE TABLE docker_recovery_preflight_attempts (
                        attempt_id TEXT PRIMARY KEY CHECK(length(attempt_id)=32),
                        scope_digest TEXT NOT NULL CHECK(length(scope_digest)=64),
                        state TEXT NOT NULL CHECK(state IN ('in_progress','completed')),
                        reserved_at INTEGER NOT NULL,
                        completed_event_id INTEGER,
                        CHECK(
                            (state='in_progress' AND completed_event_id IS NULL)
                            OR (state='completed' AND completed_event_id IS NOT NULL)
                        )
                    )""",
                    """CREATE TRIGGER docker_recovery_preflight_no_update
                    BEFORE UPDATE ON docker_recovery_preflight_events
                    BEGIN SELECT RAISE(ABORT, 'Docker recovery preflight journal is append-only'); END""",
                    """CREATE TRIGGER docker_recovery_preflight_no_delete
                    BEFORE DELETE ON docker_recovery_preflight_events
                    BEGIN SELECT RAISE(ABORT, 'Docker recovery preflight journal is append-only'); END""",
                    """CREATE TRIGGER docker_recovery_preflight_attempts_no_delete
                    BEFORE DELETE ON docker_recovery_preflight_attempts
                    BEGIN SELECT RAISE(ABORT, 'Docker recovery preflight attempt reservations cannot be deleted'); END""",
                    """CREATE TRIGGER docker_recovery_preflight_attempts_transition
                    BEFORE UPDATE ON docker_recovery_preflight_attempts
                    WHEN OLD.attempt_id != NEW.attempt_id
                      OR OLD.scope_digest != NEW.scope_digest
                      OR OLD.reserved_at != NEW.reserved_at
                      OR OLD.state != 'in_progress'
                      OR NEW.state != 'completed'
                      OR OLD.completed_event_id IS NOT NULL
                      OR NEW.completed_event_id IS NULL
                      OR NOT EXISTS (
                          SELECT 1 FROM docker_recovery_preflight_events
                          WHERE event_id=NEW.completed_event_id
                            AND attempt_id=OLD.attempt_id
                            AND scope_digest=OLD.scope_digest
                      )
                    BEGIN SELECT RAISE(ABORT, 'Invalid Docker recovery preflight attempt transition'); END""",
                )
                for statement in statements:
                    self._db.execute(statement)
            self._db.commit()
            self._verify_schema()
            # Run SQLite's full physical/index integrity audit after the journal's
            # typed checks, so malformed persisted rows retain their precise
            # fail-closed diagnostics instead of being masked by CHECK violations.
            integrity_rows = self._db.execute("PRAGMA integrity_check").fetchall()
            if len(integrity_rows) != 1 or integrity_rows[0][0] != "ok":
                raise DockerRecoveryPreflightAuditError(
                    "The Docker recovery preflight audit database failed SQLite integrity validation."
                )
        except (sqlite3.Error, OSError, DockerRecoveryPreflightAuditError) as exc:
            connection = getattr(self, "_db", None)
            if connection is not None:
                try:
                    connection.close()
                except sqlite3.Error:
                    pass
            if isinstance(exc, DockerRecoveryPreflightAuditError):
                raise
            raise DockerRecoveryPreflightAuditError(
                f"Could not initialize Docker recovery preflight journal: {type(exc).__name__}"
            ) from exc

    def _enable_wal_mode(self) -> str:
        # SQLite may return SQLITE_BUSY immediately for journal_mode changes
        # while another process is initializing the same new database.
        # Retry only lock contention; fail closed for all other errors.
        deadline = time.monotonic() + 10
        while True:
            try:
                return str(self._db.execute("PRAGMA journal_mode=WAL").fetchone()[0])
            except sqlite3.OperationalError as exc:
                message = str(exc).lower()
                if "locked" not in message and "busy" not in message:
                    raise
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise
                time.sleep(min(0.05, remaining))

    def _verify_schema(self) -> None:
        expected_columns = {
            "event_id", "attempt_id", "outcome", "scope_digest",
            "evidence_digest", "event_json", "reason", "recorded_at",
        }
        column_rows = self._db.execute(
            "PRAGMA table_info(docker_recovery_preflight_events)"
        ).fetchall()
        columns = {row["name"] for row in column_rows}
        if columns != expected_columns:
            raise DockerRecoveryPreflightAuditError(
                "Existing preflight audit table has an incompatible schema."
            )

        expected_specs = {
            "event_id": ("INTEGER", 0, 1),
            "attempt_id": ("TEXT", 1, 0),
            "outcome": ("TEXT", 1, 0),
            "scope_digest": ("TEXT", 1, 0),
            "evidence_digest": ("TEXT", 1, 0),
            "event_json": ("TEXT", 1, 0),
            "reason": ("TEXT", 0, 0),
            "recorded_at": ("INTEGER", 1, 0),
        }
        actual_specs = {
            row["name"]: (row["type"].upper(), row["notnull"], row["pk"])
            for row in column_rows
        }
        if actual_specs != expected_specs:
            raise DockerRecoveryPreflightAuditError(
                "Existing preflight audit table has incompatible column types or nullability."
            )

        table = self._db.execute(
            "SELECT sql FROM sqlite_master WHERE type='table' AND name=?",
            ("docker_recovery_preflight_events",),
        ).fetchone()
        table_sql = _normalize_schema_sql(table["sql"] if table else None)
        expected_event_sql = _normalize_schema_sql("""
            CREATE TABLE docker_recovery_preflight_events (
                event_id INTEGER PRIMARY KEY AUTOINCREMENT,
                attempt_id TEXT NOT NULL UNIQUE CHECK(length(attempt_id)=32),
                outcome TEXT NOT NULL CHECK(outcome IN ('success','rejected')),
                scope_digest TEXT NOT NULL CHECK(length(scope_digest)=64),
                evidence_digest TEXT NOT NULL CHECK(length(evidence_digest)=64),
                event_json TEXT NOT NULL,
                reason TEXT,
                recorded_at INTEGER NOT NULL
            )
        """)
        if table_sql != expected_event_sql:
            raise DockerRecoveryPreflightAuditError(
                "Existing preflight audit table has an incompatible definition."
            )

        def index_signatures(table_name: str) -> list[tuple]:
            signatures = []
            for index in self._db.execute(
                f"PRAGMA index_list({table_name})"
            ).fetchall():
                columns = tuple(
                    row["name"] for row in self._db.execute(
                        "SELECT name FROM pragma_index_info(?) ORDER BY seqno",
                        (index["name"],),
                    ).fetchall()
                )
                signatures.append((
                    bool(index["unique"]),
                    index["origin"],
                    bool(index["partial"]),
                    columns,
                ))
            return sorted(signatures)

        if index_signatures("docker_recovery_preflight_events") != [
            (True, "u", False, ("attempt_id",))
        ]:
            raise DockerRecoveryPreflightAuditError(
                "Existing preflight audit table has missing or unexpected indexes."
            )

        triggers = {
            row["name"]: _normalize_schema_sql(row["sql"])
            for row in self._db.execute(
                "SELECT name,sql FROM sqlite_master WHERE type='trigger' "
                "AND tbl_name='docker_recovery_preflight_events'"
            ).fetchall()
        }
        expected_event_triggers = {
            "docker_recovery_preflight_no_update": _normalize_schema_sql("""
                CREATE TRIGGER docker_recovery_preflight_no_update
                BEFORE UPDATE ON docker_recovery_preflight_events
                BEGIN SELECT RAISE(ABORT, 'Docker recovery preflight journal is append-only'); END
            """),
            "docker_recovery_preflight_no_delete": _normalize_schema_sql("""
                CREATE TRIGGER docker_recovery_preflight_no_delete
                BEFORE DELETE ON docker_recovery_preflight_events
                BEGIN SELECT RAISE(ABORT, 'Docker recovery preflight journal is append-only'); END
            """),
        }
        if set(triggers) != set(expected_event_triggers):
            raise DockerRecoveryPreflightAuditError(
                "Preflight audit table has unexpected or missing triggers."
            )
        for name, expected_sql in expected_event_triggers.items():
            if triggers.get(name) != expected_sql:
                raise DockerRecoveryPreflightAuditError(
                    "Preflight audit append-only trigger is missing or incompatible."
                )

        reservation_columns = self._db.execute(
            "PRAGMA table_info(docker_recovery_preflight_attempts)"
        ).fetchall()
        reservation_specs = {
            "attempt_id": ("TEXT", 0, 1),
            "scope_digest": ("TEXT", 1, 0),
            "state": ("TEXT", 1, 0),
            "reserved_at": ("INTEGER", 1, 0),
            "completed_event_id": ("INTEGER", 0, 0),
        }
        actual_reservation_specs = {
            row["name"]: (row["type"].upper(), row["notnull"], row["pk"])
            for row in reservation_columns
        }
        if actual_reservation_specs != reservation_specs:
            raise DockerRecoveryPreflightAuditError(
                "Existing preflight attempt reservation table has an incompatible schema."
            )
        reservation_table = self._db.execute(
            "SELECT sql FROM sqlite_master WHERE type='table' AND name=?",
            ("docker_recovery_preflight_attempts",),
        ).fetchone()
        reservation_sql = "".join(
            ch for ch in ((reservation_table["sql"] or "").lower() if reservation_table else "")
            if not ch.isspace() and ch not in '"`[]'
        )
        expected_reservation_sql = _normalize_schema_sql("""
            CREATE TABLE docker_recovery_preflight_attempts (
                attempt_id TEXT PRIMARY KEY CHECK(length(attempt_id)=32),
                scope_digest TEXT NOT NULL CHECK(length(scope_digest)=64),
                state TEXT NOT NULL CHECK(state IN ('in_progress','completed')),
                reserved_at INTEGER NOT NULL,
                completed_event_id INTEGER,
                CHECK(
                    (state='in_progress' AND completed_event_id IS NULL)
                    OR (state='completed' AND completed_event_id IS NOT NULL)
                )
            )
        """)
        if reservation_sql != expected_reservation_sql:
            raise DockerRecoveryPreflightAuditError(
                "Existing preflight attempt reservation table has an incompatible definition."
            )

        if index_signatures("docker_recovery_preflight_attempts") != [
            (True, "pk", False, ("attempt_id",))
        ]:
            raise DockerRecoveryPreflightAuditError(
                "Existing preflight attempt reservation table has missing or unexpected indexes."
            )
        reservation_triggers = {
            row["name"]: _normalize_schema_sql(row["sql"])
            for row in self._db.execute(
                "SELECT name,sql FROM sqlite_master WHERE type='trigger' "
                "AND tbl_name='docker_recovery_preflight_attempts'"
            ).fetchall()
        }
        expected_reservation_triggers = {
            "docker_recovery_preflight_attempts_no_delete": _normalize_schema_sql("""
                CREATE TRIGGER docker_recovery_preflight_attempts_no_delete
                BEFORE DELETE ON docker_recovery_preflight_attempts
                BEGIN SELECT RAISE(ABORT, 'Docker recovery preflight attempt reservations cannot be deleted'); END
            """),
            "docker_recovery_preflight_attempts_transition": _normalize_schema_sql("""
                CREATE TRIGGER docker_recovery_preflight_attempts_transition
                BEFORE UPDATE ON docker_recovery_preflight_attempts
                WHEN OLD.attempt_id != NEW.attempt_id
                  OR OLD.scope_digest != NEW.scope_digest
                  OR OLD.reserved_at != NEW.reserved_at
                  OR OLD.state != 'in_progress'
                  OR NEW.state != 'completed'
                  OR OLD.completed_event_id IS NOT NULL
                  OR NEW.completed_event_id IS NULL
                  OR NOT EXISTS (
                      SELECT 1 FROM docker_recovery_preflight_events
                      WHERE event_id=NEW.completed_event_id
                        AND attempt_id=OLD.attempt_id
                        AND scope_digest=OLD.scope_digest
                  )
                BEGIN SELECT RAISE(ABORT, 'Invalid Docker recovery preflight attempt transition'); END
            """),
        }
        if set(reservation_triggers) != set(expected_reservation_triggers):
            raise DockerRecoveryPreflightAuditError(
                "Preflight attempt reservation table has unexpected or missing triggers."
            )
        for name, expected_sql in expected_reservation_triggers.items():
            if reservation_triggers.get(name) != expected_sql:
                raise DockerRecoveryPreflightAuditError(
                    "Preflight attempt reservation trigger is missing or incompatible."
                )

        reservation_rows = self._db.execute("""
            SELECT
                a.attempt_id, a.scope_digest, a.state, a.reserved_at,
                a.completed_event_id, e.event_id AS matching_event_id,
                e.scope_digest AS matching_scope_digest
            FROM docker_recovery_preflight_attempts AS a
            LEFT JOIN docker_recovery_preflight_events AS e
              ON e.attempt_id = a.attempt_id
            ORDER BY a.attempt_id
        """)
        for reservation in reservation_rows:
            attempt_id = reservation["attempt_id"]
            scope_digest = reservation["scope_digest"]
            state = reservation["state"]
            reserved_at = reservation["reserved_at"]
            completed_event_id = reservation["completed_event_id"]
            matching_event_id = reservation["matching_event_id"]
            matching_scope_digest = reservation["matching_scope_digest"]
            valid_identity = (
                isinstance(attempt_id, str)
                and _ATTEMPT_ID.fullmatch(attempt_id) is not None
                and isinstance(scope_digest, str)
                and re.fullmatch(r"[0-9a-f]{64}", scope_digest) is not None
            )
            valid_timestamp = (
                isinstance(reserved_at, int)
                and not isinstance(reserved_at, bool)
                and reserved_at >= 0
            )
            valid_state = (
                (state == "in_progress"
                 and completed_event_id is None
                 and matching_event_id is None)
                or (
                    state == "completed"
                    and isinstance(completed_event_id, int)
                    and not isinstance(completed_event_id, bool)
                    and completed_event_id > 0
                    and matching_event_id == completed_event_id
                    and matching_scope_digest == scope_digest
                )
            )
            if not (valid_identity and valid_timestamp and valid_state):
                raise DockerRecoveryPreflightAuditError(
                    "Preflight attempt reservation state is inconsistent with its durable audit event."
                )

        # Validate every persisted payload before allowing this journal to be used.
        # Per-event validation in get() alone would let a corrupt older row coexist
        # with new writes after a process restart.
        event_rows = self._db.execute(
            "SELECT * FROM docker_recovery_preflight_events ORDER BY event_id"
        )
        for event_row in event_rows:
            self._event(event_row)

    def reserve_attempt(self, attempt_id: str, scope_digest: str, reserved_at: int) -> None:
        """Durably claim an attempt ID before any Docker inspection or approval use.

        A reservation is deliberately never auto-expired: after a crash its outcome
        may be ambiguous, so replay requires a new attempt ID and human review.
        """
        self._ensure_open()
        if not isinstance(attempt_id, str) or not _ATTEMPT_ID.fullmatch(attempt_id):
            raise DockerRecoveryPreflightAuditError("attempt_id must be 32 lowercase hexadecimal characters.")
        if not isinstance(scope_digest, str) or re.fullmatch(r"[0-9a-f]{64}", scope_digest) is None:
            raise DockerRecoveryPreflightAuditError("A valid scope digest is required for attempt reservation.")
        if not isinstance(reserved_at, int) or isinstance(reserved_at, bool) or reserved_at < 0:
            raise DockerRecoveryPreflightAuditError("Attempt reservation timestamp must be a non-negative integer.")
        try:
            self._db.execute("BEGIN IMMEDIATE")
            existing_event = self._db.execute(
                "SELECT 1 FROM docker_recovery_preflight_events WHERE attempt_id=?",
                (attempt_id,),
            ).fetchone()
            existing_attempt = self._db.execute(
                "SELECT 1 FROM docker_recovery_preflight_attempts WHERE attempt_id=?",
                (attempt_id,),
            ).fetchone()
            if existing_event is not None or existing_attempt is not None:
                self._db.rollback()
                raise DockerRecoveryPreflightAuditError(
                    "This preflight attempt ID is already reserved or has a durable outcome; "
                    "do not replay it. Human review is required if its outcome is uncertain."
                )
            self._db.execute(
                "INSERT INTO docker_recovery_preflight_attempts"
                "(attempt_id,scope_digest,state,reserved_at,completed_event_id) "
                "VALUES(?,?, 'in_progress', ?, NULL)",
                (attempt_id, scope_digest, reserved_at),
            )
            self._db.commit()
        except DockerRecoveryPreflightAuditError:
            raise
        except sqlite3.Error as exc:
            if self._db.in_transaction:
                self._db.rollback()
            raise DockerRecoveryPreflightAuditError(
                f"Could not reserve Docker recovery preflight attempt: {type(exc).__name__}"
            ) from exc

    def _complete_attempt_reservation(
        self, attempt_id: str, scope_digest: str, event_id: int
    ) -> None:
        reservation = self._db.execute(
            "SELECT scope_digest,state,completed_event_id "
            "FROM docker_recovery_preflight_attempts WHERE attempt_id=?",
            (attempt_id,),
        ).fetchone()
        # The lower-level append API remains usable without a preflight claim.
        if reservation is None:
            return
        if reservation["scope_digest"] != scope_digest:
            raise DockerRecoveryPreflightAuditError(
                "Preflight audit evidence does not match its reserved scope."
            )
        if reservation["state"] == "completed":
            if reservation["completed_event_id"] != event_id:
                raise DockerRecoveryPreflightAuditError(
                    "Preflight attempt reservation is already completed by another event."
                )
            return
        cursor = self._db.execute(
            "UPDATE docker_recovery_preflight_attempts "
            "SET state='completed', completed_event_id=? "
            "WHERE attempt_id=? AND scope_digest=? AND state='in_progress'",
            (event_id, attempt_id, scope_digest),
        )
        if cursor.rowcount != 1:
            raise DockerRecoveryPreflightAuditError(
                "Could not atomically complete the matching preflight attempt reservation."
            )

    def _ensure_open(self) -> None:
        if self._closed:
            raise DockerRecoveryPreflightAuditError("The Docker recovery preflight audit journal is closed.")

    @staticmethod
    def _event(row: sqlite3.Row) -> DockerRecoveryPreflightAuditEvent:
        try:
            payload = json.loads(row["event_json"])
            if not isinstance(payload, dict):
                raise ValueError("event payload must be an object")
            canonical = json.dumps(
                payload, sort_keys=True, separators=(",", ":"), ensure_ascii=True
            )
            digest = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
            expected_keys = {
                "attempt_id", "outcome", "daemon_id", "container_id", "task_id",
                "worker_id", "lease_generation", "worker_registration_generation",
                "plan_fingerprint", "scope_digest", "approval_id", "result", "reason",
                "recorded_at",
            }
            generation_fields = ("lease_generation", "worker_registration_generation")
            identity_fields = ("daemon_id", "container_id", "task_id", "worker_id")
            digest_fields = ("plan_fingerprint", "scope_digest")
            result = payload.get("result")
            valid_result = (
                isinstance(result, dict)
                and set(result) == {
                    "approval_id", "current_task_generation", "current_worker_generation",
                    "container_state", "preflight_at",
                }
                and isinstance(result.get("approval_id"), int)
                and not isinstance(result.get("approval_id"), bool)
                and result.get("approval_id") > 0
                and all(
                    isinstance(result.get(field), int)
                    and not isinstance(result.get(field), bool)
                    and result[field] >= 0
                    for field in ("current_task_generation", "current_worker_generation")
                )
                and isinstance(result.get("container_state"), str)
                and bool(result.get("container_state"))
                and isinstance(result.get("preflight_at"), str)
                and bool(result.get("preflight_at"))
            )
            if (set(payload) != expected_keys
                    or canonical != row["event_json"]
                    or digest != row["evidence_digest"]
                    or payload["attempt_id"] != row["attempt_id"]
                    or payload["outcome"] != row["outcome"]
                    or payload["scope_digest"] != row["scope_digest"]
                    or payload["reason"] != row["reason"]
                    or payload["recorded_at"] != row["recorded_at"]
                    or not isinstance(payload["recorded_at"], int)
                    or isinstance(payload["recorded_at"], bool)
                    or payload["recorded_at"] < 0
                    or not isinstance(payload["attempt_id"], str)
                    or not _ATTEMPT_ID.fullmatch(payload["attempt_id"])
                    or any(not isinstance(payload.get(field), str) or not payload[field].strip()
                           for field in identity_fields)
                    or any(not isinstance(payload.get(field), str)
                           or re.fullmatch(r"[0-9a-f]{64}", payload[field]) is None
                           for field in digest_fields)
                    or any(not isinstance(payload.get(field), int)
                           or isinstance(payload[field], bool) or payload[field] < 0
                           for field in generation_fields)
                    or payload["outcome"] not in {"success", "rejected"}
                    or (payload["outcome"] == "success"
                        and (payload["reason"] is not None or not valid_result
                             or payload["approval_id"] != result["approval_id"]))
                    or (payload["outcome"] == "rejected"
                        and (not isinstance(payload["reason"], str)
                             or not payload["reason"].strip()
                             or len(payload["reason"]) > 512
                             or payload["result"] is not None
                             or payload["approval_id"] is not None))):
                raise ValueError("event payload does not match its durable columns or digest")
            return DockerRecoveryPreflightAuditEvent(
                event_id=row["event_id"], attempt_id=row["attempt_id"],
                outcome=row["outcome"], scope_digest=row["scope_digest"],
                evidence_digest=row["evidence_digest"], reason=row["reason"],
                recorded_at=row["recorded_at"],
            )
        except (KeyError, TypeError, ValueError, json.JSONDecodeError) as exc:
            raise DockerRecoveryPreflightAuditError(
                "Stored Docker recovery preflight audit evidence failed integrity validation."
            ) from exc

    def record(
        self,
        *,
        attempt_id: str,
        plan: RunningContainerRecoveryPlan,
        assessment: RunningContainerAssessment,
        outcome: str,
        now: datetime,
        result: DockerRecoveryPreflightResult | None = None,
        reason: str | None = None,
    ) -> DockerRecoveryPreflightAuditEvent:
        self._ensure_open()
        if not isinstance(attempt_id, str) or not _ATTEMPT_ID.fullmatch(attempt_id):
            raise DockerRecoveryPreflightAuditError("attempt_id must be 32 lowercase hexadecimal characters.")
        if outcome not in {"success", "rejected"}:
            raise DockerRecoveryPreflightAuditError("Unsupported preflight audit outcome.")
        if not isinstance(plan, RunningContainerRecoveryPlan) or not isinstance(assessment, RunningContainerAssessment):
            raise DockerRecoveryPreflightAuditError("A canonical plan and assessment are required.")
        if not isinstance(now, datetime) or now.tzinfo is None or now.utcoffset() is None:
            raise DockerRecoveryPreflightAuditError("Audit timestamps must be timezone-aware.")
        if outcome == "success":
            if (not isinstance(result, DockerRecoveryPreflightResult)
                    or result.read_only is not True or result.docker_actions
                    or reason is not None
                    or result.daemon_id != plan.daemon_id
                    or result.container_id != assessment.container_id
                    or result.task_id != assessment.task_id
                    or result.worker_id != assessment.worker_id
                    or result.lease_generation != assessment.lease_generation
                    or result.worker_registration_generation != assessment.worker_registration_generation):
                raise DockerRecoveryPreflightAuditError("Successful preflight evidence does not match the approved target.")
            approval_id = result.approval_consumption.approval_id
            recorded_reason = None
            result_payload = {
                "approval_id": approval_id,
                "current_task_generation": result.current_task_generation,
                "current_worker_generation": result.current_worker_generation,
                "container_state": result.container_state,
                "preflight_at": result.preflight_at,
            }
        else:
            if result is not None or not isinstance(reason, str) or not reason.strip() or len(reason) > 512:
                raise DockerRecoveryPreflightAuditError("A bounded rejection reason is required.")
            approval_id = None
            recorded_reason = reason.replace("\n", " ").replace("\r", " ")
            result_payload = None

        scope = build_docker_recovery_approval_scope(plan, assessment)
        payload = {
            "attempt_id": attempt_id,
            "outcome": outcome,
            "daemon_id": plan.daemon_id,
            "container_id": assessment.container_id,
            "task_id": assessment.task_id,
            "worker_id": assessment.worker_id,
            "lease_generation": assessment.lease_generation,
            "worker_registration_generation": assessment.worker_registration_generation,
            "plan_fingerprint": plan.plan_fingerprint,
            "scope_digest": scope.scope_digest,
            "approval_id": approval_id,
            "result": result_payload,
            "reason": recorded_reason,
        }
        stamp = int(now.astimezone(timezone.utc).timestamp())
        if stamp < 0:
            raise DockerRecoveryPreflightAuditError("Audit timestamps must not precede the Unix epoch.")
        payload["recorded_at"] = stamp
        encoded = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
        digest = hashlib.sha256(encoded.encode("utf-8")).hexdigest()
        try:
            with self._db:
                existing = self._db.execute(
                    "SELECT * FROM docker_recovery_preflight_events WHERE attempt_id=?",
                    (attempt_id,),
                ).fetchone()
                if existing is not None:
                    if existing["evidence_digest"] != digest:
                        raise DockerRecoveryPreflightAuditError(
                            "attempt_id already exists with different preflight evidence."
                        )
                    self._complete_attempt_reservation(
                        attempt_id, scope.scope_digest, existing["event_id"]
                    )
                    return self._event(existing)
                cursor = self._db.execute(
                    """INSERT INTO docker_recovery_preflight_events(
                        attempt_id,outcome,scope_digest,evidence_digest,event_json,reason,recorded_at
                    ) VALUES(?,?,?,?,?,?,?)""",
                    (attempt_id, outcome, scope.scope_digest, digest, encoded, recorded_reason, stamp),
                )
                row = self._db.execute(
                    "SELECT * FROM docker_recovery_preflight_events WHERE event_id=?",
                    (cursor.lastrowid,),
                ).fetchone()
                self._complete_attempt_reservation(
                    attempt_id, scope.scope_digest, cursor.lastrowid
                )
            return self._event(row)
        except DockerRecoveryPreflightAuditError:
            raise
        except sqlite3.Error as exc:
            raise DockerRecoveryPreflightAuditError(
                f"Could not append Docker recovery preflight evidence: {type(exc).__name__}"
            ) from exc

    def get(self, attempt_id: str) -> DockerRecoveryPreflightAuditEvent | None:
        self._ensure_open()
        if not isinstance(attempt_id, str) or not _ATTEMPT_ID.fullmatch(attempt_id):
            raise DockerRecoveryPreflightAuditError("attempt_id must be 32 lowercase hexadecimal characters.")
        try:
            row = self._db.execute(
                "SELECT * FROM docker_recovery_preflight_events WHERE attempt_id=?",
                (attempt_id,),
            ).fetchone()
            return self._event(row) if row else None
        except sqlite3.Error as exc:
            raise DockerRecoveryPreflightAuditError(
                f"Could not read Docker recovery preflight evidence: {type(exc).__name__}"
            ) from exc

    def close(self) -> None:
        if not self._closed:
            self._db.close()
            self._closed = True

    def __enter__(self) -> "SQLiteDockerRecoveryPreflightAuditJournal":
        return self

    def __exit__(self, exc_type, exc, traceback) -> None:
        self.close()


def run_audited_docker_recovery_preflight(
    plan: RunningContainerRecoveryPlan,
    assessment: RunningContainerAssessment,
    queue: SQLiteTaskQueue,
    probe,
    approval_ledger,
    audit_journal: SQLiteDockerRecoveryPreflightAuditJournal,
    *,
    actor_id: str,
    attempt_id: str,
    now: datetime,
    worker_stale_after_seconds: int = 90,
) -> tuple[DockerRecoveryPreflightResult, DockerRecoveryPreflightAuditEvent]:
    """Run preflight and durably record either success or rejection.

    If a successful preflight consumes approval but the audit append fails, the
    caller receives an audit error and must obtain a fresh human approval.
    """
    if not isinstance(audit_journal, SQLiteDockerRecoveryPreflightAuditJournal):
        raise DockerRecoveryPreflightAuditError("A durable preflight audit journal is required.")
    if not isinstance(now, datetime) or now.tzinfo is None or now.utcoffset() is None:
        raise DockerRecoveryPreflightAuditError("Audit timestamps must be timezone-aware.")
    scope = build_docker_recovery_approval_scope(plan, assessment)
    reserved_at = int(now.astimezone(timezone.utc).timestamp())
    if reserved_at < 0:
        raise DockerRecoveryPreflightAuditError("Attempt reservation timestamp must not precede the Unix epoch.")
    # Reserve durably before probing Docker or consuming approval. A reservation
    # survives crashes and is never automatically reclaimed: an interrupted
    # attempt is ambiguous and must fail closed pending human review.
    audit_journal.reserve_attempt(attempt_id, scope.scope_digest, reserved_at)
    try:
        result = consume_docker_recovery_preflight(
            plan, assessment, queue, probe, approval_ledger,
            actor_id=actor_id, now=now,
            worker_stale_after_seconds=worker_stale_after_seconds,
        )
    except DockerRecoveryPreflightError as exc:
        audit_journal.record(
            attempt_id=attempt_id, plan=plan, assessment=assessment,
            outcome="rejected", now=now, reason=str(exc),
        )
        raise
    event = audit_journal.record(
        attempt_id=attempt_id, plan=plan, assessment=assessment,
        outcome="success", now=now, result=result,
    )
    return result, event
        expected_columns = {
            "event_id", "attempt_id", "outcome", "scope_digest",
            "evidence_digest", "event_json", "reason", "recorded_at",
        }
        column_rows = self._db.execute(
            "PRAGMA table_info(docker_recovery_preflight_events)"
        ).fetchall()
        columns = {row["name"] for row in column_rows}
        if columns != expected_columns:
            raise DockerRecoveryPreflightAuditError(
                "Existing preflight audit table has an incompatible schema."
            )

        expected_specs = {
            "event_id": ("INTEGER", 0, 1),
            "attempt_id": ("TEXT", 1, 0),
            "outcome": ("TEXT", 1, 0),
            "scope_digest": ("TEXT", 1, 0),
            "evidence_digest": ("TEXT", 1, 0),
            "event_json": ("TEXT", 1, 0),
            "reason": ("TEXT", 0, 0),
            "recorded_at": ("INTEGER", 1, 0),
        }
        actual_specs = {
            row["name"]: (row["type"].upper(), row["notnull"], row["pk"])
            for row in column_rows
        }
        if actual_specs != expected_specs:
            raise DockerRecoveryPreflightAuditError(
                "Existing preflight audit table has incompatible column types or nullability."
            )

        table = self._db.execute(
            "SELECT sql FROM sqlite_master WHERE type='table' AND name=?",
            ("docker_recovery_preflight_events",),
        ).fetchone()
        table_sql = _normalize_schema_sql(table["sql"] if table else None)
        expected_event_sql = _normalize_schema_sql("""
            CREATE TABLE docker_recovery_preflight_events (
                event_id INTEGER PRIMARY KEY AUTOINCREMENT,
                attempt_id TEXT NOT NULL UNIQUE CHECK(length(attempt_id)=32),
                outcome TEXT NOT NULL CHECK(outcome IN ('success','rejected')),
                scope_digest TEXT NOT NULL CHECK(length(scope_digest)=64),
                evidence_digest TEXT NOT NULL CHECK(length(evidence_digest)=64),
                event_json TEXT NOT NULL,
                reason TEXT,
                recorded_at INTEGER NOT NULL
            )
        """)
        if table_sql != expected_event_sql:
            raise DockerRecoveryPreflightAuditError(
                "Existing preflight audit table has an incompatible definition."
            )

        def index_signatures(table_name: str) -> list[tuple]:
            signatures = []
            for index in self._db.execute(
                f"PRAGMA index_list({table_name})"
            ).fetchall():
                columns = tuple(
                    row["name"] for row in self._db.execute(
                        "SELECT name FROM pragma_index_info(?) ORDER BY seqno",
                        (index["name"],),
                    ).fetchall()
                )
                signatures.append((
                    bool(index["unique"]),
                    index["origin"],
                    bool(index["partial"]),
                    columns,
                ))
            return sorted(signatures)

        if index_signatures("docker_recovery_preflight_events") != [
            (True, "u", False, ("attempt_id",))
        ]:
            raise DockerRecoveryPreflightAuditError(
                "Existing preflight audit table has missing or unexpected indexes."
            )

        triggers = {
            row["name"]: _normalize_schema_sql(row["sql"])
            for row in self._db.execute(
                "SELECT name,sql FROM sqlite_master WHERE type='trigger' "
                "AND tbl_name='docker_recovery_preflight_events'"
            ).fetchall()
        }
        expected_event_triggers = {
            "docker_recovery_preflight_no_update": _normalize_schema_sql("""
                CREATE TRIGGER docker_recovery_preflight_no_update
                BEFORE UPDATE ON docker_recovery_preflight_events
                BEGIN SELECT RAISE(ABORT, 'Docker recovery preflight journal is append-only'); END
            """),
            "docker_recovery_preflight_no_delete": _normalize_schema_sql("""
                CREATE TRIGGER docker_recovery_preflight_no_delete
                BEFORE DELETE ON docker_recovery_preflight_events
                BEGIN SELECT RAISE(ABORT, 'Docker recovery preflight journal is append-only'); END
            """),
        }
        if set(triggers) != set(expected_event_triggers):
            raise DockerRecoveryPreflightAuditError(
                "Preflight audit table has unexpected or missing triggers."
            )
        for name, expected_sql in expected_event_triggers.items():
            if triggers.get(name) != expected_sql:
                raise DockerRecoveryPreflightAuditError(
                    "Preflight audit append-only trigger is missing or incompatible."
                )

        reservation_columns = self._db.execute(
            "PRAGMA table_info(docker_recovery_preflight_attempts)"
        ).fetchall()
        reservation_specs = {
            "attempt_id": ("TEXT", 0, 1),
            "scope_digest": ("TEXT", 1, 0),
            "state": ("TEXT", 1, 0),
            "reserved_at": ("INTEGER", 1, 0),
            "completed_event_id": ("INTEGER", 0, 0),
        }
        actual_reservation_specs = {
            row["name"]: (row["type"].upper(), row["notnull"], row["pk"])
            for row in reservation_columns
        }
        if actual_reservation_specs != reservation_specs:
            raise DockerRecoveryPreflightAuditError(
                "Existing preflight attempt reservation table has an incompatible schema."
            )
        reservation_table = self._db.execute(
            "SELECT sql FROM sqlite_master WHERE type='table' AND name=?",
            ("docker_recovery_preflight_attempts",),
        ).fetchone()
        reservation_sql = "".join(
            ch for ch in ((reservation_table["sql"] or "").lower() if reservation_table else "")
            if not ch.isspace() and ch not in '"`[]'
        )
        expected_reservation_sql = _normalize_schema_sql("""
            CREATE TABLE docker_recovery_preflight_attempts (
                attempt_id TEXT PRIMARY KEY CHECK(length(attempt_id)=32),
                scope_digest TEXT NOT NULL CHECK(length(scope_digest)=64),
                state TEXT NOT NULL CHECK(state IN ('in_progress','completed')),
                reserved_at INTEGER NOT NULL,
                completed_event_id INTEGER,
                CHECK(
                    (state='in_progress' AND completed_event_id IS NULL)
                    OR (state='completed' AND completed_event_id IS NOT NULL)
                )
            )
        """)
        if reservation_sql != expected_reservation_sql:
            raise DockerRecoveryPreflightAuditError(
                "Existing preflight attempt reservation table has an incompatible definition."
            )

        if index_signatures("docker_recovery_preflight_attempts") != [
            (True, "pk", False, ("attempt_id",))
        ]:
            raise DockerRecoveryPreflightAuditError(
                "Existing preflight attempt reservation table has missing or unexpected indexes."
            )
        reservation_triggers = {
            row["name"]: _normalize_schema_sql(row["sql"])
            for row in self._db.execute(
                "SELECT name,sql FROM sqlite_master WHERE type='trigger' "
                "AND tbl_name='docker_recovery_preflight_attempts'"
            ).fetchall()
        }
        expected_reservation_triggers = {
            "docker_recovery_preflight_attempts_no_delete": _normalize_schema_sql("""
                CREATE TRIGGER docker_recovery_preflight_attempts_no_delete
                BEFORE DELETE ON docker_recovery_preflight_attempts
                BEGIN SELECT RAISE(ABORT, 'Docker recovery preflight attempt reservations cannot be deleted'); END
            """),
            "docker_recovery_preflight_attempts_transition": _normalize_schema_sql("""
                CREATE TRIGGER docker_recovery_preflight_attempts_transition
                BEFORE UPDATE ON docker_recovery_preflight_attempts
                WHEN OLD.attempt_id != NEW.attempt_id
                  OR OLD.scope_digest != NEW.scope_digest
                  OR OLD.reserved_at != NEW.reserved_at
                  OR OLD.state != 'in_progress'
                  OR NEW.state != 'completed'
                  OR OLD.completed_event_id IS NOT NULL
                  OR NEW.completed_event_id IS NULL
                  OR NOT EXISTS (
                      SELECT 1 FROM docker_recovery_preflight_events
                      WHERE event_id=NEW.completed_event_id
                        AND attempt_id=OLD.attempt_id
                        AND scope_digest=OLD.scope_digest
                  )
                BEGIN SELECT RAISE(ABORT, 'Invalid Docker recovery preflight attempt transition'); END
            """),
        }
        if set(reservation_triggers) != set(expected_reservation_triggers):
            raise DockerRecoveryPreflightAuditError(
                "Preflight attempt reservation table has unexpected or missing triggers."
            )
        for name, expected_sql in expected_reservation_triggers.items():
            if reservation_triggers.get(name) != expected_sql:
                raise DockerRecoveryPreflightAuditError(
                    "Preflight attempt reservation trigger is missing or incompatible."
                )

        reservation_rows = self._db.execute("""
            SELECT
                a.attempt_id, a.scope_digest, a.state, a.reserved_at,
                a.completed_event_id, e.event_id AS matching_event_id,
                e.scope_digest AS matching_scope_digest
            FROM docker_recovery_preflight_attempts AS a
            LEFT JOIN docker_recovery_preflight_events AS e
              ON e.attempt_id = a.attempt_id
            ORDER BY a.attempt_id
        """)
        for reservation in reservation_rows:
            attempt_id = reservation["attempt_id"]
            scope_digest = reservation["scope_digest"]
            state = reservation["state"]
            reserved_at = reservation["reserved_at"]
            completed_event_id = reservation["completed_event_id"]
            matching_event_id = reservation["matching_event_id"]
            matching_scope_digest = reservation["matching_scope_digest"]
            valid_identity = (
                isinstance(attempt_id, str)
                and _ATTEMPT_ID.fullmatch(attempt_id) is not None
                and isinstance(scope_digest, str)
                and re.fullmatch(r"[0-9a-f]{64}", scope_digest) is not None
            )
            valid_timestamp = (
                isinstance(reserved_at, int)
                and not isinstance(reserved_at, bool)
                and reserved_at >= 0
            )
            valid_state = (
                (state == "in_progress"
                 and completed_event_id is None
                 and matching_event_id is None)
                or (
                    state == "completed"
                    and isinstance(completed_event_id, int)
                    and not isinstance(completed_event_id, bool)
                    and completed_event_id > 0
                    and matching_event_id == completed_event_id
                    and matching_scope_digest == scope_digest
                )
            )
            if not (valid_identity and valid_timestamp and valid_state):
                raise DockerRecoveryPreflightAuditError(
                    "Preflight attempt reservation state is inconsistent with its durable audit event."
                )

        # Validate every persisted payload before allowing this journal to be used.
        # Per-event validation in get() alone would let a corrupt older row coexist
        # with new writes after a process restart.
        event_rows = self._db.execute(
            "SELECT * FROM docker_recovery_preflight_events ORDER BY event_id"
        )
        for event_row in event_rows:
            self._event(event_row)

    def reserve_attempt(self, attempt_id: str, scope_digest: str, reserved_at: int) -> None:
        """Durably claim an attempt ID before any Docker inspection or approval use.

        A reservation is deliberately never auto-expired: after a crash its outcome
        may be ambiguous, so replay requires a new attempt ID and human review.
        """
        self._ensure_open()
        if not isinstance(attempt_id, str) or not _ATTEMPT_ID.fullmatch(attempt_id):
            raise DockerRecoveryPreflightAuditError("attempt_id must be 32 lowercase hexadecimal characters.")
        if not isinstance(scope_digest, str) or re.fullmatch(r"[0-9a-f]{64}", scope_digest) is None:
            raise DockerRecoveryPreflightAuditError("A valid scope digest is required for attempt reservation.")
        if not isinstance(reserved_at, int) or isinstance(reserved_at, bool) or reserved_at < 0:
            raise DockerRecoveryPreflightAuditError("Attempt reservation timestamp must be a non-negative integer.")
        try:
            self._db.execute("BEGIN IMMEDIATE")
            existing_event = self._db.execute(
                "SELECT 1 FROM docker_recovery_preflight_events WHERE attempt_id=?",
                (attempt_id,),
            ).fetchone()
            existing_attempt = self._db.execute(
                "SELECT 1 FROM docker_recovery_preflight_attempts WHERE attempt_id=?",
                (attempt_id,),
            ).fetchone()
            if existing_event is not None or existing_attempt is not None:
                self._db.rollback()
                raise DockerRecoveryPreflightAuditError(
                    "This preflight attempt ID is already reserved or has a durable outcome; "
                    "do not replay it. Human review is required if its outcome is uncertain."
                )
            self._db.execute(
                "INSERT INTO docker_recovery_preflight_attempts"
                "(attempt_id,scope_digest,state,reserved_at,completed_event_id) "
                "VALUES(?,?, 'in_progress', ?, NULL)",
                (attempt_id, scope_digest, reserved_at),
            )
            self._db.commit()
        except DockerRecoveryPreflightAuditError:
            raise
        except sqlite3.Error as exc:
            if self._db.in_transaction:
                self._db.rollback()
            raise DockerRecoveryPreflightAuditError(
                f"Could not reserve Docker recovery preflight attempt: {type(exc).__name__}"
            ) from exc

    def _complete_attempt_reservation(
        self, attempt_id: str, scope_digest: str, event_id: int
    ) -> None:
        reservation = self._db.execute(
            "SELECT scope_digest,state,completed_event_id "
            "FROM docker_recovery_preflight_attempts WHERE attempt_id=?",
            (attempt_id,),
        ).fetchone()
        # The lower-level append API remains usable without a preflight claim.
        if reservation is None:
            return
        if reservation["scope_digest"] != scope_digest:
            raise DockerRecoveryPreflightAuditError(
                "Preflight audit evidence does not match its reserved scope."
            )
        if reservation["state"] == "completed":
            if reservation["completed_event_id"] != event_id:
                raise DockerRecoveryPreflightAuditError(
                    "Preflight attempt reservation is already completed by another event."
                )
            return
        cursor = self._db.execute(
            "UPDATE docker_recovery_preflight_attempts "
            "SET state='completed', completed_event_id=? "
            "WHERE attempt_id=? AND scope_digest=? AND state='in_progress'",
            (event_id, attempt_id, scope_digest),
        )
        if cursor.rowcount != 1:
            raise DockerRecoveryPreflightAuditError(
                "Could not atomically complete the matching preflight attempt reservation."
            )

    def _ensure_open(self) -> None:
        if self._closed:
            raise DockerRecoveryPreflightAuditError("The Docker recovery preflight audit journal is closed.")

    @staticmethod
    def _event(row: sqlite3.Row) -> DockerRecoveryPreflightAuditEvent:
        try:
            payload = json.loads(row["event_json"])
            if not isinstance(payload, dict):
                raise ValueError("event payload must be an object")
            canonical = json.dumps(
                payload, sort_keys=True, separators=(",", ":"), ensure_ascii=True
            )
            digest = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
            expected_keys = {
                "attempt_id", "outcome", "daemon_id", "container_id", "task_id",
                "worker_id", "lease_generation", "worker_registration_generation",
                "plan_fingerprint", "scope_digest", "approval_id", "result", "reason",
                "recorded_at",
            }
            generation_fields = ("lease_generation", "worker_registration_generation")
            identity_fields = ("daemon_id", "container_id", "task_id", "worker_id")
            digest_fields = ("plan_fingerprint", "scope_digest")
            result = payload.get("result")
            valid_result = (
                isinstance(result, dict)
                and set(result) == {
                    "approval_id", "current_task_generation", "current_worker_generation",
                    "container_state", "preflight_at",
                }
                and isinstance(result.get("approval_id"), int)
                and not isinstance(result.get("approval_id"), bool)
                and result.get("approval_id") > 0
                and all(
                    isinstance(result.get(field), int)
                    and not isinstance(result.get(field), bool)
                    and result[field] >= 0
                    for field in ("current_task_generation", "current_worker_generation")
                )
                and isinstance(result.get("container_state"), str)
                and bool(result.get("container_state"))
                and isinstance(result.get("preflight_at"), str)
                and bool(result.get("preflight_at"))
            )
            if (set(payload) != expected_keys
                    or canonical != row["event_json"]
                    or digest != row["evidence_digest"]
                    or payload["attempt_id"] != row["attempt_id"]
                    or payload["outcome"] != row["outcome"]
                    or payload["scope_digest"] != row["scope_digest"]
                    or payload["reason"] != row["reason"]
                    or payload["recorded_at"] != row["recorded_at"]
                    or not isinstance(payload["recorded_at"], int)
                    or isinstance(payload["recorded_at"], bool)
                    or payload["recorded_at"] < 0
                    or not isinstance(payload["attempt_id"], str)
                    or not _ATTEMPT_ID.fullmatch(payload["attempt_id"])
                    or any(not isinstance(payload.get(field), str) or not payload[field].strip()
                           for field in identity_fields)
                    or any(not isinstance(payload.get(field), str)
                           or re.fullmatch(r"[0-9a-f]{64}", payload[field]) is None
                           for field in digest_fields)
                    or any(not isinstance(payload.get(field), int)
                           or isinstance(payload[field], bool) or payload[field] < 0
                           for field in generation_fields)
                    or payload["outcome"] not in {"success", "rejected"}
                    or (payload["outcome"] == "success"
                        and (payload["reason"] is not None or not valid_result
                             or payload["approval_id"] != result["approval_id"]))
                    or (payload["outcome"] == "rejected"
                        and (not isinstance(payload["reason"], str)
                             or not payload["reason"].strip()
                             or len(payload["reason"]) > 512
                             or payload["result"] is not None
                             or payload["approval_id"] is not None))):
                raise ValueError("event payload does not match its durable columns or digest")
            return DockerRecoveryPreflightAuditEvent(
                event_id=row["event_id"], attempt_id=row["attempt_id"],
                outcome=row["outcome"], scope_digest=row["scope_digest"],
                evidence_digest=row["evidence_digest"], reason=row["reason"],
                recorded_at=row["recorded_at"],
            )
        except (KeyError, TypeError, ValueError, json.JSONDecodeError) as exc:
            raise DockerRecoveryPreflightAuditError(
                "Stored Docker recovery preflight audit evidence failed integrity validation."
            ) from exc

    def record(
        self,
        *,
        attempt_id: str,
        plan: RunningContainerRecoveryPlan,
        assessment: RunningContainerAssessment,
        outcome: str,
        now: datetime,
        result: DockerRecoveryPreflightResult | None = None,
        reason: str | None = None,
    ) -> DockerRecoveryPreflightAuditEvent:
        self._ensure_open()
        if not isinstance(attempt_id, str) or not _ATTEMPT_ID.fullmatch(attempt_id):
            raise DockerRecoveryPreflightAuditError("attempt_id must be 32 lowercase hexadecimal characters.")
        if outcome not in {"success", "rejected"}:
            raise DockerRecoveryPreflightAuditError("Unsupported preflight audit outcome.")
        if not isinstance(plan, RunningContainerRecoveryPlan) or not isinstance(assessment, RunningContainerAssessment):
            raise DockerRecoveryPreflightAuditError("A canonical plan and assessment are required.")
        if not isinstance(now, datetime) or now.tzinfo is None or now.utcoffset() is None:
            raise DockerRecoveryPreflightAuditError("Audit timestamps must be timezone-aware.")
        if outcome == "success":
            if (not isinstance(result, DockerRecoveryPreflightResult)
                    or result.read_only is not True or result.docker_actions
                    or reason is not None
                    or result.daemon_id != plan.daemon_id
                    or result.container_id != assessment.container_id
                    or result.task_id != assessment.task_id
                    or result.worker_id != assessment.worker_id
                    or result.lease_generation != assessment.lease_generation
                    or result.worker_registration_generation != assessment.worker_registration_generation):
                raise DockerRecoveryPreflightAuditError("Successful preflight evidence does not match the approved target.")
            approval_id = result.approval_consumption.approval_id
            recorded_reason = None
            result_payload = {
                "approval_id": approval_id,
                "current_task_generation": result.current_task_generation,
                "current_worker_generation": result.current_worker_generation,
                "container_state": result.container_state,
                "preflight_at": result.preflight_at,
            }
        else:
            if result is not None or not isinstance(reason, str) or not reason.strip() or len(reason) > 512:
                raise DockerRecoveryPreflightAuditError("A bounded rejection reason is required.")
            approval_id = None
            recorded_reason = reason.replace("\n", " ").replace("\r", " ")
            result_payload = None

        scope = build_docker_recovery_approval_scope(plan, assessment)
        payload = {
            "attempt_id": attempt_id,
            "outcome": outcome,
            "daemon_id": plan.daemon_id,
            "container_id": assessment.container_id,
            "task_id": assessment.task_id,
            "worker_id": assessment.worker_id,
            "lease_generation": assessment.lease_generation,
            "worker_registration_generation": assessment.worker_registration_generation,
            "plan_fingerprint": plan.plan_fingerprint,
            "scope_digest": scope.scope_digest,
            "approval_id": approval_id,
            "result": result_payload,
            "reason": recorded_reason,
        }
        stamp = int(now.astimezone(timezone.utc).timestamp())
        if stamp < 0:
            raise DockerRecoveryPreflightAuditError("Audit timestamps must not precede the Unix epoch.")
        payload["recorded_at"] = stamp
        encoded = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
        digest = hashlib.sha256(encoded.encode("utf-8")).hexdigest()
        try:
            with self._db:
                existing = self._db.execute(
                    "SELECT * FROM docker_recovery_preflight_events WHERE attempt_id=?",
                    (attempt_id,),
                ).fetchone()
                if existing is not None:
                    if existing["evidence_digest"] != digest:
                        raise DockerRecoveryPreflightAuditError(
                            "attempt_id already exists with different preflight evidence."
                        )
                    self._complete_attempt_reservation(
                        attempt_id, scope.scope_digest, existing["event_id"]
                    )
                    return self._event(existing)
                cursor = self._db.execute(
                    """INSERT INTO docker_recovery_preflight_events(
                        attempt_id,outcome,scope_digest,evidence_digest,event_json,reason,recorded_at
                    ) VALUES(?,?,?,?,?,?,?)""",
                    (attempt_id, outcome, scope.scope_digest, digest, encoded, recorded_reason, stamp),
                )
                row = self._db.execute(
                    "SELECT * FROM docker_recovery_preflight_events WHERE event_id=?",
                    (cursor.lastrowid,),
                ).fetchone()
                self._complete_attempt_reservation(
                    attempt_id, scope.scope_digest, cursor.lastrowid
                )
            return self._event(row)
        except DockerRecoveryPreflightAuditError:
            raise
        except sqlite3.Error as exc:
            raise DockerRecoveryPreflightAuditError(
                f"Could not append Docker recovery preflight evidence: {type(exc).__name__}"
            ) from exc

    def get(self, attempt_id: str) -> DockerRecoveryPreflightAuditEvent | None:
        self._ensure_open()
        if not isinstance(attempt_id, str) or not _ATTEMPT_ID.fullmatch(attempt_id):
            raise DockerRecoveryPreflightAuditError("attempt_id must be 32 lowercase hexadecimal characters.")
        try:
            row = self._db.execute(
                "SELECT * FROM docker_recovery_preflight_events WHERE attempt_id=?",
                (attempt_id,),
            ).fetchone()
            return self._event(row) if row else None
        except sqlite3.Error as exc:
            raise DockerRecoveryPreflightAuditError(
                f"Could not read Docker recovery preflight evidence: {type(exc).__name__}"
            ) from exc

    def close(self) -> None:
        if not self._closed:
            self._db.close()
            self._closed = True

    def __enter__(self) -> "SQLiteDockerRecoveryPreflightAuditJournal":
        return self

    def __exit__(self, exc_type, exc, traceback) -> None:
        self.close()


def run_audited_docker_recovery_preflight(
    plan: RunningContainerRecoveryPlan,
    assessment: RunningContainerAssessment,
    queue: SQLiteTaskQueue,
    probe,
    approval_ledger,
    audit_journal: SQLiteDockerRecoveryPreflightAuditJournal,
    *,
    actor_id: str,
    attempt_id: str,
    now: datetime,
    worker_stale_after_seconds: int = 90,
) -> tuple[DockerRecoveryPreflightResult, DockerRecoveryPreflightAuditEvent]:
    """Run preflight and durably record either success or rejection.

    If a successful preflight consumes approval but the audit append fails, the
    caller receives an audit error and must obtain a fresh human approval.
    """
    if not isinstance(audit_journal, SQLiteDockerRecoveryPreflightAuditJournal):
        raise DockerRecoveryPreflightAuditError("A durable preflight audit journal is required.")
    if not isinstance(now, datetime) or now.tzinfo is None or now.utcoffset() is None:
        raise DockerRecoveryPreflightAuditError("Audit timestamps must be timezone-aware.")
    scope = build_docker_recovery_approval_scope(plan, assessment)
    reserved_at = int(now.astimezone(timezone.utc).timestamp())
    if reserved_at < 0:
        raise DockerRecoveryPreflightAuditError("Attempt reservation timestamp must not precede the Unix epoch.")
    # Reserve durably before probing Docker or consuming approval. A reservation
    # survives crashes and is never automatically reclaimed: an interrupted
    # attempt is ambiguous and must fail closed pending human review.
    audit_journal.reserve_attempt(attempt_id, scope.scope_digest, reserved_at)
    try:
        result = consume_docker_recovery_preflight(
            plan, assessment, queue, probe, approval_ledger,
            actor_id=actor_id, now=now,
            worker_stale_after_seconds=worker_stale_after_seconds,
        )
    except DockerRecoveryPreflightError as exc:
        audit_journal.record(
            attempt_id=attempt_id, plan=plan, assessment=assessment,
            outcome="rejected", now=now, reason=str(exc),
        )
        raise
    event = audit_journal.record(
        attempt_id=attempt_id, plan=plan, assessment=assessment,
        outcome="success", now=now, result=result,
    )
    return result, event
