"""Durable, fail-closed intent journal for ambiguous Docker create outcomes.

This module records an attempt before Docker create is called and stores only
read-only discovery evidence afterward. It never starts, stops, or removes a
container. Callers must still pin and re-check the Docker daemon identity.
"""
from __future__ import annotations

from contextlib import contextmanager
from dataclasses import dataclass
import json
from pathlib import Path
import re
import sqlite3
import time
from typing import Sequence

_ATTEMPT_ID = re.compile(r"^[0-9a-f]{32}$")
_EXECUTION_ID = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")
_WORKER_ID = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$")
_CONTAINER_ID = re.compile(r"^[0-9a-f]{64}$")
_DIGEST = re.compile(r"^[0-9a-f]{64}$")
_MAX_SQLITE_INTEGER = (1 << 63) - 1


class DockerCreateAttemptError(RuntimeError):
    """Raised when durable create-attempt evidence is invalid or unavailable."""


@dataclass(frozen=True)
class DockerCreateIntent:
    attempt_id: str
    daemon_id: str
    execution_id: str
    task_id: str
    worker_id: str
    lease_generation: int
    worker_registration_generation: int
    invocation_fingerprint: str
    created_at: int


@dataclass(frozen=True)
class DockerCreateResolution:
    attempt_id: str
    status: str
    container_id: str | None
    candidate_ids: tuple[str, ...]
    inventory_complete: bool
    observed_daemon_id: str
    resolved_at: int


def docker_create_attempt_label(attempt_id: str) -> str:
    """Return the exact Docker label value for a validated attempt identifier."""
    if not isinstance(attempt_id, str) or not _ATTEMPT_ID.fullmatch(attempt_id):
        raise DockerCreateAttemptError("attempt_id must be 32 lowercase hexadecimal characters.")
    return "com.furniturepro.ai-developer.create-attempt-id=" + attempt_id


class SQLiteDockerCreateAttemptJournal:
    """Append-only intent/resolution records with idempotent, exact replay."""

    def __init__(self, db_path: str | Path, *, read_only: bool = False):
        if not isinstance(db_path, (str, Path)) or not str(db_path).strip():
            raise DockerCreateAttemptError("An explicit journal database path is required.")
        if not isinstance(read_only, bool):
            raise DockerCreateAttemptError("read_only must be boolean.")
        if read_only:
            uri = Path(db_path).resolve().as_uri() + "?mode=ro"
            self._db = sqlite3.connect(uri, uri=True, timeout=10, isolation_level=None)
        else:
            self._db = sqlite3.connect(str(db_path), timeout=10, isolation_level=None)
        self._db.row_factory = sqlite3.Row
        try:
            self._db.execute("PRAGMA busy_timeout=10000")
            self._db.execute("PRAGMA foreign_keys=ON")
            if read_only:
                self._db.execute("PRAGMA query_only=ON")
            integrity_rows = self._db.execute("PRAGMA integrity_check").fetchall()
            if len(integrity_rows) != 1 or integrity_rows[0][0] != "ok":
                raise DockerCreateAttemptError(
                    "SQLite journal failed integrity_check."
                )
            if not read_only:
                self._db.execute("BEGIN IMMEDIATE")
            existing = {r["name"] for r in self._db.execute(
                "SELECT name FROM sqlite_master WHERE name NOT LIKE 'sqlite_%'"
            )}
            expected = {"docker_create_attempts", "docker_create_attempt_resolutions",
                        "docker_create_attempts_no_update", "docker_create_attempts_no_delete",
                        "docker_create_attempt_resolutions_no_update",
                        "docker_create_attempt_resolutions_no_delete"}
            if existing and not expected.issubset(existing):
                raise DockerCreateAttemptError("Existing create-attempt journal schema is incomplete.")
            if not read_only:
                self._db.execute("""
                    CREATE TABLE IF NOT EXISTS docker_create_attempts (
                        attempt_id TEXT PRIMARY KEY,
                        daemon_id TEXT NOT NULL,
                        execution_id TEXT NOT NULL,
                        task_id TEXT NOT NULL,
                        worker_id TEXT NOT NULL,
                        lease_generation INTEGER NOT NULL CHECK(lease_generation >= 1),
                        worker_registration_generation INTEGER NOT NULL CHECK(worker_registration_generation >= 1),
                        invocation_fingerprint TEXT NOT NULL,
                        created_at INTEGER NOT NULL
                    )
                """)
                self._db.execute("""
                    CREATE TABLE IF NOT EXISTS docker_create_attempt_resolutions (
                        attempt_id TEXT PRIMARY KEY REFERENCES docker_create_attempts(attempt_id),
                        status TEXT NOT NULL CHECK(status IN ('matched','not_found','ambiguous')),
                        container_id TEXT,
                        candidate_ids_json TEXT NOT NULL,
                        inventory_complete INTEGER NOT NULL CHECK(inventory_complete IN (0,1)),
                        observed_daemon_id TEXT NOT NULL,
                        resolved_at INTEGER NOT NULL
                    )
                """)
                self._db.execute("""
                    CREATE TRIGGER IF NOT EXISTS docker_create_attempts_no_update
                    BEFORE UPDATE ON docker_create_attempts
                    BEGIN SELECT RAISE(ABORT, 'create attempt intents are immutable'); END
                """)
                self._db.execute("""
                    CREATE TRIGGER IF NOT EXISTS docker_create_attempts_no_delete
                    BEFORE DELETE ON docker_create_attempts
                    BEGIN SELECT RAISE(ABORT, 'create attempt intents are immutable'); END
                """)
                self._db.execute("""
                    CREATE TRIGGER IF NOT EXISTS docker_create_attempt_resolutions_no_update
                    BEFORE UPDATE ON docker_create_attempt_resolutions
                    BEGIN SELECT RAISE(ABORT, 'create attempt resolutions are immutable'); END
                """)
                self._db.execute("""
                    CREATE TRIGGER IF NOT EXISTS docker_create_attempt_resolutions_no_delete
                    BEFORE DELETE ON docker_create_attempt_resolutions
                    BEGIN SELECT RAISE(ABORT, 'create attempt resolutions are immutable'); END
                """)
            actual = {r["name"] for r in self._db.execute(
                "SELECT name FROM sqlite_master WHERE name NOT LIKE 'sqlite_%'"
            )}
            if actual != expected:
                raise DockerCreateAttemptError("Create-attempt journal has unexpected schema objects.")
            expected_columns = {
                "docker_create_attempts": (
                    ("attempt_id", "TEXT", 0, 1),
                    ("daemon_id", "TEXT", 1, 0),
                    ("execution_id", "TEXT", 1, 0),
                    ("task_id", "TEXT", 1, 0),
                    ("worker_id", "TEXT", 1, 0),
                    ("lease_generation", "INTEGER", 1, 0),
                    ("worker_registration_generation", "INTEGER", 1, 0),
                    ("invocation_fingerprint", "TEXT", 1, 0),
                    ("created_at", "INTEGER", 1, 0),
                ),
                "docker_create_attempt_resolutions": (
                    ("attempt_id", "TEXT", 0, 1),
                    ("status", "TEXT", 1, 0),
                    ("container_id", "TEXT", 0, 0),
                    ("candidate_ids_json", "TEXT", 1, 0),
                    ("inventory_complete", "INTEGER", 1, 0),
                    ("observed_daemon_id", "TEXT", 1, 0),
                    ("resolved_at", "INTEGER", 1, 0),
                ),
            }
            for table, expected_shape in expected_columns.items():
                actual_shape = tuple(
                    (row["name"], row["type"].upper(), row["notnull"], row["pk"])
                    for row in self._db.execute(f"PRAGMA table_info({table})")
                )
                if actual_shape != expected_shape:
                    raise DockerCreateAttemptError(
                        f"Create-attempt journal table definition is invalid: {table}."
                    )
            required_table_fragments = {
                "docker_create_attempts": (
                    "check(lease_generation >= 1)",
                    "check(worker_registration_generation >= 1)",
                ),
                "docker_create_attempt_resolutions": (
                    "references docker_create_attempts(attempt_id)",
                    "check(status in ('matched','not_found','ambiguous'))",
                    "check(inventory_complete in (0,1))",
                ),
            }
            table_sql = {r["name"]: r["sql"] for r in self._db.execute(
                "SELECT name, sql FROM sqlite_master WHERE type='table'"
            )}
            for name, fragments in required_table_fragments.items():
                sql = " ".join((table_sql.get(name) or "").lower().split())
                if any(fragment not in sql for fragment in fragments):
                    raise DockerCreateAttemptError(
                        f"Create-attempt journal constraints are invalid: {name}."
                    )
            foreign_keys = tuple(
                (row["table"], row["from"], row["to"])
                for row in self._db.execute(
                    "PRAGMA foreign_key_list(docker_create_attempt_resolutions)"
                )
            )
            if foreign_keys != (("docker_create_attempts", "attempt_id", "attempt_id"),):
                raise DockerCreateAttemptError(
                    "Create-attempt resolution foreign key definition is invalid."
                )
            required_trigger_fragments = {
                "docker_create_attempts_no_update": ("before update on docker_create_attempts", "raise(abort, 'create attempt intents are immutable')"),
                "docker_create_attempts_no_delete": ("before delete on docker_create_attempts", "raise(abort, 'create attempt intents are immutable')"),
                "docker_create_attempt_resolutions_no_update": ("before update on docker_create_attempt_resolutions", "raise(abort, 'create attempt resolutions are immutable')"),
                "docker_create_attempt_resolutions_no_delete": ("before delete on docker_create_attempt_resolutions", "raise(abort, 'create attempt resolutions are immutable')"),
            }
            trigger_sql = {r["name"]: r["sql"] for r in self._db.execute(
                "SELECT name, sql FROM sqlite_master WHERE type='trigger'"
            )}
            for name, fragments in required_trigger_fragments.items():
                sql = " ".join((trigger_sql.get(name) or "").lower().split())
                if any(fragment not in sql for fragment in fragments):
                    raise DockerCreateAttemptError(
                        f"Create-attempt journal trigger definition is invalid: {name}."
                    )
            if not read_only:
                self._db.commit()
                # Change persistent journal mode only after the complete schema has
                # passed validation and its initialization transaction has committed.
                deadline = time.monotonic() + 10
                while True:
                    try:
                        self._db.execute("PRAGMA journal_mode=WAL")
                        break
                    except sqlite3.OperationalError as exc:
                        if not any(x in str(exc).lower() for x in ("locked", "busy")) or time.monotonic() >= deadline:
                            raise
                        time.sleep(0.025)
                self._db.execute("PRAGMA synchronous=FULL")
        except Exception:
            if self._db.in_transaction:
                self._db.rollback()
            self._db.close()
            raise

    @staticmethod
    def _validate_intent(intent: DockerCreateIntent) -> None:
        if not isinstance(intent, DockerCreateIntent):
            raise DockerCreateAttemptError("A typed DockerCreateIntent is required.")
        if not isinstance(intent.attempt_id, str) or not _ATTEMPT_ID.fullmatch(intent.attempt_id):
            raise DockerCreateAttemptError("Invalid attempt_id.")
        if not isinstance(intent.daemon_id, str) or not intent.daemon_id.strip() or len(intent.daemon_id) > 256:
            raise DockerCreateAttemptError("A pinned Docker daemon ID is required.")
        if not isinstance(intent.execution_id, str) or not _EXECUTION_ID.fullmatch(intent.execution_id):
            raise DockerCreateAttemptError("Invalid execution_id.")
        if not isinstance(intent.task_id, str) or not _EXECUTION_ID.fullmatch(intent.task_id):
            raise DockerCreateAttemptError("Invalid task_id.")
        if not isinstance(intent.worker_id, str) or not _WORKER_ID.fullmatch(intent.worker_id):
            raise DockerCreateAttemptError("Invalid worker_id.")
        for name, value in (("lease_generation", intent.lease_generation),
                            ("worker_registration_generation", intent.worker_registration_generation)):
            if isinstance(value, bool) or not isinstance(value, int) or not 1 <= value <= _MAX_SQLITE_INTEGER:
                raise DockerCreateAttemptError(name + " must be a positive SQLite INTEGER.")
        if not isinstance(intent.invocation_fingerprint, str) or not _DIGEST.fullmatch(intent.invocation_fingerprint):
            raise DockerCreateAttemptError("A canonical invocation SHA-256 fingerprint is required.")
        if isinstance(intent.created_at, bool) or not isinstance(intent.created_at, int) or not 0 <= intent.created_at <= _MAX_SQLITE_INTEGER:
            raise DockerCreateAttemptError("created_at must be a non-negative SQLite INTEGER.")

    def record_intent(self, intent: DockerCreateIntent) -> bool:
        """Persist intent before create; identical retry is a no-op, conflicting retry fails."""
        self._validate_intent(intent)
        values = (intent.attempt_id, intent.daemon_id, intent.execution_id, intent.task_id,
                  intent.worker_id, intent.lease_generation, intent.worker_registration_generation,
                  intent.invocation_fingerprint, intent.created_at)
        try:
            self._db.execute("BEGIN IMMEDIATE")
            row = self._db.execute(
                "SELECT * FROM docker_create_attempts WHERE attempt_id=?", (intent.attempt_id,)
            ).fetchone()
            if row is not None:
                if tuple(row) != values:
                    raise DockerCreateAttemptError("attempt_id already exists with different intent.")
                self._db.commit()
                return False
            self._db.execute("""
                INSERT INTO docker_create_attempts
                (attempt_id,daemon_id,execution_id,task_id,worker_id,lease_generation,
                 worker_registration_generation,invocation_fingerprint,created_at)
                VALUES(?,?,?,?,?,?,?,?,?)
            """, values)
            self._db.commit()
            return True
        except Exception:
            if self._db.in_transaction:
                self._db.rollback()
            raise

    def record_resolution(
        self, attempt_id: str, *, candidate_ids: Sequence[str],
        inventory_complete: bool, observed_daemon_id: str, resolved_at: int,
        force_ambiguous: bool = False,
    ) -> DockerCreateResolution:
        """Persist a single conservative inventory result; never guess on partial data."""
        if not isinstance(attempt_id, str) or not _ATTEMPT_ID.fullmatch(attempt_id):
            raise DockerCreateAttemptError("Invalid attempt_id.")
        if not isinstance(candidate_ids, Sequence) or isinstance(candidate_ids, (str, bytes)) or len(candidate_ids) > 100:
            raise DockerCreateAttemptError("A bounded candidate ID sequence is required.")
        if any(not isinstance(cid, str) or not _CONTAINER_ID.fullmatch(cid) for cid in candidate_ids):
            raise DockerCreateAttemptError("Every candidate must be a canonical full container ID.")
        if len(set(candidate_ids)) != len(candidate_ids):
            raise DockerCreateAttemptError("Duplicate candidate IDs make inventory ambiguous.")
        if not isinstance(inventory_complete, bool) or not isinstance(force_ambiguous, bool):
            raise DockerCreateAttemptError("Inventory and ambiguity evidence flags must be boolean.")
        if (
            not isinstance(observed_daemon_id, str)
            or not observed_daemon_id.strip()
            or len(observed_daemon_id) > 256
        ):
            raise DockerCreateAttemptError("Observed daemon identity must be non-empty and at most 256 characters.")
        if isinstance(resolved_at, bool) or not isinstance(resolved_at, int) or not 0 <= resolved_at <= _MAX_SQLITE_INTEGER:
            raise DockerCreateAttemptError("resolved_at must be a non-negative SQLite INTEGER.")
        try:
            self._db.execute("BEGIN IMMEDIATE")
            intent = self._db.execute(
                "SELECT daemon_id FROM docker_create_attempts WHERE attempt_id=?", (attempt_id,)
            ).fetchone()
            if intent is None:
                raise DockerCreateAttemptError("Create intent must be persisted before resolution.")
            if resolved_at < self._db.execute(
                "SELECT created_at FROM docker_create_attempts WHERE attempt_id=?", (attempt_id,)
            ).fetchone()["created_at"]:
                raise DockerCreateAttemptError(
                    "Resolution time must not precede the persisted create intent."
                )
            same_daemon = intent["daemon_id"] == observed_daemon_id
            if force_ambiguous or not inventory_complete or not same_daemon or len(candidate_ids) > 1:
                status, container_id = "ambiguous", None
            elif len(candidate_ids) == 1:
                status, container_id = "matched", candidate_ids[0]
            else:
                status, container_id = "not_found", None
            encoded = json.dumps(list(candidate_ids), separators=(",", ":"))
            existing = self._db.execute(
                "SELECT * FROM docker_create_attempt_resolutions WHERE attempt_id=?", (attempt_id,)
            ).fetchone()
            values = (attempt_id, status, container_id, encoded, int(inventory_complete),
                      observed_daemon_id, resolved_at)
            if existing is not None:
                # Resolution time is first-write metadata, not part of the
                # evidence identity. Replaying the same evidence later must be
                # idempotent even when the caller's current clock has advanced.
                existing_evidence = tuple(existing)[:-1]
                requested_evidence = values[:-1]
                if existing_evidence != requested_evidence:
                    raise DockerCreateAttemptError("Attempt already has a different immutable resolution.")
                # Validate the persisted row even on the idempotent replay path;
                # a matching subset of fields must not bypass readback validation.
                persisted = self.get_resolution(attempt_id)
                if persisted is None:
                    raise DockerCreateAttemptError("Persisted resolution disappeared during replay.")
                self._db.commit()
                return persisted
            self._db.execute("""
                INSERT INTO docker_create_attempt_resolutions
                (attempt_id,status,container_id,candidate_ids_json,inventory_complete,
                 observed_daemon_id,resolved_at) VALUES(?,?,?,?,?,?,?)
            """, values)
            self._db.commit()
            return DockerCreateResolution(
                attempt_id, status, container_id, tuple(candidate_ids),
                inventory_complete, observed_daemon_id, resolved_at,
            )
        except Exception:
            if self._db.in_transaction:
                self._db.rollback()
            raise

    def get_intent(self, attempt_id: str) -> DockerCreateIntent | None:
        if not isinstance(attempt_id, str) or not _ATTEMPT_ID.fullmatch(attempt_id):
            raise DockerCreateAttemptError("Invalid attempt_id.")
        row = self._db.execute(
            "SELECT * FROM docker_create_attempts WHERE attempt_id=?", (attempt_id,)
        ).fetchone()
        if row is None:
            return None
        intent = DockerCreateIntent(
            row["attempt_id"], row["daemon_id"], row["execution_id"], row["task_id"],
            row["worker_id"], row["lease_generation"], row["worker_registration_generation"],
            row["invocation_fingerprint"], row["created_at"],
        )
        self._validate_intent(intent)
        return intent

    def get_resolution(self, attempt_id: str) -> DockerCreateResolution | None:
        if not isinstance(attempt_id, str) or not _ATTEMPT_ID.fullmatch(attempt_id):
            raise DockerCreateAttemptError("Invalid attempt_id.")
        row = self._db.execute(
            "SELECT * FROM docker_create_attempt_resolutions WHERE attempt_id=?", (attempt_id,)
        ).fetchone()
        if row is None:
            return None
        try:
            ids = json.loads(row["candidate_ids_json"])
        except (TypeError, ValueError) as exc:
            raise DockerCreateAttemptError("Persisted candidate inventory is malformed.") from exc
        if not isinstance(ids, list) or len(ids) > 100 or any(
            not isinstance(cid, str) or not _CONTAINER_ID.fullmatch(cid) for cid in ids
        ):
            raise DockerCreateAttemptError("Persisted candidate inventory is invalid.")
        if len(set(ids)) != len(ids):
            raise DockerCreateAttemptError("Persisted candidate inventory contains duplicates.")
        status = row["status"]
        if not isinstance(status, str) or status not in ("matched", "not_found", "ambiguous"):
            raise DockerCreateAttemptError("Persisted resolution status is invalid.")
        complete_raw = row["inventory_complete"]
        if isinstance(complete_raw, bool) or not isinstance(complete_raw, int) or complete_raw not in (0, 1):
            raise DockerCreateAttemptError("Persisted inventory-completeness flag is invalid.")
        observed_daemon_id = row["observed_daemon_id"]
        if not isinstance(observed_daemon_id, str) or not observed_daemon_id.strip() or len(observed_daemon_id) > 256:
            raise DockerCreateAttemptError("Persisted observed daemon identity is invalid.")
        resolved_at = row["resolved_at"]
        if isinstance(resolved_at, bool) or not isinstance(resolved_at, int) or not 0 <= resolved_at <= _MAX_SQLITE_INTEGER:
            raise DockerCreateAttemptError("Persisted resolution timestamp is invalid.")
        container_id = row["container_id"]
        if container_id is not None and (
            not isinstance(container_id, str) or not _CONTAINER_ID.fullmatch(container_id)
        ):
            raise DockerCreateAttemptError("Persisted container ID is invalid.")
        intent = self.get_intent(attempt_id)
        if intent is None or resolved_at < intent.created_at:
            raise DockerCreateAttemptError("Persisted resolution predates its create intent.")
        complete = complete_raw == 1
        same_daemon = observed_daemon_id == intent.daemon_id
        if status == "matched" and not (
            complete and same_daemon and len(ids) == 1 and container_id == ids[0]
        ):
            raise DockerCreateAttemptError("Persisted matched resolution has inconsistent evidence.")
        if status == "not_found" and not (
            complete and same_daemon and not ids and container_id is None
        ):
            raise DockerCreateAttemptError("Persisted not-found resolution has inconsistent evidence.")
        if status == "ambiguous" and container_id is not None:
            raise DockerCreateAttemptError("Persisted ambiguous resolution cannot authorize a container ID.")
        return DockerCreateResolution(
            row["attempt_id"], row["status"], row["container_id"], tuple(ids),
            bool(row["inventory_complete"]), observed_daemon_id, resolved_at,
        )

    def list_intent_ids_for_audit(self) -> tuple[object, ...]:
        """Return persisted intent keys for a diagnostic audit.

        Rows remain subject to get_intent() validation; this method deliberately
        preserves malformed SQLite values so the auditor can report corruption.
        """
        rows = self._db.execute(
            "SELECT attempt_id FROM docker_create_attempts ORDER BY attempt_id"
        ).fetchall()
        return tuple(row["attempt_id"] for row in rows)

    def list_resolution_ids_for_audit(self) -> tuple[object, ...]:
        """Return persisted resolution keys for a diagnostic audit."""
        rows = self._db.execute(
            "SELECT attempt_id FROM docker_create_attempt_resolutions ORDER BY attempt_id"
        ).fetchall()
        return tuple(row["attempt_id"] for row in rows)

    @contextmanager
    def audit_snapshot(self):
        """Own a read-only transaction for one diagnostic snapshot."""
        if self._db.in_transaction:
            raise RuntimeError("recovery journal audit requires idle SQLite connections")
        previous_query_only = self._db.execute("PRAGMA query_only").fetchone()[0]
        transaction_started = False
        try:
            self._db.execute("PRAGMA query_only=ON")
            self._db.execute("BEGIN")
            transaction_started = True
            yield
        finally:
            try:
                if transaction_started and self._db.in_transaction:
                    self._db.rollback()
            finally:
                self._db.execute(
                    f"PRAGMA query_only={int(bool(previous_query_only))}"
                )

    def close(self) -> None:
        self._db.close()

    def __enter__(self) -> "SQLiteDockerCreateAttemptJournal":
        return self

    def __exit__(self, exc_type, exc, traceback) -> None:
        self.close()
