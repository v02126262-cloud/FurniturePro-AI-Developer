"""Append-only supplemental observations for Docker create-attempt recovery.

This journal preserves every read-only observation without mutating the
original one-shot resolution record. It is intentionally not wired to Docker
execution or Worker Fleet authorization.
"""
from __future__ import annotations

from contextlib import contextmanager
from dataclasses import dataclass
import hashlib
import json
from pathlib import Path
import re
import sqlite3
import time

from .docker_create_attempt_journal import (
    DockerCreateAttemptError,
    SQLiteDockerCreateAttemptJournal,
)

_ATTEMPT_ID = re.compile(r"^[0-9a-f]{32}$")
_CONTAINER_ID = re.compile(r"^[0-9a-f]{64}$")
_OBSERVATION_ID = re.compile(r"^[0-9a-f]{32}$")
_MAX_SQLITE_INTEGER = (1 << 63) - 1
_ALLOWED_SOURCES = {"resolver", "operator", "reconciler"}


class DockerCreateObservationError(RuntimeError):
    """Raised when an immutable recovery observation is invalid or unavailable."""


@dataclass(frozen=True)
class DockerCreateObservation:
    observation_id: str
    attempt_id: str
    status: str
    candidate_ids: tuple[str, ...]
    inventory_complete: bool
    observed_daemon_id: str
    observed_at: int
    source: str
    reason: str


class SQLiteDockerCreateObservationJournal:
    """Append-only history separate from the immutable first-resolution table."""

    def __init__(self, db_path: str | Path, *, read_only: bool = False):
        if not isinstance(db_path, (str, Path)) or not str(db_path).strip():
            raise DockerCreateObservationError("An explicit observation journal path is required.")
        if not isinstance(read_only, bool):
            raise DockerCreateObservationError("read_only must be boolean.")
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
                raise DockerCreateObservationError(
                    "SQLite journal failed integrity_check."
                )
            if not read_only:
                self._db.execute("BEGIN IMMEDIATE")
            existing = {r["name"] for r in self._db.execute(
                "SELECT name FROM sqlite_master WHERE name NOT LIKE 'sqlite_%'"
            )}
            expected = {
                "docker_create_attempt_observations",
                "docker_create_attempt_observations_no_update",
                "docker_create_attempt_observations_no_delete",
            }
            if existing and existing != expected:
                raise DockerCreateObservationError(
                    "Observation journal has unexpected schema objects."
                )
            if not read_only:
                self._db.execute("""
                    CREATE TABLE IF NOT EXISTS docker_create_attempt_observations (
                        observation_id TEXT PRIMARY KEY,
                        attempt_id TEXT NOT NULL,
                        status TEXT NOT NULL CHECK(status IN ('matched','not_found','ambiguous')),
                        candidate_ids_json TEXT NOT NULL,
                        inventory_complete INTEGER NOT NULL CHECK(inventory_complete IN (0,1)),
                        observed_daemon_id TEXT NOT NULL,
                        observed_at INTEGER NOT NULL,
                        source TEXT NOT NULL CHECK(source IN ('resolver','operator','reconciler')),
                        reason TEXT NOT NULL,
                        evidence_sha256 TEXT NOT NULL CHECK(length(evidence_sha256)=64)
                    )
                """)
                self._db.execute("""
                    CREATE TRIGGER IF NOT EXISTS docker_create_attempt_observations_no_update
                    BEFORE UPDATE ON docker_create_attempt_observations
                    BEGIN SELECT RAISE(ABORT, 'recovery observations are immutable'); END
                """)
                self._db.execute("""
                    CREATE TRIGGER IF NOT EXISTS docker_create_attempt_observations_no_delete
                    BEFORE DELETE ON docker_create_attempt_observations
                    BEGIN SELECT RAISE(ABORT, 'recovery observations are immutable'); END
                """)
            actual = {r["name"] for r in self._db.execute(
                "SELECT name FROM sqlite_master WHERE name NOT LIKE 'sqlite_%'"
            )}
            if actual != expected:
                raise DockerCreateObservationError(
                    "Observation journal has unexpected schema objects."
                )
            expected_columns = (
                ("observation_id", "TEXT", 0, 1),
                ("attempt_id", "TEXT", 1, 0),
                ("status", "TEXT", 1, 0),
                ("candidate_ids_json", "TEXT", 1, 0),
                ("inventory_complete", "INTEGER", 1, 0),
                ("observed_daemon_id", "TEXT", 1, 0),
                ("observed_at", "INTEGER", 1, 0),
                ("source", "TEXT", 1, 0),
                ("reason", "TEXT", 1, 0),
                ("evidence_sha256", "TEXT", 1, 0),
            )
            actual_columns = tuple(
                (row["name"], row["type"].upper(), row["notnull"], row["pk"])
                for row in self._db.execute(
                    "PRAGMA table_info(docker_create_attempt_observations)"
                )
            )
            if actual_columns != expected_columns:
                raise DockerCreateObservationError(
                    "Observation journal table definition is invalid."
                )
            table_row = self._db.execute(
                "SELECT sql FROM sqlite_master WHERE type='table' "
                "AND name='docker_create_attempt_observations'"
            ).fetchone()
            table_sql = " ".join((table_row["sql"] if table_row else "").lower().split())
            required_table_fragments = (
                "check(status in ('matched','not_found','ambiguous'))",
                "check(inventory_complete in (0,1))",
                "check(source in ('resolver','operator','reconciler'))",
                "check(length(evidence_sha256)=64)",
            )
            if any(fragment not in table_sql for fragment in required_table_fragments):
                raise DockerCreateObservationError(
                    "Observation journal table constraints are invalid."
                )
            required_trigger_fragments = {
                "docker_create_attempt_observations_no_update": (
                    "before update on docker_create_attempt_observations",
                    "raise(abort, 'recovery observations are immutable')",
                ),
                "docker_create_attempt_observations_no_delete": (
                    "before delete on docker_create_attempt_observations",
                    "raise(abort, 'recovery observations are immutable')",
                ),
            }
            trigger_sql = {r["name"]: r["sql"] for r in self._db.execute(
                "SELECT name, sql FROM sqlite_master WHERE type='trigger'"
            )}
            for name, fragments in required_trigger_fragments.items():
                sql = " ".join((trigger_sql.get(name) or "").lower().split())
                if any(fragment not in sql for fragment in fragments):
                    raise DockerCreateObservationError(
                        f"Observation journal trigger definition is invalid: {name}."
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
    def _validate(
        observation_id: str, attempt_id: str, candidate_ids: tuple[str, ...],
        inventory_complete: bool, observed_daemon_id: str, observed_at: int,
        source: str, reason: str,
    ) -> None:
        if not isinstance(observation_id, str) or not _OBSERVATION_ID.fullmatch(observation_id):
            raise DockerCreateObservationError("Invalid observation_id.")
        if not isinstance(attempt_id, str) or not _ATTEMPT_ID.fullmatch(attempt_id):
            raise DockerCreateObservationError("Invalid attempt_id.")
        if not isinstance(candidate_ids, tuple) or len(candidate_ids) > 100:
            raise DockerCreateObservationError("A bounded tuple of candidate IDs is required.")
        if any(not isinstance(cid, str) or not _CONTAINER_ID.fullmatch(cid) for cid in candidate_ids):
            raise DockerCreateObservationError("Candidate IDs must be canonical full container IDs.")
        if len(set(candidate_ids)) != len(candidate_ids):
            raise DockerCreateObservationError("Duplicate candidate IDs are not valid evidence.")
        if not isinstance(inventory_complete, bool):
            raise DockerCreateObservationError("inventory_complete must be boolean.")
        if not isinstance(observed_daemon_id, str) or not observed_daemon_id.strip() or len(observed_daemon_id) > 256:
            raise DockerCreateObservationError("Observed daemon identity is required and bounded.")
        if isinstance(observed_at, bool) or not isinstance(observed_at, int) or not 0 <= observed_at <= _MAX_SQLITE_INTEGER:
            raise DockerCreateObservationError("observed_at must be a non-negative SQLite INTEGER.")
        if not isinstance(source, str) or source not in _ALLOWED_SOURCES:
            raise DockerCreateObservationError("Unsupported observation source.")
        if not isinstance(reason, str) or len(reason) > 512:
            raise DockerCreateObservationError("Observation reason must be a string of at most 512 characters.")

    def append_observation(
        self, base_journal: SQLiteDockerCreateAttemptJournal, attempt_id: str, *,
        observation_id: str, candidate_ids: tuple[str, ...],
        inventory_complete: bool, observed_daemon_id: str, observed_at: int,
        source: str, reason: str = "", force_ambiguous: bool = False,
    ) -> DockerCreateObservation:
        """Append one observation; identical IDs replay idempotently, conflicts fail closed."""
        if not isinstance(base_journal, SQLiteDockerCreateAttemptJournal):
            raise DockerCreateObservationError("The original durable create-attempt journal is required.")
        self._validate(
            observation_id, attempt_id, candidate_ids, inventory_complete,
            observed_daemon_id, observed_at, source, reason,
        )
        if not isinstance(force_ambiguous, bool):
            raise DockerCreateObservationError("force_ambiguous must be boolean.")
        intent = base_journal.get_intent(attempt_id)
        if intent is None:
            raise DockerCreateObservationError("Observation requires an existing create intent.")
        if observed_at < intent.created_at:
            raise DockerCreateObservationError("Observation cannot predate the create intent.")
        same_daemon = observed_daemon_id == intent.daemon_id
        if force_ambiguous or not inventory_complete or not same_daemon or len(candidate_ids) > 1:
            status = "ambiguous"
        elif len(candidate_ids) == 1:
            status = "matched"
        else:
            status = "not_found"
        if status == "matched" and reason:
            # A positive match may carry context, but no caller-supplied claim of authorization.
            if len(reason) > 512:
                raise DockerCreateObservationError("Reason is too long.")
        encoded = json.dumps(list(candidate_ids), separators=(",", ":"))
        evidence = {
            "observation_id": observation_id, "attempt_id": attempt_id,
            "status": status, "candidate_ids": list(candidate_ids),
            "inventory_complete": inventory_complete,
            "observed_daemon_id": observed_daemon_id, "observed_at": observed_at,
            "source": source, "reason": reason,
        }
        digest = hashlib.sha256(json.dumps(
            evidence, sort_keys=True, separators=(",", ":")
        ).encode("utf-8")).hexdigest()
        values = (
            observation_id, attempt_id, status, encoded, int(inventory_complete),
            observed_daemon_id, observed_at, source, reason, digest,
        )
        try:
            self._db.execute("BEGIN IMMEDIATE")
            existing = self._db.execute(
                "SELECT * FROM docker_create_attempt_observations WHERE observation_id=?",
                (observation_id,),
            ).fetchone()
            if existing is not None:
                if tuple(existing) != values:
                    raise DockerCreateObservationError(
                        "observation_id already exists with different evidence."
                    )
                self._db.commit()
                return self._from_row(existing)
            self._db.execute("""
                INSERT INTO docker_create_attempt_observations
                (observation_id,attempt_id,status,candidate_ids_json,inventory_complete,
                 observed_daemon_id,observed_at,source,reason,evidence_sha256)
                VALUES(?,?,?,?,?,?,?,?,?,?)
            """, values)
            self._db.commit()
            return DockerCreateObservation(
                observation_id, attempt_id, status, candidate_ids,
                inventory_complete, observed_daemon_id, observed_at, source, reason,
            )
        except Exception:
            if self._db.in_transaction:
                self._db.rollback()
            raise

    @staticmethod
    def _from_row(row: sqlite3.Row) -> DockerCreateObservation:
        if not isinstance(row["observation_id"], str) or not _OBSERVATION_ID.fullmatch(row["observation_id"]):
            raise DockerCreateObservationError("Persisted observation ID is invalid.")
        if not isinstance(row["attempt_id"], str) or not _ATTEMPT_ID.fullmatch(row["attempt_id"]):
            raise DockerCreateObservationError("Persisted attempt ID is invalid.")
        if row["status"] not in ("matched", "not_found", "ambiguous"):
            raise DockerCreateObservationError("Persisted observation status is invalid.")
        if row["source"] not in _ALLOWED_SOURCES:
            raise DockerCreateObservationError("Persisted observation source is invalid.")
        if row["inventory_complete"] not in (0, 1):
            raise DockerCreateObservationError("Persisted inventory-completeness flag is invalid.")
        if isinstance(row["observed_at"], bool) or not isinstance(row["observed_at"], int) or not 0 <= row["observed_at"] <= _MAX_SQLITE_INTEGER:
            raise DockerCreateObservationError("Persisted observation timestamp is invalid.")
        if not isinstance(row["observed_daemon_id"], str) or not row["observed_daemon_id"].strip() or len(row["observed_daemon_id"]) > 256:
            raise DockerCreateObservationError("Persisted daemon identity is invalid.")
        if not isinstance(row["reason"], str) or len(row["reason"]) > 512:
            raise DockerCreateObservationError("Persisted observation reason is invalid.")
        try:
            ids = json.loads(row["candidate_ids_json"])
        except (TypeError, ValueError) as exc:
            raise DockerCreateObservationError("Persisted candidate evidence is malformed.") from exc
        if not isinstance(ids, list) or len(ids) > 100 or any(
            not isinstance(cid, str) or not _CONTAINER_ID.fullmatch(cid) for cid in ids
        ) or len(set(ids)) != len(ids):
            raise DockerCreateObservationError("Persisted candidate evidence is invalid.")
        complete = row["inventory_complete"] == 1
        if row["status"] == "matched" and not (complete and len(ids) == 1):
            raise DockerCreateObservationError(
                "Persisted matched observation has inconsistent inventory evidence."
            )
        if row["status"] == "not_found" and not (complete and not ids):
            raise DockerCreateObservationError(
                "Persisted not-found observation has inconsistent inventory evidence."
            )
        evidence = {
            "observation_id": row["observation_id"], "attempt_id": row["attempt_id"],
            "status": row["status"], "candidate_ids": ids,
            "inventory_complete": complete,
            "observed_daemon_id": row["observed_daemon_id"],
            "observed_at": row["observed_at"], "source": row["source"],
            "reason": row["reason"],
        }
        digest = hashlib.sha256(json.dumps(
            evidence, sort_keys=True, separators=(",", ":")
        ).encode("utf-8")).hexdigest()
        if digest != row["evidence_sha256"]:
            raise DockerCreateObservationError("Persisted observation digest does not match.")
        return DockerCreateObservation(
            row["observation_id"], row["attempt_id"], row["status"], tuple(ids),
            bool(row["inventory_complete"]), row["observed_daemon_id"],
            row["observed_at"], row["source"], row["reason"],
        )

    def list_observations(self, attempt_id: str) -> tuple[DockerCreateObservation, ...]:
        if not isinstance(attempt_id, str) or not _ATTEMPT_ID.fullmatch(attempt_id):
            raise DockerCreateObservationError("Invalid attempt_id.")
        rows = self._db.execute(
            "SELECT * FROM docker_create_attempt_observations WHERE attempt_id=? ORDER BY observed_at, observation_id",
            (attempt_id,),
        ).fetchall()
        return tuple(self._from_row(row) for row in rows)

    def read_all_for_audit(
        self,
    ) -> tuple[tuple[object, DockerCreateObservation | None, str | None], ...]:
        """Read and validate every observation for the diagnostic auditor.

        Each result preserves the raw attempt key and either a typed immutable
        observation or a bounded validation error. The caller owns any
        surrounding read transaction.
        """
        rows = self._db.execute(
            "SELECT * FROM docker_create_attempt_observations ORDER BY observed_at, observation_id"
        ).fetchall()
        entries = []
        for row in rows:
            raw_attempt_id = row["attempt_id"]
            try:
                item = self._from_row(row)
                entries.append((raw_attempt_id, item, None))
            except (DockerCreateObservationError, ValueError, TypeError, KeyError) as exc:
                entries.append((raw_attempt_id, None, str(exc)[:512]))
        return tuple(entries)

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

    def __enter__(self) -> "SQLiteDockerCreateObservationJournal":
        return self

    def __exit__(self, exc_type, exc, traceback) -> None:
        self.close()
