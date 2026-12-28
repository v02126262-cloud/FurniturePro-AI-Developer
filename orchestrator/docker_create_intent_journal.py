"""Durable, daemon-pinned intent journal for Docker container creation.

This journal records intent before Docker mutation and binds only a canonical
full container ID afterward. It never performs Docker operations or cleanup.
"""
from __future__ import annotations

from dataclasses import dataclass
import hashlib
import json
from pathlib import Path
import re
import sqlite3
import time
from threading import Lock
from typing import Callable, Mapping
from urllib.parse import quote


_EXECUTION_ID = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")
_DAEMON_ID = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,255}$")
_CONTAINER_ID = re.compile(r"^[0-9a-f]{64}$")
_EVIDENCE = frozenset({"create_response", "daemon_label_reconciliation"})
_INIT_LOCK = Lock()


class DockerCreateIntentError(RuntimeError):
    """Raised when a durable Docker create intent is invalid or conflicts."""


@dataclass(frozen=True)
class DockerCreateIntent:
    execution_id: str
    daemon_id: str
    generation: int
    state: str
    container_id: str | None
    created_at: int
    updated_at: int


@dataclass(frozen=True)
class DockerCreateIntentEvent:
    event_id: int
    event_key: str
    execution_id: str
    daemon_id: str
    generation: int
    event_type: str
    payload: Mapping[str, object]
    occurred_at: int


def read_docker_create_intents(
    db_path: str | Path, *, limit: int = 100,
) -> tuple[DockerCreateIntent, ...]:
    """Read a complete bounded projection snapshot using a read-only SQLite handle."""
    if not isinstance(db_path, (str, Path)) or not str(db_path).strip():
        raise DockerCreateIntentError("An explicit journal database path is required.")
    if isinstance(limit, bool) or not isinstance(limit, int) or not 1 <= limit <= 1000:
        raise DockerCreateIntentError("Intent inventory limit must be an integer from 1 to 1000.")
    path = Path(db_path).expanduser().resolve()
    if not path.is_file():
        raise DockerCreateIntentError("Create-intent journal does not exist.")
    uri = f"file:{quote(str(path), safe='/')}?mode=ro"
    connection = sqlite3.connect(uri, uri=True, timeout=5)
    connection.row_factory = sqlite3.Row
    try:
        connection.execute("PRAGMA query_only=ON")
        connection.execute("BEGIN")
        tables = {
            row["name"] for row in connection.execute(
                "SELECT name FROM sqlite_master WHERE type='table'"
            )
        }
        if "docker_create_intents" not in tables:
            raise DockerCreateIntentError("Create-intent projection table is missing.")
        rows = connection.execute(
            """SELECT execution_id, daemon_id, generation, state, container_id,
                      created_at, updated_at
               FROM docker_create_intents
               ORDER BY created_at, execution_id
               LIMIT ?""",
            (limit + 1,),
        ).fetchall()
        if len(rows) > limit:
            raise DockerCreateIntentError(
                "Create-intent inventory exceeded its bound; completeness cannot be established."
            )
        result = tuple(DockerCreateIntent(
            execution_id=row["execution_id"], daemon_id=row["daemon_id"],
            generation=row["generation"], state=row["state"],
            container_id=row["container_id"], created_at=row["created_at"],
            updated_at=row["updated_at"],
        ) for row in rows)
        connection.execute("COMMIT")
        return result
    except DockerCreateIntentError:
        if connection.in_transaction:
            connection.execute("ROLLBACK")
        raise
    except sqlite3.Error as exc:
        if connection.in_transaction:
            connection.execute("ROLLBACK")
        raise DockerCreateIntentError(
            f"Could not read Docker create-intent inventory: {type(exc).__name__}"
        ) from exc
    finally:
        connection.close()


class SQLiteDockerCreateIntentJournal:
    """Append-only event log plus an atomically updated intent projection."""

    def __init__(self, db_path: str | Path):
        if not isinstance(db_path, (str, Path)) or not str(db_path).strip():
            raise DockerCreateIntentError("An explicit journal database path is required.")
        self.db_path = str(db_path)
        try:
            with _INIT_LOCK:
                self._db = sqlite3.connect(self.db_path, timeout=10, isolation_level=None)
                self._db.row_factory = sqlite3.Row
                self._db.execute("PRAGMA busy_timeout=10000")
                mode = self._db.execute("PRAGMA journal_mode").fetchone()[0]
                if str(mode).lower() != "wal":
                    self._db.execute("PRAGMA journal_mode=WAL")
                self._db.execute("PRAGMA synchronous=FULL")
                self._db.executescript("""
                CREATE TABLE IF NOT EXISTS docker_create_intents (
                    execution_id TEXT PRIMARY KEY,
                    daemon_id TEXT NOT NULL,
                    generation INTEGER NOT NULL CHECK(generation >= 1),
                    state TEXT NOT NULL CHECK(state IN ('pending','ambiguous','bound')),
                    container_id TEXT,
                    created_at INTEGER NOT NULL,
                    updated_at INTEGER NOT NULL,
                    CHECK((state = 'bound' AND container_id IS NOT NULL)
                       OR (state IN ('pending','ambiguous') AND container_id IS NULL))
                );
                CREATE TABLE IF NOT EXISTS docker_create_intent_events (
                    event_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    event_key TEXT NOT NULL UNIQUE,
                    execution_id TEXT NOT NULL,
                    daemon_id TEXT NOT NULL,
                    generation INTEGER NOT NULL CHECK(generation >= 1),
                    event_type TEXT NOT NULL CHECK(event_type IN
                        ('create_intent','create_ambiguous','container_bound')),
                    payload_json TEXT NOT NULL,
                    occurred_at INTEGER NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_docker_create_intent_events_execution
                    ON docker_create_intent_events(execution_id, event_id);
                CREATE TRIGGER IF NOT EXISTS docker_create_intent_events_no_update
                    BEFORE UPDATE ON docker_create_intent_events
                    BEGIN SELECT RAISE(ABORT, 'create intent events are append-only'); END;
                CREATE TRIGGER IF NOT EXISTS docker_create_intent_events_no_delete
                    BEFORE DELETE ON docker_create_intent_events
                    BEGIN SELECT RAISE(ABORT, 'create intent events are append-only'); END;
                """)
        except sqlite3.Error as exc:
            db = getattr(self, "_db", None)
            if db is not None:
                db.close()
            raise DockerCreateIntentError(
                f"Could not initialize Docker create intent journal: {type(exc).__name__}"
            ) from exc

    @staticmethod
    def _validate(execution_id: str, daemon_id: str, generation: int, now_epoch: int) -> None:
        if not isinstance(execution_id, str) or not _EXECUTION_ID.fullmatch(execution_id):
            raise DockerCreateIntentError("Invalid execution ID.")
        if not isinstance(daemon_id, str) or not _DAEMON_ID.fullmatch(daemon_id):
            raise DockerCreateIntentError("A pinned Docker daemon ID is required.")
        if isinstance(generation, bool) or not isinstance(generation, int) or generation < 1:
            raise DockerCreateIntentError("Generation must be a positive integer.")
        if isinstance(now_epoch, bool) or not isinstance(now_epoch, int) or now_epoch < 0:
            raise DockerCreateIntentError("Timestamp must be a non-negative integer.")

    @staticmethod
    def _event_key(execution_id: str, generation: int, event_type: str) -> str:
        raw = f"{execution_id}:{generation}:{event_type}".encode("utf-8")
        return hashlib.sha256(raw).hexdigest()

    def _append_event(
        self, *, execution_id: str, daemon_id: str, generation: int,
        event_type: str, payload: Mapping[str, object], now_epoch: int,
    ) -> bool:
        encoded = json.dumps(dict(payload), ensure_ascii=False, sort_keys=True,
                             separators=(",", ":"), allow_nan=False)
        if len(encoded.encode("utf-8")) > 16_384:
            raise DockerCreateIntentError("Event payload exceeds the 16 KiB limit.")
        key = self._event_key(execution_id, generation, event_type)
        row = self._db.execute(
            "SELECT execution_id,daemon_id,generation,event_type,payload_json "
            "FROM docker_create_intent_events WHERE event_key=?", (key,),
        ).fetchone()
        expected = (execution_id, daemon_id, generation, event_type, encoded)
        if row is not None:
            actual = (row["execution_id"], row["daemon_id"], row["generation"],
                      row["event_type"], row["payload_json"])
            if actual != expected:
                raise DockerCreateIntentError("Idempotency key conflicts with persisted event data.")
            return False
        self._db.execute(
            """INSERT INTO docker_create_intent_events
               (event_key,execution_id,daemon_id,generation,event_type,payload_json,occurred_at)
               VALUES(?,?,?,?,?,?,?)""",
            (key, execution_id, daemon_id, generation, event_type, encoded, now_epoch),
        )
        return True

    def begin_create(
        self, execution_id: str, daemon_id: str, generation: int, *, now_epoch: int,
    ) -> DockerCreateIntent:
        """Durably record create intent; safe to retry with identical identity."""
        self._validate(execution_id, daemon_id, generation, now_epoch)
        try:
            self._db.execute("BEGIN IMMEDIATE")
            row = self._db.execute(
                "SELECT * FROM docker_create_intents WHERE execution_id=?", (execution_id,),
            ).fetchone()
            if row is not None:
                if (row["daemon_id"], row["generation"]) != (daemon_id, generation):
                    raise DockerCreateIntentError("Execution intent is already bound to another daemon or generation.")
                raise DockerCreateIntentError(
                    "A create intent already exists; reconcile it before any further Docker create attempt."
                )
            self._append_event(
                execution_id=execution_id, daemon_id=daemon_id, generation=generation,
                event_type="create_intent", payload={"generation": generation},
                now_epoch=now_epoch,
            )
            self._db.execute(
                """INSERT INTO docker_create_intents
                   (execution_id,daemon_id,generation,state,container_id,created_at,updated_at)
                   VALUES(?,?,?,'pending',NULL,?,?)""",
                (execution_id, daemon_id, generation, now_epoch, now_epoch),
            )
            self._db.execute("COMMIT")
            return self.get(execution_id)
        except Exception:
            if self._db.in_transaction:
                self._db.execute("ROLLBACK")
            raise

    def mark_ambiguous(
        self, execution_id: str, daemon_id: str, generation: int, *, now_epoch: int,
        reason: str,
    ) -> DockerCreateIntent:
        self._validate(execution_id, daemon_id, generation, now_epoch)
        if not isinstance(reason, str) or not reason or len(reason) > 500:
            raise DockerCreateIntentError("A bounded ambiguity reason is required.")
        try:
            self._db.execute("BEGIN IMMEDIATE")
            row = self._require_identity(execution_id, daemon_id, generation)
            if row["state"] == "bound":
                raise DockerCreateIntentError("A bound container cannot become ambiguous.")
            self._append_event(
                execution_id=execution_id, daemon_id=daemon_id, generation=generation,
                event_type="create_ambiguous", payload={"reason": reason},
                now_epoch=now_epoch,
            )
            self._db.execute(
                "UPDATE docker_create_intents SET state='ambiguous',updated_at=? WHERE execution_id=?",
                (now_epoch, execution_id),
            )
            self._db.execute("COMMIT")
            return self.get(execution_id)
        except Exception:
            if self._db.in_transaction:
                self._db.execute("ROLLBACK")
            raise

    def bind_container(
        self, execution_id: str, daemon_id: str, generation: int, container_id: str, *,
        now_epoch: int, evidence: str,
    ) -> DockerCreateIntent:
        """Bind one exact full ID; reconciliation callers must verify daemon and unique label match."""
        self._validate(execution_id, daemon_id, generation, now_epoch)
        if not isinstance(container_id, str) or not _CONTAINER_ID.fullmatch(container_id):
            raise DockerCreateIntentError("A canonical full container ID is required.")
        if not isinstance(evidence, str) or evidence not in _EVIDENCE:
            raise DockerCreateIntentError("Unsupported container binding evidence.")
        try:
            self._db.execute("BEGIN IMMEDIATE")
            row = self._require_identity(execution_id, daemon_id, generation)
            if row["state"] == "bound":
                if row["container_id"] != container_id:
                    raise DockerCreateIntentError("Execution is already bound to a different container.")
                self._db.execute("COMMIT")
                return self.get(execution_id)
            self._append_event(
                execution_id=execution_id, daemon_id=daemon_id, generation=generation,
                event_type="container_bound",
                payload={"container_id": container_id, "evidence": evidence},
                now_epoch=now_epoch,
            )
            self._db.execute(
                """UPDATE docker_create_intents SET state='bound',container_id=?,updated_at=?
                   WHERE execution_id=?""",
                (container_id, now_epoch, execution_id),
            )
            self._db.execute("COMMIT")
            return self.get(execution_id)
        except Exception:
            if self._db.in_transaction:
                self._db.execute("ROLLBACK")
            raise

    def _require_identity(self, execution_id: str, daemon_id: str, generation: int):
        row = self._db.execute(
            "SELECT * FROM docker_create_intents WHERE execution_id=?", (execution_id,),
        ).fetchone()
        if row is None:
            raise DockerCreateIntentError("Create intent must be durable before Docker mutation.")
        if (row["daemon_id"], row["generation"]) != (daemon_id, generation):
            raise DockerCreateIntentError("Create intent daemon or generation does not match.")
        return row

    def get(self, execution_id: str) -> DockerCreateIntent:
        if not isinstance(execution_id, str) or not _EXECUTION_ID.fullmatch(execution_id):
            raise DockerCreateIntentError("Invalid execution ID.")
        row = self._db.execute(
            "SELECT * FROM docker_create_intents WHERE execution_id=?", (execution_id,),
        ).fetchone()
        if row is None:
            raise DockerCreateIntentError("Create intent was not found.")
        return DockerCreateIntent(
            execution_id=row["execution_id"], daemon_id=row["daemon_id"],
            generation=row["generation"], state=row["state"],
            container_id=row["container_id"], created_at=row["created_at"],
            updated_at=row["updated_at"],
        )

    def list_intents(self, *, limit: int = 100) -> tuple[DockerCreateIntent, ...]:
        """Return a complete bounded snapshot through a read-only SQLite handle."""
        return read_docker_create_intents(self.db_path, limit=limit)

    def events(self, execution_id: str) -> tuple[DockerCreateIntentEvent, ...]:
        if not isinstance(execution_id, str) or not _EXECUTION_ID.fullmatch(execution_id):
            raise DockerCreateIntentError("Invalid execution ID.")
        rows = self._db.execute(
            "SELECT * FROM docker_create_intent_events WHERE execution_id=? ORDER BY event_id",
            (execution_id,),
        ).fetchall()
        return tuple(DockerCreateIntentEvent(
            event_id=row["event_id"], event_key=row["event_key"],
            execution_id=row["execution_id"], daemon_id=row["daemon_id"],
            generation=row["generation"], event_type=row["event_type"],
            payload=json.loads(row["payload_json"]), occurred_at=row["occurred_at"],
        ) for row in rows)

    def close(self) -> None:
        self._db.close()

    def __enter__(self) -> "SQLiteDockerCreateIntentJournal":
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self.close()
