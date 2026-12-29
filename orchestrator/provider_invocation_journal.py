"""Durable, content-free identity journal for isolated provider dispatches.

This journal is additive and deliberately separate from legacy provider usage
events. It never stores prompts, credentials, headers, completions, or raw errors.
"""
from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path
import re
import sqlite3


class ProviderInvocationJournalError(RuntimeError):
    """Raised when an invocation identity cannot be safely persisted."""


_ID = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$")
_MODEL_ID = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:/-]{0,255}$")
_DIGEST = re.compile(r"^[0-9a-f]{64}$")
_TERMINAL = frozenset({
    "response_received", "provider_rejected", "transport_error_unknown",
    "cancelled_unknown", "child_exit_unknown",
})
_EVENTS = _TERMINAL | {"dispatch_committed", "child_started"}


class SQLiteProviderInvocationJournal:
    """Append-only dispatch identity journal stored in an explicit SQLite DB."""

    def __init__(self, db_path: str | Path):
        if not isinstance(db_path, (str, Path)) or not str(db_path).strip():
            raise ValueError("An explicit non-empty invocation journal path is required.")
        self.db_path = str(db_path)
        try:
            self._connection = sqlite3.connect(self.db_path, timeout=10)
            self._connection.row_factory = sqlite3.Row
            self._connection.execute("PRAGMA busy_timeout=10000")
            self._connection.execute("PRAGMA foreign_keys=ON")
            self._connection.executescript("""
                CREATE TABLE IF NOT EXISTS provider_invocation_dispatches (
                    attempt_id TEXT PRIMARY KEY,
                    task_id TEXT NOT NULL,
                    worker_id TEXT NOT NULL,
                    lease_generation INTEGER NOT NULL CHECK (lease_generation > 0),
                    execution_id TEXT NOT NULL,
                    request_revision TEXT NOT NULL,
                    phase TEXT NOT NULL,
                    provider_id TEXT NOT NULL,
                    model_id TEXT NOT NULL,
                    role TEXT NOT NULL,
                    request_digest TEXT NOT NULL CHECK (length(request_digest) = 64),
                    created_at TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS provider_invocation_events (
                    event_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    attempt_id TEXT NOT NULL REFERENCES provider_invocation_dispatches(attempt_id),
                    occurred_at TEXT NOT NULL,
                    event_type TEXT NOT NULL CHECK (event_type IN (
                        'dispatch_committed', 'child_started', 'response_received',
                        'provider_rejected', 'transport_error_unknown',
                        'cancelled_unknown', 'child_exit_unknown'
                    ))
                );
                CREATE INDEX IF NOT EXISTS provider_invocation_attempt_idx
                    ON provider_invocation_events(attempt_id, event_id);
                CREATE UNIQUE INDEX IF NOT EXISTS provider_invocation_one_terminal_idx
                    ON provider_invocation_events(attempt_id)
                    WHERE event_type IN (
                        'response_received', 'provider_rejected', 'transport_error_unknown',
                        'cancelled_unknown', 'child_exit_unknown'
                    );
                CREATE TRIGGER IF NOT EXISTS provider_invocation_dispatch_no_update
                BEFORE UPDATE ON provider_invocation_dispatches
                BEGIN SELECT RAISE(ABORT, 'provider invocation dispatches are immutable'); END;
                CREATE TRIGGER IF NOT EXISTS provider_invocation_dispatch_no_delete
                BEFORE DELETE ON provider_invocation_dispatches
                BEGIN SELECT RAISE(ABORT, 'provider invocation dispatches are immutable'); END;
                CREATE TRIGGER IF NOT EXISTS provider_invocation_event_no_update
                BEFORE UPDATE ON provider_invocation_events
                BEGIN SELECT RAISE(ABORT, 'provider invocation events are immutable'); END;
                CREATE TRIGGER IF NOT EXISTS provider_invocation_event_no_delete
                BEFORE DELETE ON provider_invocation_events
                BEGIN SELECT RAISE(ABORT, 'provider invocation events are immutable'); END;
            """)
        except (sqlite3.Error, OSError) as exc:
            raise ProviderInvocationJournalError(
                f"Could not initialize provider invocation journal: {type(exc).__name__}"
            ) from exc

    def close(self) -> None:
        self._connection.close()

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, traceback):
        self.close()
        return False

    @staticmethod
    def _identity(name: str, value: str) -> str:
        if not isinstance(value, str) or not _ID.fullmatch(value):
            raise ValueError(f"{name} must be a bounded opaque identifier.")
        return value

    def commit_dispatch(
        self, *, attempt_id: str, task_id: str, worker_id: str,
        lease_generation: int, execution_id: str, request_revision: str,
        phase: str, provider_id: str, model_id: str, role: str,
        request_digest: str, now: datetime | None = None,
    ) -> dict:
        """Commit one immutable dispatch identity and its first event atomically."""
        fields = {
            "attempt_id": attempt_id, "task_id": task_id, "worker_id": worker_id,
            "execution_id": execution_id, "request_revision": request_revision,
            "phase": phase, "provider_id": provider_id, "model_id": model_id,
            "role": role,
        }
        for name, value in fields.items():
            if name == "model_id":
                if not isinstance(value, str) or not _MODEL_ID.fullmatch(value):
                    raise ValueError("model_id must be a bounded provider model identifier.")
            else:
                self._identity(name, value)
        if isinstance(lease_generation, bool) or not isinstance(lease_generation, int) or lease_generation <= 0:
            raise ValueError("lease_generation must be a positive integer.")
        if not isinstance(request_digest, str) or not _DIGEST.fullmatch(request_digest):
            raise ValueError("request_digest must be a lowercase SHA-256 hex digest.")
        moment = now or datetime.now(timezone.utc)
        if not isinstance(moment, datetime) or moment.tzinfo is None:
            raise ValueError("now must be a timezone-aware datetime.")
        stamp = moment.astimezone(timezone.utc).isoformat()
        values = (
            attempt_id, task_id, worker_id, lease_generation, execution_id,
            request_revision, phase, provider_id, model_id, role, request_digest, stamp,
        )
        try:
            self._connection.execute("BEGIN IMMEDIATE")
            self._connection.execute("""
                INSERT INTO provider_invocation_dispatches
                (attempt_id,task_id,worker_id,lease_generation,execution_id,
                 request_revision,phase,provider_id,model_id,role,request_digest,created_at)
                VALUES (?,?,?,?,?,?,?,?,?,?,?,?)
            """, values)
            self._connection.execute("""
                INSERT INTO provider_invocation_events(attempt_id,occurred_at,event_type)
                VALUES (?,?,'dispatch_committed')
            """, (attempt_id, stamp))
            row = self._connection.execute(
                "SELECT * FROM provider_invocation_dispatches WHERE attempt_id=?",
                (attempt_id,),
            ).fetchone()
            if row is None or tuple(row[key] for key in fields) != tuple(fields.values()):
                raise ProviderInvocationJournalError("Dispatch identity read-back verification failed.")
            self._connection.commit()
            return dict(row)
        except (ValueError, ProviderInvocationJournalError):
            self._connection.rollback()
            raise
        except sqlite3.Error as exc:
            self._connection.rollback()
            raise ProviderInvocationJournalError(
                f"Could not commit provider invocation dispatch: {type(exc).__name__}"
            ) from exc

    def record_event(
        self, attempt_id: str, event_type: str, *, now: datetime | None = None,
    ) -> int:
        """Append child-start or one terminal event; reject invalid lifecycle transitions."""
        self._identity("attempt_id", attempt_id)
        if event_type not in _EVENTS - {"dispatch_committed"}:
            raise ValueError("Unsupported provider invocation lifecycle event.")
        moment = now or datetime.now(timezone.utc)
        if not isinstance(moment, datetime) or moment.tzinfo is None:
            raise ValueError("now must be a timezone-aware datetime.")
        stamp = moment.astimezone(timezone.utc).isoformat()
        try:
            self._connection.execute("BEGIN IMMEDIATE")
            exists = self._connection.execute(
                "SELECT 1 FROM provider_invocation_dispatches WHERE attempt_id=?",
                (attempt_id,),
            ).fetchone()
            rows = self._connection.execute(
                "SELECT event_type, occurred_at FROM provider_invocation_events "
                "WHERE attempt_id=? ORDER BY event_id",
                (attempt_id,),
            ).fetchall()
            history = [row["event_type"] for row in rows]
            if exists is None or not history or history[0] != "dispatch_committed":
                raise ValueError("Unknown or uncommitted provider invocation dispatch.")
            previous_time = datetime.fromisoformat(rows[-1]["occurred_at"])
            if previous_time.tzinfo is None or moment.astimezone(timezone.utc) < previous_time.astimezone(timezone.utc):
                raise ValueError("Provider invocation event time cannot precede the previous lifecycle event.")
            if any(item in _TERMINAL for item in history):
                raise ValueError("Provider invocation dispatch already has a terminal event.")
            if event_type == "child_started":
                if "child_started" in history:
                    raise ValueError("Child startup may be recorded only once.")
            elif event_type in _TERMINAL:
                if event_type in {"response_received", "provider_rejected"} and "child_started" not in history:
                    raise ValueError(
                        "A confirmed child start is required before recording a provider outcome."
                    )
            else:
                raise ValueError("Invalid provider invocation lifecycle transition.")
            cursor = self._connection.execute(
                "INSERT INTO provider_invocation_events(attempt_id,occurred_at,event_type) VALUES (?,?,?)",
                (attempt_id, stamp, event_type),
            )
            self._connection.commit()
            return int(cursor.lastrowid)
        except ValueError:
            self._connection.rollback()
            raise
        except sqlite3.IntegrityError as exc:
            self._connection.rollback()
            raise ProviderInvocationJournalError(
                "Concurrent or duplicate terminal event rejected."
            ) from exc
        except sqlite3.Error as exc:
            self._connection.rollback()
            raise ProviderInvocationJournalError(
                f"Could not append provider invocation event: {type(exc).__name__}"
            ) from exc

    def get_dispatch(self, attempt_id: str) -> dict | None:
        self._identity("attempt_id", attempt_id)
        row = self._connection.execute(
            "SELECT * FROM provider_invocation_dispatches WHERE attempt_id=?",
            (attempt_id,),
        ).fetchone()
        return dict(row) if row is not None else None

    def list_events(self, attempt_id: str) -> tuple[dict, ...]:
        self._identity("attempt_id", attempt_id)
        rows = self._connection.execute(
            "SELECT event_id,attempt_id,occurred_at,event_type "
            "FROM provider_invocation_events WHERE attempt_id=? ORDER BY event_id",
            (attempt_id,),
        ).fetchall()
        return tuple(dict(row) for row in rows)
