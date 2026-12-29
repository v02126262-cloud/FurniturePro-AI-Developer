"""Append-only, content-free telemetry for model provider attempts.

Stores provider-reported token counts when available; never estimates tokens.
Prompts, completions, credentials, raw errors and prices are never stored.
"""
from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path
import sqlite3
import uuid
import re


class ProviderUsageLedgerError(RuntimeError):
    """Raised when provider usage telemetry cannot be safely persisted."""


class SQLiteProviderUsageLedger:
    """Explicit SQLite ledger with immutable attempt records and additive schema migration."""

    def __init__(self, db_path: str | Path):
        if not isinstance(db_path, (str, Path)) or not str(db_path).strip():
            raise ValueError("An explicit non-empty usage database path is required.")
        self.db_path = str(db_path)
        try:
            self._connection = sqlite3.connect(self.db_path, timeout=10)
            self._connection.row_factory = sqlite3.Row
            self._connection.execute("PRAGMA busy_timeout = 10000")
            self._connection.executescript(
                """
                CREATE TABLE IF NOT EXISTS provider_request_events (
                    event_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    attempt_id TEXT NOT NULL,
                    occurred_at TEXT NOT NULL,
                    provider_id TEXT NOT NULL,
                    model_id TEXT NOT NULL,
                    role TEXT NOT NULL,
                    task_id TEXT,
                    phase TEXT,
                    execution_id TEXT,
                    request_revision TEXT,
                    event_type TEXT NOT NULL CHECK (event_type IN
                        ('started', 'response_received', 'transport_error_unknown', 'provider_rejected'))
                );
                CREATE INDEX IF NOT EXISTS provider_request_attempt_idx
                    ON provider_request_events(attempt_id, event_id);
                CREATE TABLE IF NOT EXISTS provider_request_reconciliations (
                    attempt_id TEXT PRIMARY KEY,
                    reconciled_at TEXT NOT NULL,
                    actor_id TEXT NOT NULL,
                    resolution TEXT NOT NULL CHECK (resolution IN
                        ('confirmed_received', 'confirmed_not_received', 'indeterminate')),
                    evidence_ref TEXT NOT NULL
                );
                CREATE TRIGGER IF NOT EXISTS provider_reconciliation_no_update
                BEFORE UPDATE ON provider_request_reconciliations
                BEGIN SELECT RAISE(ABORT, 'provider reconciliations are immutable'); END;
                CREATE TRIGGER IF NOT EXISTS provider_reconciliation_no_delete
                BEFORE DELETE ON provider_request_reconciliations
                BEGIN SELECT RAISE(ABORT, 'provider reconciliations are immutable'); END;
                CREATE TABLE IF NOT EXISTS provider_usage_events (
                    event_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    occurred_at TEXT NOT NULL,
                    provider_id TEXT NOT NULL,
                    model_id TEXT NOT NULL,
                    role TEXT NOT NULL,
                    input_chars INTEGER NOT NULL CHECK (input_chars >= 0),
                    output_chars INTEGER NOT NULL CHECK (output_chars >= 0),
                    outcome TEXT NOT NULL CHECK (outcome IN ('success', 'provider_error', 'output_rejected')),
                    error_type TEXT,
                    input_tokens INTEGER CHECK (input_tokens IS NULL OR input_tokens >= 0),
                    output_tokens INTEGER CHECK (output_tokens IS NULL OR output_tokens >= 0)
                );
                """
            )
            request_columns = {row["name"] for row in self._connection.execute(
                "PRAGMA table_info(provider_request_events)"
            )}
            if "task_id" not in request_columns:
                self._connection.execute(
                    "ALTER TABLE provider_request_events ADD COLUMN task_id TEXT"
                )
            if "phase" not in request_columns:
                self._connection.execute(
                    "ALTER TABLE provider_request_events ADD COLUMN phase TEXT"
                )
            if "execution_id" not in request_columns:
                self._connection.execute(
                    "ALTER TABLE provider_request_events ADD COLUMN execution_id TEXT"
                )
            if "request_revision" not in request_columns:
                self._connection.execute(
                    "ALTER TABLE provider_request_events ADD COLUMN request_revision TEXT"
                )
            request_schema = self._connection.execute(
                "SELECT sql FROM sqlite_master WHERE type='table' AND name='provider_request_events'"
            ).fetchone()
            if request_schema is None:
                raise ProviderUsageLedgerError("Provider request event table is missing after initialization.")
            if "'provider_rejected'" not in request_schema["sql"]:
                # SQLite cannot alter a CHECK constraint. Rebuild the append-only
                # table transactionally, preserving event IDs and all legacy rows.
                self._connection.execute("BEGIN IMMEDIATE")
                try:
                    self._connection.execute("DROP TRIGGER IF EXISTS provider_request_no_update")
                    self._connection.execute("DROP TRIGGER IF EXISTS provider_request_no_delete")
                    self._connection.execute("DROP INDEX IF EXISTS provider_request_attempt_idx")
                    self._connection.execute("DROP INDEX IF EXISTS provider_request_task_idx")
                    self._connection.execute(
                        "ALTER TABLE provider_request_events RENAME TO provider_request_events_legacy"
                    )
                    self._connection.execute(
                        """
                        CREATE TABLE provider_request_events (
                            event_id INTEGER PRIMARY KEY AUTOINCREMENT,
                            attempt_id TEXT NOT NULL,
                            occurred_at TEXT NOT NULL,
                            provider_id TEXT NOT NULL,
                            model_id TEXT NOT NULL,
                            role TEXT NOT NULL,
                            task_id TEXT,
                            phase TEXT,
                            execution_id TEXT,
                            request_revision TEXT,
                            event_type TEXT NOT NULL CHECK (event_type IN
                                ('started', 'response_received', 'transport_error_unknown', 'provider_rejected'))
                        )
                        """
                    )
                    self._connection.execute(
                        """
                        INSERT INTO provider_request_events
                        (event_id, attempt_id, occurred_at, provider_id, model_id,
                         role, task_id, phase, execution_id, request_revision, event_type)
                        SELECT event_id, attempt_id, occurred_at, provider_id, model_id,
                               role, task_id, phase, execution_id, request_revision, event_type
                        FROM provider_request_events_legacy ORDER BY event_id
                        """
                    )
                    self._connection.execute("DROP TABLE provider_request_events_legacy")
                    self._connection.commit()
                except Exception:
                    self._connection.rollback()
                    raise
            self._connection.execute(
                "CREATE INDEX IF NOT EXISTS provider_request_attempt_idx "
                "ON provider_request_events(attempt_id, event_id)"
            )
            self._connection.execute(
                "CREATE INDEX IF NOT EXISTS provider_request_task_idx "
                "ON provider_request_events(task_id, phase, event_id)"
            )
            columns = {row["name"] for row in self._connection.execute(
                "PRAGMA table_info(provider_usage_events)"
            )}
            if "input_tokens" not in columns:
                self._connection.execute(
                    "ALTER TABLE provider_usage_events ADD COLUMN input_tokens INTEGER "
                    "CHECK (input_tokens IS NULL OR input_tokens >= 0)"
                )
            if "output_tokens" not in columns:
                self._connection.execute(
                    "ALTER TABLE provider_usage_events ADD COLUMN output_tokens INTEGER "
                    "CHECK (output_tokens IS NULL OR output_tokens >= 0)"
                )
            self._connection.executescript(
                """
                CREATE TRIGGER IF NOT EXISTS provider_request_no_update
                BEFORE UPDATE ON provider_request_events
                BEGIN SELECT RAISE(ABORT, 'provider request events are immutable'); END;
                CREATE TRIGGER IF NOT EXISTS provider_request_no_delete
                BEFORE DELETE ON provider_request_events
                BEGIN SELECT RAISE(ABORT, 'provider request events are immutable'); END;
                CREATE TRIGGER IF NOT EXISTS provider_usage_no_update
                BEFORE UPDATE ON provider_usage_events
                BEGIN SELECT RAISE(ABORT, 'provider usage events are immutable'); END;
                CREATE TRIGGER IF NOT EXISTS provider_usage_no_delete
                BEFORE DELETE ON provider_usage_events
                BEGIN SELECT RAISE(ABORT, 'provider usage events are immutable'); END;
                """
            )
        except (sqlite3.Error, OSError) as exc:
            raise ProviderUsageLedgerError(
                f"Could not initialize provider usage ledger: {type(exc).__name__}"
            ) from exc

    def begin_request(
        self, *, provider_id: str, model_id: str, role: str,
        task_id: str | None = None, phase: str | None = None,
        execution_id: str | None = None, request_revision: str | None = None,
        now: datetime | None = None,
    ) -> str:
        """Durably mark an outbound request before network I/O; stores no prompt."""
        for name, value in (("provider_id", provider_id), ("model_id", model_id), ("role", role)):
            if not isinstance(value, str) or not value.strip():
                raise ValueError(f"{name} must be non-empty text.")
        for name, value in (("task_id", task_id), ("phase", phase)):
            if value is not None and (
                not isinstance(value, str) or not value.strip() or len(value) > 64
                or not all(ch.isalnum() or ch in "._-" for ch in value)
            ):
                raise ValueError(f"{name} must be a short opaque identifier when supplied.")
        if (task_id is None) != (phase is None):
            raise ValueError("task_id and phase must be supplied together.")
        if (execution_id is None) != (request_revision is None):
            raise ValueError("execution_id and request_revision must be supplied together.")
        if execution_id is not None and (
            not isinstance(execution_id, str) or not execution_id.strip() or len(execution_id) > 128
        ):
            raise ValueError("execution_id must be bounded non-empty text.")
        if request_revision is not None and (
            not isinstance(request_revision, str) or len(request_revision) != 64
            or any(ch not in "0123456789abcdef" for ch in request_revision)
        ):
            raise ValueError("request_revision must be a lowercase SHA-256 digest.")
        if execution_id is not None and task_id is None:
            raise ValueError("execution lineage requires task_id and phase.")
        moment = now or datetime.now(timezone.utc)
        if not isinstance(moment, datetime) or moment.tzinfo is None:
            raise ValueError("now must be a timezone-aware datetime.")
        attempt_id = uuid.uuid4().hex
        try:
            with self._connection:
                self._connection.execute(
                    """INSERT INTO provider_request_events
                    (attempt_id, occurred_at, provider_id, model_id, role,
                     task_id, phase, execution_id, request_revision, event_type)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 'started')""",
                    (attempt_id, moment.astimezone(timezone.utc).isoformat(),
                     provider_id, model_id, role, task_id, phase, execution_id, request_revision),
                )
            return attempt_id
        except sqlite3.Error as exc:
            raise ProviderUsageLedgerError(
                f"Could not persist provider request start: {type(exc).__name__}"
            ) from exc

    def finish_request(
        self, attempt_id: str, event_type: str, *, now: datetime | None = None,
    ) -> int:
        """Append provider response, confirmed rejection, or ambiguous-failure evidence once."""
        if not isinstance(attempt_id, str) or not attempt_id.strip():
            raise ValueError("attempt_id must be non-empty text.")
        if event_type not in ("response_received", "transport_error_unknown", "provider_rejected"):
            raise ValueError("Unsupported provider request terminal event.")
        moment = now or datetime.now(timezone.utc)
        if not isinstance(moment, datetime) or moment.tzinfo is None:
            raise ValueError("now must be a timezone-aware datetime.")
        stamp = moment.astimezone(timezone.utc).isoformat()
        try:
            self._connection.execute("BEGIN IMMEDIATE")
            started = self._connection.execute(
                "SELECT * FROM provider_request_events WHERE attempt_id=? AND event_type='started' ORDER BY event_id LIMIT 1",
                (attempt_id,),
            ).fetchone()
            terminal = self._connection.execute(
                "SELECT 1 FROM provider_request_events WHERE attempt_id=? AND event_type!='started' LIMIT 1",
                (attempt_id,),
            ).fetchone()
            if started is None or terminal is not None:
                raise ValueError("Unknown or already finalized provider request attempt.")
            started_at = datetime.fromisoformat(started["occurred_at"])
            if started_at.tzinfo is None or moment.astimezone(timezone.utc) < started_at.astimezone(timezone.utc):
                raise ValueError("Provider request event time cannot precede request start.")
            cursor = self._connection.execute(
                """INSERT INTO provider_request_events
                (attempt_id, occurred_at, provider_id, model_id, role,
                 task_id, phase, execution_id, request_revision, event_type)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                (attempt_id, stamp, started["provider_id"], started["model_id"],
                 started["role"], started["task_id"], started["phase"],
                 started["execution_id"], started["request_revision"], event_type),
            )
            self._connection.commit()
            return int(cursor.lastrowid)
        except ValueError:
            self._connection.rollback()
            raise
        except sqlite3.Error as exc:
            self._connection.rollback()
            raise ProviderUsageLedgerError(
                f"Could not persist provider request result: {type(exc).__name__}"
            ) from exc

    def list_request_events(
        self, *, task_id: str | None = None, phase: str | None = None,
    ) -> tuple[dict, ...]:
        """Return content-free request audit rows, optionally scoped to one task."""
        if (task_id is None) != (phase is None):
            raise ValueError("task_id and phase filters must be supplied together.")
        try:
            if task_id is None:
                rows = self._connection.execute(
                    "SELECT * FROM provider_request_events ORDER BY event_id"
                ).fetchall()
            else:
                rows = self._connection.execute(
                    "SELECT * FROM provider_request_events "
                    "WHERE task_id=? AND phase=? ORDER BY event_id",
                    (task_id, phase),
                ).fetchall()
            return tuple(dict(row) for row in rows)
        except sqlite3.Error as exc:
            raise ProviderUsageLedgerError(
                f"Could not read provider request events: {type(exc).__name__}"
            ) from exc

    def request_attempt(self, attempt_id: str) -> tuple[dict, ...]:
        """Return the content-free event history for one opaque provider attempt."""
        if not isinstance(attempt_id, str) or not attempt_id.strip():
            raise ValueError("attempt_id must be non-empty text.")
        try:
            rows = self._connection.execute(
                "SELECT * FROM provider_request_events WHERE attempt_id=? ORDER BY event_id",
                (attempt_id,),
            ).fetchall()
            return tuple(dict(row) for row in rows)
        except sqlite3.Error as exc:
            raise ProviderUsageLedgerError(
                f"Could not read provider request attempt: {type(exc).__name__}"
            ) from exc

    def unresolved_requests(self) -> tuple[dict, ...]:
        """Return started attempts without a terminal event for manual reconciliation."""
        try:
            rows = self._connection.execute(
                """SELECT s.*,
                    (SELECT t.event_type FROM provider_request_events t
                     WHERE t.attempt_id=s.attempt_id AND t.event_type!='started'
                     ORDER BY t.event_id DESC LIMIT 1) AS terminal_event_type,
                    r.resolution, r.actor_id AS reconciled_by,
                    r.reconciled_at, r.evidence_ref
                FROM provider_request_events s
                LEFT JOIN provider_request_reconciliations r ON r.attempt_id=s.attempt_id
                WHERE s.event_type='started'
                  AND (r.resolution IS NULL OR r.resolution='indeterminate')
                  AND NOT EXISTS (
                    SELECT 1 FROM provider_request_events t
                    WHERE t.attempt_id=s.attempt_id AND t.event_type IN ('response_received','provider_rejected')
                  )
                ORDER BY s.event_id"""
            ).fetchall()
            return tuple(dict(row) for row in rows)
        except sqlite3.Error as exc:
            raise ProviderUsageLedgerError(
                f"Could not read unresolved provider requests: {type(exc).__name__}"
            ) from exc

    def reconcile_request(
        self, attempt_id: str, *, actor_id: str, resolution: str,
        evidence_ref: str, now: datetime | None = None,
    ) -> dict:
        """Append an operator attestation after checking provider-side request history.

        This records an operator's finding; it does not verify the provider claim,
        retry a request, or alter the original immutable request events.
        """
        if not isinstance(attempt_id, str) or not attempt_id.strip():
            raise ValueError("attempt_id must be non-empty text.")
        if not isinstance(actor_id, str) or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._@-]{0,99}", actor_id):
            raise ValueError("actor_id must be a short trusted identifier.")
        if resolution not in ("confirmed_received", "confirmed_not_received", "indeterminate"):
            raise ValueError("Unsupported reconciliation resolution.")
        if not isinstance(evidence_ref, str) or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._:/-]{0,199}", evidence_ref):
            raise ValueError("evidence_ref must be a short opaque provider-side reference.")
        moment = now or datetime.now(timezone.utc)
        if not isinstance(moment, datetime) or moment.tzinfo is None:
            raise ValueError("now must be a timezone-aware datetime.")
        stamp = moment.astimezone(timezone.utc).isoformat()
        try:
            self._connection.execute("BEGIN IMMEDIATE")
            existing = self._connection.execute(
                "SELECT * FROM provider_request_reconciliations WHERE attempt_id=?",
                (attempt_id,),
            ).fetchone()
            if existing is not None:
                if (
                    existing["actor_id"] != actor_id
                    or existing["resolution"] != resolution
                    or existing["evidence_ref"] != evidence_ref
                ):
                    raise ValueError("This provider request already has a different reconciliation attestation.")
                self._connection.commit()
                return dict(existing)
            started = self._connection.execute(
                "SELECT 1 FROM provider_request_events WHERE attempt_id=? AND event_type='started' LIMIT 1",
                (attempt_id,),
            ).fetchone()
            latest = self._connection.execute(
                "SELECT occurred_at FROM provider_request_events WHERE attempt_id=? ORDER BY event_id DESC LIMIT 1",
                (attempt_id,),
            ).fetchone()
            if started is None or latest is None:
                raise ValueError("Unknown provider request attempt.")
            latest_at = datetime.fromisoformat(latest["occurred_at"])
            if latest_at.tzinfo is None or moment.astimezone(timezone.utc) < latest_at.astimezone(timezone.utc):
                raise ValueError("Provider reconciliation time cannot precede the latest request event.")
            terminal = self._connection.execute(
                "SELECT 1 FROM provider_request_events "
                "WHERE attempt_id=? AND event_type IN ('response_received','provider_rejected')",
                (attempt_id,),
            ).fetchone()
            if terminal is not None:
                raise ValueError("A request with a recorded provider response or rejection does not need reconciliation.")
            self._connection.execute(
                """INSERT INTO provider_request_reconciliations
                (attempt_id,reconciled_at,actor_id,resolution,evidence_ref)
                VALUES(?,?,?,?,?)""",
                (attempt_id, stamp, actor_id, resolution, evidence_ref),
            )
            self._connection.commit()
            return {
                "attempt_id": attempt_id, "reconciled_at": stamp,
                "actor_id": actor_id, "resolution": resolution,
                "evidence_ref": evidence_ref,
            }
        except ValueError:
            self._connection.rollback()
            raise
        except sqlite3.IntegrityError as exc:
            self._connection.rollback()
            raise ValueError("This provider request already has a reconciliation record.") from exc
        except sqlite3.Error as exc:
            self._connection.rollback()
            raise ProviderUsageLedgerError(
                f"Could not persist provider request reconciliation: {type(exc).__name__}"
            ) from exc

    def list_reconciliations(self) -> tuple[dict, ...]:
        """Return immutable operator attestations in append order."""
        try:
            rows = self._connection.execute(
                "SELECT * FROM provider_request_reconciliations ORDER BY reconciled_at, attempt_id"
            ).fetchall()
            return tuple(dict(row) for row in rows)
        except sqlite3.Error as exc:
            raise ProviderUsageLedgerError(
                f"Could not read provider request reconciliations: {type(exc).__name__}"
            ) from exc

    def record_attempt(
        self, *, provider_id: str, model_id: str, role: str,
        input_chars: int, output_chars: int, outcome: str,
        error_type: str | None = None, input_tokens: int | None = None,
        output_tokens: int | None = None, now: datetime | None = None,
    ) -> int:
        for name, value in (("provider_id", provider_id), ("model_id", model_id), ("role", role)):
            if not isinstance(value, str) or not value.strip():
                raise ValueError(f"{name} must be non-empty text.")
        for name, value in (("input_chars", input_chars), ("output_chars", output_chars)):
            if not isinstance(value, int) or isinstance(value, bool) or value < 0:
                raise ValueError(f"{name} must be a non-negative integer.")
        for name, value in (("input_tokens", input_tokens), ("output_tokens", output_tokens)):
            if value is not None and (
                not isinstance(value, int) or isinstance(value, bool) or value < 0
            ):
                raise ValueError(f"{name} must be a non-negative integer when supplied.")
        if outcome not in ("success", "provider_error", "output_rejected"):
            raise ValueError("Unsupported provider usage outcome.")
        if error_type is not None and (
            not isinstance(error_type, str) or not error_type.strip() or len(error_type) > 100
        ):
            raise ValueError("error_type must be short non-empty text when supplied.")
        moment = now or datetime.now(timezone.utc)
        if not isinstance(moment, datetime) or moment.tzinfo is None:
            raise ValueError("now must be a timezone-aware datetime.")
        occurred_at = moment.astimezone(timezone.utc).isoformat()
        try:
            with self._connection:
                cursor = self._connection.execute(
                    """INSERT INTO provider_usage_events
                    (occurred_at, provider_id, model_id, role, input_chars,
                     output_chars, outcome, error_type, input_tokens, output_tokens)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                    (occurred_at, provider_id, model_id, role, input_chars,
                     output_chars, outcome, error_type, input_tokens, output_tokens),
                )
                return int(cursor.lastrowid)
        except sqlite3.Error as exc:
            raise ProviderUsageLedgerError(
                f"Could not persist provider usage event: {type(exc).__name__}"
            ) from exc

    def list_events(self, *, provider_id: str | None = None) -> tuple[dict, ...]:
        try:
            if provider_id is None:
                rows = self._connection.execute(
                    "SELECT * FROM provider_usage_events ORDER BY event_id"
                ).fetchall()
            else:
                rows = self._connection.execute(
                    "SELECT * FROM provider_usage_events WHERE provider_id = ? ORDER BY event_id",
                    (provider_id,),
                ).fetchall()
            return tuple(dict(row) for row in rows)
        except sqlite3.Error as exc:
            raise ProviderUsageLedgerError(
                f"Could not read provider usage events: {type(exc).__name__}"
            ) from exc

    def close(self) -> None:
        self._connection.close()

    def __enter__(self) -> "SQLiteProviderUsageLedger":
        return self

    def __exit__(self, exc_type, exc, traceback) -> None:
        self.close()
