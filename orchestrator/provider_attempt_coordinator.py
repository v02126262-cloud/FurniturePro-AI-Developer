"""Parent-owned SQLite provider-attempt preparation primitives.

This module deliberately prepares durable accounting state only. It never performs
provider I/O, launches a child, or changes queue state.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
import re
import sqlite3


_ATTEMPT_ID = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$")
_DIGEST = re.compile(r"^[a-f0-9]{64}$")


class ProviderAttemptError(RuntimeError):
    """A provider attempt cannot be prepared safely."""


@dataclass(frozen=True)
class PreparedProviderAttempt:
    attempt_id: str
    task_id: str
    worker_id: str
    lease_generation: int
    provider_id: str
    model_id: str
    utc_date: str
    daily_request_count: int
    state: str
    token_reservation_id: str | None = None
    reserved_max_tokens: int | None = None


class SQLiteProviderAttemptCoordinator:
    """Prepare a fenced attempt and request-quota reservation in one SQLite tx.

    The caller supplies one connection to the same database that owns queued_tasks,
    provider_daily_usage, and provider_request_events. This class does not own it.
    """

    def __init__(self, connection: sqlite3.Connection):
        if not callable(getattr(connection, "execute", None)):
            raise ValueError("A SQLite connection is required.")
        if connection.in_transaction:
            raise ProviderAttemptError("Coordinator initialization requires an idle connection.")
        self.connection = connection
        self.connection.row_factory = sqlite3.Row
        try:
            # SQLite disables FK enforcement by default on each connection. This
            # coordinator relies on the reservation -> attempt relationship, so
            # explicitly enable and verify enforcement before creating its schema.
            connection.execute("PRAGMA foreign_keys = ON")
            foreign_keys_enabled = connection.execute(
                "PRAGMA foreign_keys"
            ).fetchone()[0]
            if foreign_keys_enabled != 1:
                raise ProviderAttemptError(
                    "SQLite foreign-key enforcement could not be enabled."
                )
        except sqlite3.Error as exc:
            raise ProviderAttemptError(
                f"Could not enable SQLite foreign-key enforcement: {type(exc).__name__}"
            ) from exc
        required = {"queued_tasks", "provider_daily_usage", "provider_request_events"}
        present = {
            row["name"] for row in connection.execute(
                "SELECT name FROM sqlite_master WHERE type='table'"
            ).fetchall()
        }
        missing = required - present
        if missing:
            raise ProviderAttemptError(
                "The shared database is missing required worker tables: "
                + ", ".join(sorted(missing))
            )
        try:
            connection.execute("""
                CREATE TABLE IF NOT EXISTS provider_attempts (
                    attempt_id TEXT PRIMARY KEY,
                    task_id TEXT NOT NULL,
                    worker_id TEXT NOT NULL,
                    lease_generation INTEGER NOT NULL CHECK (lease_generation > 0),
                    provider_id TEXT NOT NULL,
                    model_id TEXT NOT NULL,
                    role TEXT NOT NULL,
                    phase TEXT,
                    request_digest TEXT NOT NULL CHECK (length(request_digest) = 64),
                    state TEXT NOT NULL CHECK (state IN
                        ('prepared','dispatch_intent','success','failure','unknown','not_sent')),
                    utc_date TEXT NOT NULL,
                    daily_request_count INTEGER NOT NULL CHECK (daily_request_count > 0),
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL,
                    token_reservation_id TEXT,
                    token_daily_limit INTEGER,
                    reserved_max_tokens INTEGER,
                    input_tokens INTEGER,
                    output_tokens INTEGER
                )
            """)
            attempt_columns = {
                row["name"] for row in connection.execute(
                    "PRAGMA table_info(provider_attempts)"
                ).fetchall()
            }
            for column, declaration in (
                ("token_reservation_id", "TEXT"),
                ("token_daily_limit", "INTEGER"),
                ("reserved_max_tokens", "INTEGER"),
                ("input_tokens", "INTEGER"),
                ("output_tokens", "INTEGER"),
            ):
                if column not in attempt_columns:
                    connection.execute(
                        f"ALTER TABLE provider_attempts ADD COLUMN {column} {declaration}"
                    )
            connection.execute("""
                CREATE UNIQUE INDEX IF NOT EXISTS provider_attempt_token_reservation_once
                ON provider_attempts(token_reservation_id)
                WHERE token_reservation_id IS NOT NULL
            """)
            connection.execute("""
                CREATE TABLE IF NOT EXISTS provider_attempt_request_reservations (
                    attempt_id TEXT PRIMARY KEY REFERENCES provider_attempts(attempt_id),
                    provider_id TEXT NOT NULL,
                    utc_date TEXT NOT NULL,
                    daily_limit INTEGER NOT NULL CHECK (daily_limit > 0),
                    reserved_at TEXT NOT NULL,
                    daily_request_count INTEGER NOT NULL CHECK (daily_request_count > 0)
                )
            """)
            connection.commit()
        except sqlite3.Error as exc:
            connection.rollback()
            raise ProviderAttemptError(
                f"Could not initialize provider-attempt coordinator: {type(exc).__name__}"
            ) from exc

    @staticmethod
    def _token_schema_columns(db: sqlite3.Connection) -> bool:
        required = {
            "provider_token_budget_limits": {"provider_id", "model_id", "daily_limit", "configured_at", "limit_id"},
            "provider_daily_token_events": {"event_id", "provider_id", "model_id", "utc_date", "input_tokens", "output_tokens", "metered"},
            "provider_token_reservations": {"reservation_id", "provider_id", "model_id", "utc_date", "reserved_tokens", "created_at", "attempt_id"},
            "provider_token_reservation_events": {"event_id", "reservation_id", "provider_id", "model_id", "utc_date", "event_type", "token_count", "recorded_at", "usage_event_id", "attempt_id"},
        }
        for table, expected in required.items():
            actual = {
                row["name"] for row in db.execute(f"PRAGMA table_info({table})").fetchall()
            }
            if not expected.issubset(actual):
                return False
        required_objects = {
            "provider_token_reservation_reserved_once": "index",
            "provider_token_reservation_terminal_once": "index",
            "provider_token_reservation_dispatch_once": "index",
            "provider_token_reservation_attempt_once": "index",
            "provider_token_reservation_usage_once": "index",
            "provider_token_reservation_event_validate_insert": "trigger",
            "provider_token_reservation_delete_requires_terminal": "trigger",
            "provider_token_reservation_events_no_update": "trigger",
            "provider_token_reservation_events_no_delete": "trigger",
            "provider_daily_token_no_update": "trigger",
            "provider_daily_token_no_delete": "trigger",
        }
        objects = {
            row["name"]: row["type"]
            for row in db.execute(
                "SELECT name,type FROM sqlite_master WHERE type IN ('index','trigger')"
            ).fetchall()
        }
        return all(objects.get(name) == kind for name, kind in required_objects.items())

    @staticmethod
    def _validate_token_reservation_replay(
        db: sqlite3.Connection, reservation_id: str, attempt_id: str,
        provider_id: str, model_id: str, utc_date: str, reserved_max_tokens: int,
        attempt_state: str,
    ) -> None:
        active = db.execute(
            """SELECT provider_id,model_id,utc_date,reserved_tokens,attempt_id
               FROM provider_token_reservations WHERE reservation_id=?""",
            (reservation_id,),
        ).fetchone()
        events = db.execute(
            """SELECT event_type,provider_id,model_id,utc_date,token_count,
                      usage_event_id,attempt_id
               FROM provider_token_reservation_events
               WHERE reservation_id=? ORDER BY event_id""",
            (reservation_id,),
        ).fetchall()
        allowed_types = {"reserved", "dispatch_intent", "settled", "unknown", "not_sent"}
        if any(e["event_type"] not in allowed_types for e in events):
            raise ProviderAttemptError("The token reservation journal contains an unknown event type.")
        reserved = [e for e in events if e["event_type"] == "reserved"]
        dispatch = [e for e in events if e["event_type"] == "dispatch_intent"]
        terminal = [e for e in events if e["event_type"] in ("settled", "unknown", "not_sent")]
        if len(reserved) != 1 or len(dispatch) > 1 or len(terminal) > 1:
            raise ProviderAttemptError("The token reservation lifecycle journal is inconsistent.")
        start = reserved[0]
        if (
            start["provider_id"] != provider_id or start["model_id"] != model_id
            or start["utc_date"] != utc_date or start["attempt_id"] != attempt_id
            or start["token_count"] != reserved_max_tokens
        ):
            raise ProviderAttemptError("The durable token reservation identity does not match the provider attempt.")
        for event in events:
            if (
                event["provider_id"] != provider_id or event["model_id"] != model_id
                or event["utc_date"] != utc_date or event["attempt_id"] != attempt_id
            ):
                raise ProviderAttemptError("A token reservation lifecycle event has conflicting identity.")
        if active is not None:
            if (
                active["provider_id"] != provider_id or active["model_id"] != model_id
                or active["utc_date"] != utc_date or active["attempt_id"] != attempt_id
                or active["reserved_tokens"] != reserved_max_tokens or terminal
            ):
                raise ProviderAttemptError("The active token reservation conflicts with its durable journal.")
            if dispatch and (dispatch[0]["token_count"] != 0 or dispatch[0]["usage_event_id"] is not None):
                raise ProviderAttemptError("The token dispatch-intent event has an invalid shape.")
            if (attempt_state == "prepared" and dispatch) or (attempt_state == "dispatch_intent" and len(dispatch) != 1):
                raise ProviderAttemptError("The provider attempt state conflicts with its active token lifecycle journal.")
            if attempt_state not in ("prepared", "dispatch_intent"):
                raise ProviderAttemptError("A terminal provider attempt still has an active token reservation.")
            return
        if attempt_state in ("prepared", "dispatch_intent"):
            raise ProviderAttemptError("A non-terminal provider attempt has no active token reservation.")
        if len(terminal) != 1:
            raise ProviderAttemptError("The token reservation is neither active nor durably finalized.")
        end = terminal[0]
        expected_terminal = {"success": "settled", "failure": "settled", "unknown": "unknown", "not_sent": "not_sent"}.get(attempt_state)
        if end["event_type"] != expected_terminal:
            raise ProviderAttemptError("The provider attempt state conflicts with its terminal token journal.")
        if end["event_type"] == "not_sent":
            if dispatch or end["token_count"] != 0 or end["usage_event_id"] is not None:
                raise ProviderAttemptError("The not-sent token reservation evidence is inconsistent.")
            return
        if len(dispatch) != 1 or dispatch[0]["token_count"] != 0 or dispatch[0]["usage_event_id"] is not None:
            raise ProviderAttemptError("A finalized dispatched reservation has no valid dispatch-intent evidence.")
        usage = db.execute(
            """SELECT provider_id,model_id,utc_date,input_tokens,output_tokens,metered
               FROM provider_daily_token_events WHERE event_id=?""",
            (end["usage_event_id"],),
        ).fetchone()
        if usage is None:
            raise ProviderAttemptError("The terminal token event has no exact usage evidence.")
        exact_identity = (
            usage["provider_id"] == provider_id and usage["model_id"] == model_id
            and usage["utc_date"] == utc_date
        )
        if end["event_type"] == "settled":
            valid_usage = (
                usage["metered"] == 1 and usage["input_tokens"] is not None
                and usage["output_tokens"] is not None
                and usage["input_tokens"] + usage["output_tokens"] == end["token_count"]
            )
        else:
            valid_usage = (
                usage["metered"] == 0 and usage["input_tokens"] is None
                and usage["output_tokens"] is None and end["token_count"] == 0
            )
        if not exact_identity or not valid_usage:
            raise ProviderAttemptError("The terminal token event does not match exact immutable usage evidence.")

    def mark_dispatch_intent(
        self, attempt_id: str, now: datetime | None = None,
    ) -> PreparedProviderAttempt:
        """Atomically mark provider dispatch in both coordinator and token journals."""
        if not isinstance(attempt_id, str) or not _ATTEMPT_ID.fullmatch(attempt_id):
            raise ValueError("attempt_id must be 1-128 safe ASCII characters.")
        moment = self._utc(now)
        db = self.connection
        if db.in_transaction:
            raise ProviderAttemptError("Coordinator requires an idle connection; nested transactions are refused.")
        try:
            db.execute("BEGIN IMMEDIATE")
            attempt = db.execute(
                "SELECT * FROM provider_attempts WHERE attempt_id=?", (attempt_id,)
            ).fetchone()
            if attempt is None:
                raise ProviderAttemptError("The provider attempt does not exist.")
            if attempt["state"] == "dispatch_intent":
                if attempt["token_reservation_id"]:
                    self._validate_token_reservation_replay(
                        db, attempt["token_reservation_id"], attempt_id,
                        attempt["provider_id"], attempt["model_id"], attempt["utc_date"],
                        attempt["reserved_max_tokens"], attempt["state"],
                    )
                raise ProviderAttemptError(
                    "Dispatch intent is already durable; replay is ambiguous and must never authorize another provider call."
                )
            if attempt["state"] != "prepared":
                raise ProviderAttemptError("Only a prepared provider attempt can enter dispatch.")
            claim = db.execute(
                """SELECT status,worker_id,lease_generation,lease_until
                   FROM queued_tasks WHERE task_id=?""",
                (attempt["task_id"],),
            ).fetchone()
            if (
                claim is None or claim["status"] != "claimed"
                or claim["worker_id"] != attempt["worker_id"]
                or claim["lease_generation"] != attempt["lease_generation"]
            ):
                raise ProviderAttemptError("The task lease no longer matches the provider attempt.")
            try:
                lease_until = datetime.fromisoformat(claim["lease_until"])
            except (TypeError, ValueError):
                raise ProviderAttemptError("The task lease expiry is invalid.") from None
            if lease_until.tzinfo is None or lease_until.astimezone(timezone.utc) <= moment:
                raise ProviderAttemptError("The task lease has expired before provider dispatch.")
            reservation_id = attempt["token_reservation_id"]
            if reservation_id:
                if not self._token_schema_columns(db):
                    raise ProviderAttemptError("The token reservation ledger schema is incompatible.")
                reservation = db.execute(
                    """SELECT provider_id,model_id,utc_date,reserved_tokens,attempt_id
                       FROM provider_token_reservations WHERE reservation_id=?""",
                    (reservation_id,),
                ).fetchone()
                if reservation is None or (
                    reservation["provider_id"] != attempt["provider_id"]
                    or reservation["model_id"] != attempt["model_id"]
                    or reservation["utc_date"] != attempt["utc_date"]
                    or reservation["reserved_tokens"] != attempt["reserved_max_tokens"]
                    or reservation["attempt_id"] != attempt_id
                ):
                    raise ProviderAttemptError("The active token reservation does not match the provider attempt.")
                prior = db.execute(
                    """SELECT COUNT(*) FROM provider_token_reservation_events
                       WHERE reservation_id=? AND event_type='dispatch_intent'""",
                    (reservation_id,),
                ).fetchone()[0]
                if prior:
                    raise ProviderAttemptError("The token journal already has dispatch intent while the attempt is prepared.")
                db.execute(
                    """INSERT INTO provider_token_reservation_events
                       (reservation_id,provider_id,model_id,utc_date,event_type,token_count,
                        recorded_at,attempt_id)
                       VALUES (?,?,?,?, 'dispatch_intent',0,?,?)""",
                    (reservation_id, attempt["provider_id"], attempt["model_id"],
                     attempt["utc_date"], moment.isoformat(), attempt_id),
                )
            db.execute(
                """UPDATE provider_attempts SET state='dispatch_intent',updated_at=?
                   WHERE attempt_id=? AND state='prepared'""",
                (moment.isoformat(), attempt_id),
            )
            if db.execute("SELECT changes()").fetchone()[0] != 1:
                raise ProviderAttemptError("The provider attempt changed during dispatch preparation.")
            db.commit()
            return PreparedProviderAttempt(
                attempt_id, attempt["task_id"], attempt["worker_id"],
                attempt["lease_generation"], attempt["provider_id"], attempt["model_id"],
                attempt["utc_date"], attempt["daily_request_count"], "dispatch_intent",
                reservation_id, attempt["reserved_max_tokens"],
            )
        except ProviderAttemptError:
            db.rollback()
            raise
        except sqlite3.Error as exc:
            db.rollback()
            raise ProviderAttemptError(
                f"Could not persist provider dispatch intent: {type(exc).__name__}"
            ) from exc
        except Exception:
            db.rollback()
            raise

    def finalize_attempt(
        self, attempt_id: str, outcome: str, *,
        input_tokens: int | None = None, output_tokens: int | None = None,
        now: datetime | None = None,
    ) -> PreparedProviderAttempt:
        """Atomically persist provider outcome and exact token terminal evidence."""
        if not isinstance(attempt_id, str) or not _ATTEMPT_ID.fullmatch(attempt_id):
            raise ValueError("attempt_id must be 1-128 safe ASCII characters.")
        if outcome not in ("success", "failure", "unknown", "not_sent"):
            raise ValueError("outcome must be success, failure, unknown, or not_sent.")
        if outcome in ("success", "failure"):
            for name, value in (("input_tokens", input_tokens), ("output_tokens", output_tokens)):
                if not isinstance(value, int) or isinstance(value, bool) or value < 0:
                    raise ValueError(f"{name} must be a non-negative integer for a metered outcome.")
        elif input_tokens is not None or output_tokens is not None:
            raise ValueError("Token counts are accepted only for success or failure outcomes.")
        moment = self._utc(now)
        db = self.connection
        if db.in_transaction:
            raise ProviderAttemptError("Coordinator requires an idle connection; nested transactions are refused.")
        try:
            db.execute("BEGIN IMMEDIATE")
            attempt = db.execute(
                "SELECT * FROM provider_attempts WHERE attempt_id=?", (attempt_id,)
            ).fetchone()
            if attempt is None:
                raise ProviderAttemptError("The provider attempt does not exist.")
            reservation_id = attempt["token_reservation_id"]
            if attempt["state"] in ("success", "failure", "unknown", "not_sent"):
                if attempt["state"] != outcome:
                    raise ProviderAttemptError("The provider attempt was already finalized with a different outcome.")
                if (attempt["input_tokens"] != input_tokens
                        or attempt["output_tokens"] != output_tokens):
                    raise ProviderAttemptError("The replayed provider usage differs from the original terminal outcome.")
                if reservation_id:
                    if not self._token_schema_columns(db):
                        raise ProviderAttemptError("The token reservation ledger schema is incompatible.")
                    self._validate_token_reservation_replay(
                        db, reservation_id, attempt_id, attempt["provider_id"],
                        attempt["model_id"], attempt["utc_date"], attempt["reserved_max_tokens"], attempt["state"],
                    )
                    terminal = db.execute(
                        """SELECT event_type,token_count,usage_event_id
                           FROM provider_token_reservation_events
                           WHERE reservation_id=? AND event_type IN ('settled','unknown','not_sent')""",
                        (reservation_id,),
                    ).fetchone()
                    expected_event = "settled" if outcome in ("success", "failure") else outcome
                    expected_tokens = input_tokens + output_tokens if outcome in ("success", "failure") else 0
                    usage = None if terminal is None or terminal["usage_event_id"] is None else db.execute(
                        "SELECT input_tokens,output_tokens,metered FROM provider_daily_token_events WHERE event_id=?",
                        (terminal["usage_event_id"],),
                    ).fetchone()
                    exact_usage = (
                        usage is not None and usage["metered"] == 1
                        and usage["input_tokens"] == input_tokens
                        and usage["output_tokens"] == output_tokens
                    ) if outcome in ("success", "failure") else True
                    if (
                        terminal is None or terminal["event_type"] != expected_event
                        or (outcome in ("success", "failure") and
                            (terminal["token_count"] != expected_tokens or not exact_usage))
                    ):
                        raise ProviderAttemptError("The finalized attempt does not match its immutable terminal evidence.")
                db.commit()
                return PreparedProviderAttempt(
                    attempt_id, attempt["task_id"], attempt["worker_id"],
                    attempt["lease_generation"], attempt["provider_id"], attempt["model_id"],
                    attempt["utc_date"], attempt["daily_request_count"], attempt["state"],
                    reservation_id, attempt["reserved_max_tokens"],
                )
            expected_state = "prepared" if outcome == "not_sent" else "dispatch_intent"
            if attempt["state"] != expected_state:
                raise ProviderAttemptError("The provider attempt state does not permit this terminal outcome.")
            if reservation_id:
                if not self._token_schema_columns(db):
                    raise ProviderAttemptError("The token reservation ledger schema is incompatible.")
                self._validate_token_reservation_replay(
                    db, reservation_id, attempt_id, attempt["provider_id"],
                    attempt["model_id"], attempt["utc_date"], attempt["reserved_max_tokens"], attempt["state"],
                )
                reservation = db.execute(
                    """SELECT provider_id,model_id,utc_date,reserved_tokens,attempt_id
                       FROM provider_token_reservations WHERE reservation_id=?""",
                    (reservation_id,),
                ).fetchone()
                if reservation is None:
                    raise ProviderAttemptError("The active token reservation is missing before finalization.")
                if outcome == "not_sent":
                    dispatch = db.execute(
                        """SELECT COUNT(*) FROM provider_token_reservation_events
                           WHERE reservation_id=? AND event_type='dispatch_intent'""",
                        (reservation_id,),
                    ).fetchone()[0]
                    if dispatch:
                        raise ProviderAttemptError("A dispatched provider attempt cannot be finalized as not_sent.")
                    event_type, token_count, usage_event_id = "not_sent", 0, None
                else:
                    dispatch = db.execute(
                        """SELECT COUNT(*) FROM provider_token_reservation_events
                           WHERE reservation_id=? AND event_type='dispatch_intent'""",
                        (reservation_id,),
                    ).fetchone()[0]
                    if dispatch != 1:
                        raise ProviderAttemptError("A dispatched terminal outcome requires one durable dispatch-intent event.")
                    metered = outcome in ("success", "failure")
                    usage_cursor = db.execute(
                        """INSERT INTO provider_daily_token_events
                           (provider_id,model_id,utc_date,input_tokens,output_tokens,metered,recorded_at)
                           VALUES (?,?,?,?,?,?,?)""",
                        (attempt["provider_id"], attempt["model_id"], attempt["utc_date"],
                         input_tokens, output_tokens, int(metered), moment.isoformat()),
                    )
                    usage_event_id = usage_cursor.lastrowid
                    event_type = "settled" if metered else "unknown"
                    token_count = input_tokens + output_tokens if metered else 0
                db.execute(
                    """INSERT INTO provider_token_reservation_events
                       (reservation_id,provider_id,model_id,utc_date,event_type,token_count,
                        recorded_at,usage_event_id,attempt_id)
                       VALUES (?,?,?,?,?,?,?,?,?)""",
                    (reservation_id, attempt["provider_id"], attempt["model_id"],
                     attempt["utc_date"], event_type, token_count, moment.isoformat(),
                     usage_event_id, attempt_id),
                )
                db.execute(
                    "DELETE FROM provider_token_reservations WHERE reservation_id=?",
                    (reservation_id,),
                )
            db.execute(
                """UPDATE provider_attempts SET state=?,input_tokens=?,output_tokens=?,updated_at=?
                   WHERE attempt_id=? AND state=?""",
                (outcome, input_tokens, output_tokens, moment.isoformat(), attempt_id, expected_state),
            )
            if db.execute("SELECT changes()").fetchone()[0] != 1:
                raise ProviderAttemptError("The provider attempt changed during finalization.")
            db.commit()
            return PreparedProviderAttempt(
                attempt_id, attempt["task_id"], attempt["worker_id"],
                attempt["lease_generation"], attempt["provider_id"], attempt["model_id"],
                attempt["utc_date"], attempt["daily_request_count"], outcome,
                reservation_id, attempt["reserved_max_tokens"],
            )
        except ProviderAttemptError:
            db.rollback()
            raise
        except sqlite3.Error as exc:
            db.rollback()
            raise ProviderAttemptError(
                f"Could not finalize provider attempt: {type(exc).__name__}"
            ) from exc
        except Exception:
            db.rollback()
            raise

    @staticmethod
    def _utc(now: datetime | None) -> datetime:
        moment = now or datetime.now(timezone.utc)
        if not isinstance(moment, datetime) or moment.tzinfo is None:
            raise ValueError("now must be a timezone-aware datetime.")
        return moment.astimezone(timezone.utc)

    def prepare_attempt(
        self, *, attempt_id: str, task_id: str, worker_id: str,
        lease_generation: int, provider_id: str, model_id: str, role: str,
        request_digest: str, daily_limit: int, phase: str | None = None,
        now: datetime | None = None,
        token_daily_limit: int | None = None,
        max_tokens_per_request: int | None = None,
    ) -> PreparedProviderAttempt:
        if not isinstance(attempt_id, str) or not _ATTEMPT_ID.fullmatch(attempt_id):
            raise ValueError("attempt_id must be 1-128 safe ASCII characters.")
        for name, value in (("task_id", task_id), ("worker_id", worker_id),
                            ("provider_id", provider_id), ("model_id", model_id),
                            ("role", role)):
            if not isinstance(value, str) or not value.strip():
                raise ValueError(f"{name} must be non-empty text.")
        if phase is not None and (not isinstance(phase, str) or not phase.strip()):
            raise ValueError("phase must be non-empty text when supplied.")
        if not isinstance(lease_generation, int) or isinstance(lease_generation, bool) or lease_generation < 1:
            raise ValueError("lease_generation must be a positive integer.")
        if not isinstance(request_digest, str) or not _DIGEST.fullmatch(request_digest):
            raise ValueError("request_digest must be a lowercase SHA-256 hex digest.")
        if not isinstance(daily_limit, int) or isinstance(daily_limit, bool) or daily_limit < 1:
            raise ValueError("daily_limit must be a positive integer.")
        if (token_daily_limit is None) != (max_tokens_per_request is None):
            raise ValueError("token_daily_limit and max_tokens_per_request must be supplied together.")
        if token_daily_limit is not None:
            for name, value in (("token_daily_limit", token_daily_limit),
                                ("max_tokens_per_request", max_tokens_per_request)):
                if not isinstance(value, int) or isinstance(value, bool) or value < 1:
                    raise ValueError(f"{name} must be a positive integer.")
            if max_tokens_per_request > token_daily_limit:
                raise ValueError("max_tokens_per_request cannot exceed token_daily_limit.")
            if len(attempt_id) > 64:
                raise ValueError("attempt_id must be at most 64 characters when token quota is enabled.")

        moment = self._utc(now)
        stamp = moment.isoformat()
        utc_date = moment.date().isoformat()
        identity = (task_id, worker_id, lease_generation, provider_id, model_id,
                    role, phase, request_digest, utc_date, daily_limit)
        db = self.connection
        if db.in_transaction:
            raise ProviderAttemptError("Coordinator requires an idle connection; nested transactions are refused.")
        try:
            db.execute("BEGIN IMMEDIATE")
            claim = db.execute(
                """SELECT status, worker_id, lease_generation, lease_until
                   FROM queued_tasks WHERE task_id=?""", (task_id,)
            ).fetchone()
            if claim is None or claim["status"] != "claimed":
                raise ProviderAttemptError("The task is not currently claimed.")
            if claim["worker_id"] != worker_id or claim["lease_generation"] != lease_generation:
                raise ProviderAttemptError("The task lease identity does not match the supplied fencing claim.")
            try:
                expiry = datetime.fromisoformat(claim["lease_until"])
            except (TypeError, ValueError):
                raise ProviderAttemptError("The task lease expiry is invalid.") from None
            if expiry.tzinfo is None or expiry.astimezone(timezone.utc) <= moment:
                raise ProviderAttemptError("The task lease has expired.")

            existing = db.execute(
                """SELECT * FROM provider_attempts WHERE attempt_id=?""", (attempt_id,)
            ).fetchone()
            if existing is not None:
                reservation = db.execute(
                    """SELECT provider_id,utc_date,daily_limit,daily_request_count
                       FROM provider_attempt_request_reservations WHERE attempt_id=?""",
                    (attempt_id,),
                ).fetchone()
                if reservation is None:
                    raise ProviderAttemptError(
                        "The existing provider attempt has no matching durable quota reservation."
                    )
                existing_identity = (
                    existing["task_id"], existing["worker_id"], existing["lease_generation"],
                    existing["provider_id"], existing["model_id"], existing["role"],
                    existing["phase"], existing["request_digest"], existing["utc_date"],
                    reservation["daily_limit"], reservation["provider_id"],
                    reservation["utc_date"], reservation["daily_request_count"],
                )
                expected_identity = identity + (provider_id, utc_date, existing["daily_request_count"])
                if existing_identity != expected_identity:
                    raise ProviderAttemptError("attempt_id is already bound to a different request identity.")
                stored_token_identity = (
                    existing["token_daily_limit"], existing["reserved_max_tokens"]
                )
                requested_token_identity = (token_daily_limit, max_tokens_per_request)
                if stored_token_identity != requested_token_identity:
                    raise ProviderAttemptError("attempt_id is already bound to a different token reservation policy.")
                token_reservation_id = existing["token_reservation_id"]
                if token_daily_limit is not None:
                    if not token_reservation_id:
                        raise ProviderAttemptError("The existing attempt has no durable token reservation identity.")
                    token_schema = self._token_schema_columns(db)
                    if not token_schema:
                        raise ProviderAttemptError("The token reservation ledger schema is incompatible.")
                    self._validate_token_reservation_replay(
                        db, token_reservation_id, attempt_id, provider_id, model_id,
                        utc_date, existing["reserved_max_tokens"], existing["state"],
                    )
                db.commit()
                return PreparedProviderAttempt(
                    attempt_id, task_id, worker_id, lease_generation, provider_id,
                    model_id, utc_date, existing["daily_request_count"], existing["state"],
                    token_reservation_id, existing["reserved_max_tokens"],
                )

            quota = db.execute(
                "SELECT requests FROM provider_daily_usage WHERE provider_id=? AND utc_date=?",
                (provider_id, utc_date),
            ).fetchone()
            current = int(quota["requests"]) if quota else 0
            if current >= daily_limit:
                raise ProviderAttemptError("Daily provider request limit reached.")
            count = current + 1
            db.execute(
                """INSERT INTO provider_daily_usage(provider_id,utc_date,requests)
                   VALUES(?,?,?) ON CONFLICT(provider_id,utc_date)
                   DO UPDATE SET requests=excluded.requests""",
                (provider_id, utc_date, count),
            )
            db.execute(
                """INSERT INTO provider_attempts(
                    attempt_id,task_id,worker_id,lease_generation,provider_id,model_id,
                    role,phase,request_digest,state,utc_date,daily_request_count,created_at,updated_at
                ) VALUES(?,?,?,?,?,?,?,?,?,'prepared',?,?,?,?)""",
                (attempt_id, task_id, worker_id, lease_generation, provider_id, model_id,
                 role, phase, request_digest, utc_date, count, stamp, stamp),
            )
            db.execute(
                """INSERT INTO provider_attempt_request_reservations(
                    attempt_id,provider_id,utc_date,daily_limit,reserved_at,daily_request_count
                ) VALUES(?,?,?,?,?,?)""",
                (attempt_id, provider_id, utc_date, daily_limit, stamp, count),
            )
            db.execute(
                """INSERT INTO provider_request_events(
                    attempt_id,occurred_at,provider_id,model_id,role,task_id,phase,event_type
                ) VALUES(?,?,?,?,?,?,?,'started')""",
                (attempt_id, stamp, provider_id, model_id, role, task_id, phase),
            )
            token_reservation_id = None
            if token_daily_limit is not None:
                if not self._token_schema_columns(db):
                    raise ProviderAttemptError("The token reservation ledger schema is missing or incompatible.")
                from orchestrator.token_quota import reserve_token_budget_in_transaction
                token_reservation_id = reserve_token_budget_in_transaction(
                    db, provider_id, model_id, token_daily_limit,
                    max_tokens_per_request, moment, attempt_id=attempt_id,
                )
                db.execute(
                    """UPDATE provider_attempts
                       SET token_reservation_id=?, token_daily_limit=?, reserved_max_tokens=?
                       WHERE attempt_id=?""",
                    (token_reservation_id, token_daily_limit, max_tokens_per_request, attempt_id),
                )
            db.commit()
            return PreparedProviderAttempt(
                attempt_id, task_id, worker_id, lease_generation, provider_id,
                model_id, utc_date, count, "prepared", token_reservation_id,
                max_tokens_per_request,
            )
        except ProviderAttemptError:
            db.rollback()
            raise
        except sqlite3.Error as exc:
            db.rollback()
            raise ProviderAttemptError(
                f"Could not prepare provider attempt: {type(exc).__name__}"
            ) from exc
        except Exception:
            # Token-budget policy failures and validation errors must also roll
            # back the request attempt and request-quota reservation.
            db.rollback()
            raise
