"""Exact-token daily accounting for explicitly configured provider budgets.

Only provider-reported token counts are accepted. Missing counts are marked unknown;
they are never estimated. A configured token budget requires exact usage metadata.
"""
from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path
import sqlite3


class DailyTokenBudgetExceeded(RuntimeError):
    """The provider/model has exhausted its configured UTC-day token budget."""


class TokenUsageUnavailable(RuntimeError):
    """Exact provider token counts are required but were not supplied."""




def reserve_token_budget_in_transaction(
    connection: sqlite3.Connection, provider_id: str, model_id: str,
    daily_limit: int, max_tokens_per_request: int,
    now: datetime | None = None, *, attempt_id: str | None = None,
) -> str:
    """Reserve token capacity in the caller's active transaction; never commit it."""
    import uuid

    if not callable(getattr(connection, "execute", None)) or not connection.in_transaction:
        raise RuntimeError("An active caller-owned SQLite transaction is required.")
    for name, value in (("provider_id", provider_id), ("model_id", model_id)):
        if not isinstance(value, str) or not value.strip():
            raise ValueError(f"{name} must be non-empty text.")
    moment = now or datetime.now(timezone.utc)
    if not isinstance(moment, datetime) or moment.tzinfo is None:
        raise ValueError("now must be a timezone-aware datetime.")
    utc_moment = moment.astimezone(timezone.utc)
    utc_day, recorded_at = utc_moment.date().isoformat(), utc_moment.isoformat()
    if attempt_id is not None and (
        not isinstance(attempt_id, str) or not attempt_id.strip() or len(attempt_id) > 64
    ):
        raise ValueError("attempt_id must be short non-empty text when supplied.")
    for name, value in (("daily_limit", daily_limit),
                        ("max_tokens_per_request", max_tokens_per_request)):
        if not isinstance(value, int) or isinstance(value, bool) or value <= 0:
            raise ValueError(f"{name} must be a positive integer.")
    if max_tokens_per_request > daily_limit:
        raise ValueError("max_tokens_per_request cannot exceed daily_limit.")

    latest = connection.execute(
        """SELECT daily_limit FROM provider_token_budget_limits
           WHERE provider_id=? AND model_id=?
           ORDER BY configured_at DESC, limit_id DESC LIMIT 1""",
        (provider_id, model_id),
    ).fetchone()
    effective_limit = min(daily_limit, int(latest["daily_limit"])) if latest else daily_limit
    if max_tokens_per_request > effective_limit:
        raise DailyTokenBudgetExceeded(
            "The reservation exceeds the latest persisted daily token policy."
        )
    usage = connection.execute(
        """SELECT COALESCE(SUM(input_tokens + output_tokens),0) AS used,
                  COALESCE(SUM(CASE WHEN metered=0 THEN 1 ELSE 0 END),0) AS unmetered
           FROM provider_daily_token_events
           WHERE provider_id=? AND model_id=? AND utc_date=?""",
        (provider_id, model_id, utc_day),
    ).fetchone()
    reserved = connection.execute(
        """SELECT COALESCE(SUM(reserved_tokens),0) AS total
           FROM provider_token_reservations
           WHERE provider_id=? AND model_id=? AND utc_date=?""",
        (provider_id, model_id, utc_day),
    ).fetchone()["total"]
    if int(usage["unmetered"] or 0):
        raise TokenUsageUnavailable(
            "A previous provider attempt had no exact token counts; token-budget enforcement is paused."
        )
    if int(usage["used"] or 0) + int(reserved or 0) + max_tokens_per_request > effective_limit:
        raise DailyTokenBudgetExceeded(
            "Daily token budget cannot safely reserve the maximum for another request."
        )

    reservation_id = uuid.uuid4().hex
    connection.execute(
        """INSERT INTO provider_token_reservations
           (reservation_id,provider_id,model_id,utc_date,reserved_tokens,created_at,attempt_id)
           VALUES (?,?,?,?,?,?,?)""",
        (reservation_id, provider_id, model_id, utc_day, max_tokens_per_request,
         recorded_at, attempt_id),
    )
    connection.execute(
        """INSERT INTO provider_token_reservation_events
           (reservation_id,provider_id,model_id,utc_date,event_type,token_count,recorded_at,attempt_id)
           VALUES (?,?,?,?, 'reserved',?,?,?)""",
        (reservation_id, provider_id, model_id, utc_day, max_tokens_per_request,
         recorded_at, attempt_id),
    )
    return reservation_id


class DailyTokenUsageLedger:
    """Atomic daily token ledger keyed by exact provider and model identifiers."""

    def __init__(self, db_path: str | Path):
        if not isinstance(db_path, (str, Path)) or not str(db_path).strip():
            raise ValueError("An explicit non-empty token ledger path is required.")
        try:
            self._connection = sqlite3.connect(str(db_path), timeout=10)
            self._connection.row_factory = sqlite3.Row
            self._connection.execute("PRAGMA busy_timeout = 10000")
            self._connection.executescript("""
                CREATE TABLE IF NOT EXISTS provider_daily_token_events (
                    event_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    provider_id TEXT NOT NULL,
                    model_id TEXT NOT NULL,
                    utc_date TEXT NOT NULL,
                    input_tokens INTEGER,
                    output_tokens INTEGER,
                    metered INTEGER NOT NULL CHECK (metered IN (0, 1)),
                    recorded_at TEXT NOT NULL,
                    CHECK ((metered = 0 AND input_tokens IS NULL AND output_tokens IS NULL)
                        OR (metered = 1 AND input_tokens >= 0 AND output_tokens >= 0))
                );
                CREATE INDEX IF NOT EXISTS provider_daily_token_lookup
                ON provider_daily_token_events(provider_id, model_id, utc_date);
                CREATE TABLE IF NOT EXISTS provider_token_budget_limits (
                    limit_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    provider_id TEXT NOT NULL,
                    model_id TEXT NOT NULL,
                    daily_limit INTEGER NOT NULL CHECK (daily_limit > 0),
                    configured_at TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS provider_token_budget_latest
                ON provider_token_budget_limits(provider_id, model_id, configured_at, limit_id);
                CREATE TRIGGER IF NOT EXISTS provider_token_budget_no_update
                BEFORE UPDATE ON provider_token_budget_limits
                BEGIN SELECT RAISE(ABORT, 'token budget policies are immutable'); END;
                CREATE TRIGGER IF NOT EXISTS provider_token_budget_no_delete
                BEFORE DELETE ON provider_token_budget_limits
                BEGIN SELECT RAISE(ABORT, 'token budget policies are immutable'); END;
                CREATE TABLE IF NOT EXISTS provider_token_reservations (
                    reservation_id TEXT PRIMARY KEY, provider_id TEXT NOT NULL, model_id TEXT NOT NULL,
                    utc_date TEXT NOT NULL, reserved_tokens INTEGER NOT NULL CHECK (reserved_tokens > 0),
                    created_at TEXT NOT NULL, attempt_id TEXT
                );
                CREATE TABLE IF NOT EXISTS provider_token_reservation_events (
                    event_id INTEGER PRIMARY KEY AUTOINCREMENT, reservation_id TEXT NOT NULL,
                    provider_id TEXT NOT NULL, model_id TEXT NOT NULL, utc_date TEXT NOT NULL,
                    event_type TEXT NOT NULL CHECK (event_type IN ('reserved', 'dispatch_intent', 'settled', 'unknown', 'not_sent')),
                    token_count INTEGER NOT NULL CHECK (token_count >= 0), recorded_at TEXT NOT NULL,
                    usage_event_id INTEGER, attempt_id TEXT
                );
                CREATE INDEX IF NOT EXISTS provider_token_reservations_lookup
                ON provider_token_reservations(provider_id, model_id, utc_date);
                CREATE TRIGGER IF NOT EXISTS provider_token_reservation_events_no_update
                BEFORE UPDATE ON provider_token_reservation_events
                BEGIN SELECT RAISE(ABORT, 'token reservation events are immutable'); END;
                CREATE TRIGGER IF NOT EXISTS provider_token_reservation_events_no_delete
                BEFORE DELETE ON provider_token_reservation_events
                BEGIN SELECT RAISE(ABORT, 'token reservation events are immutable'); END;
                CREATE TRIGGER IF NOT EXISTS provider_daily_token_no_update
                BEFORE UPDATE ON provider_daily_token_events
                BEGIN SELECT RAISE(ABORT, 'token usage events are immutable'); END;
                CREATE TRIGGER IF NOT EXISTS provider_daily_token_no_delete
                BEFORE DELETE ON provider_daily_token_events
                BEGIN SELECT RAISE(ABORT, 'token usage events are immutable'); END;
            """)
            # Upgrade ledgers created before usage-event linkage was introduced.
            reservation_columns = {
                row["name"] for row in self._connection.execute(
                    "PRAGMA table_info(provider_token_reservation_events)"
                ).fetchall()
            }
            if "usage_event_id" not in reservation_columns:
                self._connection.execute(
                    "ALTER TABLE provider_token_reservation_events ADD COLUMN usage_event_id INTEGER"
                )
            reservation_row_columns = {
                row["name"] for row in self._connection.execute(
                    "PRAGMA table_info(provider_token_reservations)"
                ).fetchall()
            }
            if "attempt_id" not in reservation_row_columns:
                self._connection.execute(
                    "ALTER TABLE provider_token_reservations ADD COLUMN attempt_id TEXT"
                )
            event_columns = {
                row["name"] for row in self._connection.execute(
                    "PRAGMA table_info(provider_token_reservation_events)"
                ).fetchall()
            }
            if "attempt_id" not in event_columns:
                self._connection.execute(
                    "ALTER TABLE provider_token_reservation_events ADD COLUMN attempt_id TEXT"
                )
            event_schema = self._connection.execute(
                "SELECT sql FROM sqlite_master WHERE type='table' AND name='provider_token_reservation_events'"
            ).fetchone()
            if event_schema is None:
                raise RuntimeError("Token reservation event table is missing after initialization.")
            if "'dispatch_intent'" not in event_schema["sql"] or "'not_sent'" not in event_schema["sql"]:
                self._connection.execute("BEGIN IMMEDIATE")
                try:
                    for trigger in (
                        "provider_token_reservation_event_validate_insert",
                        "provider_token_reservation_delete_requires_terminal",
                    ):
                        self._connection.execute(f"DROP TRIGGER IF EXISTS {trigger}")
                    for index in (
                        "provider_token_reservation_reserved_once",
                        "provider_token_reservation_terminal_once",
                        "provider_token_reservation_usage_once",
                    ):
                        self._connection.execute(f"DROP INDEX IF EXISTS {index}")
                    self._connection.execute(
                        "ALTER TABLE provider_token_reservation_events RENAME TO provider_token_reservation_events_legacy"
                    )
                    self._connection.execute(
                        """CREATE TABLE provider_token_reservation_events (
                            event_id INTEGER PRIMARY KEY AUTOINCREMENT, reservation_id TEXT NOT NULL,
                            provider_id TEXT NOT NULL, model_id TEXT NOT NULL, utc_date TEXT NOT NULL,
                            event_type TEXT NOT NULL CHECK (event_type IN
                                ('reserved', 'dispatch_intent', 'settled', 'unknown', 'not_sent')),
                            token_count INTEGER NOT NULL CHECK (token_count >= 0),
                            recorded_at TEXT NOT NULL, usage_event_id INTEGER, attempt_id TEXT
                        )"""
                    )
                    self._connection.execute(
                        """INSERT INTO provider_token_reservation_events
                           (event_id,reservation_id,provider_id,model_id,utc_date,event_type,
                            token_count,recorded_at,usage_event_id,attempt_id)
                           SELECT event_id,reservation_id,provider_id,model_id,utc_date,event_type,
                                  token_count,recorded_at,usage_event_id,attempt_id
                           FROM provider_token_reservation_events_legacy ORDER BY event_id"""
                    )
                    self._connection.execute("DROP TABLE provider_token_reservation_events_legacy")
                    self._connection.commit()
                except Exception:
                    self._connection.rollback()
                    raise
            self._connection.executescript("""
                BEGIN IMMEDIATE;
                CREATE UNIQUE INDEX IF NOT EXISTS provider_token_reservation_reserved_once
                ON provider_token_reservation_events(reservation_id)
                WHERE event_type = 'reserved';
                CREATE UNIQUE INDEX IF NOT EXISTS provider_token_reservation_terminal_once
                ON provider_token_reservation_events(reservation_id)
                WHERE event_type IN ('settled', 'unknown', 'not_sent');
                CREATE UNIQUE INDEX IF NOT EXISTS provider_token_reservation_dispatch_once
                ON provider_token_reservation_events(reservation_id)
                WHERE event_type = 'dispatch_intent';
                CREATE UNIQUE INDEX IF NOT EXISTS provider_token_reservation_attempt_once
                ON provider_token_reservation_events(attempt_id)
                WHERE event_type = 'reserved' AND attempt_id IS NOT NULL;
                CREATE UNIQUE INDEX IF NOT EXISTS provider_token_reservation_usage_once
                ON provider_token_reservation_events(usage_event_id)
                WHERE usage_event_id IS NOT NULL;
                DROP TRIGGER IF EXISTS provider_token_reservation_event_validate_insert;
                CREATE TRIGGER provider_token_reservation_event_validate_insert
                BEFORE INSERT ON provider_token_reservation_events
                BEGIN
                    SELECT CASE
                        WHEN NOT EXISTS (
                            SELECT 1 FROM provider_token_reservations active
                            WHERE active.reservation_id = NEW.reservation_id
                              AND active.provider_id = NEW.provider_id
                              AND active.model_id = NEW.model_id
                              AND active.utc_date = NEW.utc_date
                              AND active.attempt_id IS NEW.attempt_id
                        ) THEN RAISE(ABORT, 'reservation event has no matching active reservation')
                    END;
                    SELECT CASE
                        WHEN NEW.event_type = 'reserved' AND NOT EXISTS (
                            SELECT 1 FROM provider_token_reservations active
                            WHERE active.reservation_id = NEW.reservation_id
                              AND active.reserved_tokens = NEW.token_count
                        ) THEN RAISE(ABORT, 'reserved event token count mismatch')
                    END;
                    SELECT CASE
                        WHEN NEW.event_type IN ('dispatch_intent','settled','unknown','not_sent')
                         AND NOT EXISTS (
                            SELECT 1 FROM provider_token_reservation_events started
                            WHERE started.reservation_id = NEW.reservation_id
                              AND started.event_type = 'reserved'
                              AND started.provider_id = NEW.provider_id
                              AND started.model_id = NEW.model_id
                              AND started.utc_date = NEW.utc_date
                              AND started.attempt_id IS NEW.attempt_id
                        ) THEN RAISE(ABORT, 'lifecycle event has no matching reserved event')
                    END;
                    SELECT CASE
                        WHEN NEW.event_type = 'dispatch_intent' AND (
                            NEW.token_count <> 0 OR NEW.usage_event_id IS NOT NULL
                            OR EXISTS (
                                SELECT 1 FROM provider_token_reservation_events sent
                                WHERE sent.reservation_id = NEW.reservation_id
                                  AND sent.event_type = 'dispatch_intent'
                            )
                            OR EXISTS (
                                SELECT 1 FROM provider_token_reservation_events terminal
                                WHERE terminal.reservation_id = NEW.reservation_id
                                  AND terminal.event_type IN ('settled','unknown','not_sent')
                            )
                        ) THEN RAISE(ABORT, 'dispatch intent event shape or lifecycle is invalid')
                    END;
                    SELECT CASE
                        WHEN NEW.event_type = 'not_sent' AND (
                            NEW.attempt_id IS NULL OR NEW.token_count <> 0
                            OR NEW.usage_event_id IS NOT NULL OR EXISTS (
                                SELECT 1 FROM provider_token_reservation_events sent
                                WHERE sent.reservation_id = NEW.reservation_id
                                  AND sent.event_type = 'dispatch_intent'
                            )
                        ) THEN RAISE(ABORT, 'not-sent release requires proof of no dispatch intent')
                    END;
                    SELECT CASE
                        WHEN NEW.event_type IN ('settled', 'unknown')
                         AND NEW.attempt_id IS NOT NULL
                         AND NOT EXISTS (
                            SELECT 1 FROM provider_token_reservation_events sent
                            WHERE sent.reservation_id = NEW.reservation_id
                              AND sent.event_type = 'dispatch_intent'
                              AND sent.attempt_id IS NEW.attempt_id
                         ) THEN RAISE(ABORT, 'linked reservation cannot settle before dispatch intent')
                    END;
                    SELECT CASE
                        WHEN NEW.event_type = 'unknown' AND NEW.token_count <> 0
                        THEN RAISE(ABORT, 'unknown outcome must have zero token count')
                    END;
                    SELECT CASE
                        WHEN NEW.event_type IN ('settled', 'unknown') AND NEW.usage_event_id IS NULL
                        THEN RAISE(ABORT, 'terminal event requires usage evidence')
                    END;
                    SELECT CASE
                        WHEN NEW.event_type IN ('settled', 'unknown') AND NOT EXISTS (
                            SELECT 1 FROM provider_daily_token_events usage
                            WHERE usage.event_id = NEW.usage_event_id
                              AND usage.provider_id = NEW.provider_id
                              AND usage.model_id = NEW.model_id
                              AND usage.utc_date = NEW.utc_date
                              AND ((NEW.event_type = 'settled' AND usage.metered = 1
                                    AND usage.input_tokens + usage.output_tokens = NEW.token_count)
                                OR (NEW.event_type = 'unknown' AND usage.metered = 0
                                    AND usage.input_tokens IS NULL AND usage.output_tokens IS NULL
                                    AND NEW.token_count = 0))
                        ) THEN RAISE(ABORT, 'terminal event does not match exact usage evidence')
                    END;
                END;
                DROP TRIGGER IF EXISTS provider_token_reservation_delete_requires_terminal;
                CREATE TRIGGER provider_token_reservation_delete_requires_terminal
                BEFORE DELETE ON provider_token_reservations
                WHEN NOT EXISTS (
                    SELECT 1 FROM provider_token_reservation_events terminal
                    WHERE terminal.reservation_id = OLD.reservation_id
                      AND terminal.provider_id = OLD.provider_id
                      AND terminal.model_id = OLD.model_id
                      AND terminal.utc_date = OLD.utc_date
                      AND terminal.event_type IN ('settled', 'unknown', 'not_sent')
                )
                BEGIN SELECT RAISE(ABORT, 'reservation cannot be released without terminal event'); END;
                COMMIT;
            """)
        except (sqlite3.Error, OSError) as exc:
            if hasattr(self, "_connection"):
                self._connection.rollback()
            raise RuntimeError(f"Could not initialize daily token ledger: {type(exc).__name__}") from exc

    @staticmethod
    def _identity(provider_id: str, model_id: str, now: datetime | None):
        for name, value in (("provider_id", provider_id), ("model_id", model_id)):
            if not isinstance(value, str) or not value.strip():
                raise ValueError(f"{name} must be non-empty text.")
        moment = now or datetime.now(timezone.utc)
        if not isinstance(moment, datetime) or moment.tzinfo is None:
            raise ValueError("now must be a timezone-aware datetime.")
        utc_day = moment.astimezone(timezone.utc).date().isoformat()
        return utc_day, moment.astimezone(timezone.utc).isoformat()

    def configure_limit(self, provider_id: str, model_id: str, daily_limit: int,
                        now: datetime | None = None) -> None:
        _, configured_at = self._identity(provider_id, model_id, now)
        if not isinstance(daily_limit, int) or isinstance(daily_limit, bool) or daily_limit <= 0:
            raise ValueError("daily_limit must be a positive integer.")
        try:
            # Serialize policy changes with reservations. SQLite's immediate
            # transaction prevents a writer from reserving against a stale row.
            self._connection.execute("BEGIN IMMEDIATE")
            latest = self._connection.execute(
                """SELECT daily_limit FROM provider_token_budget_limits
                   WHERE provider_id = ? AND model_id = ?
                   ORDER BY configured_at DESC, limit_id DESC LIMIT 1""",
                (provider_id, model_id),
            ).fetchone()
            if latest is not None and int(latest["daily_limit"]) == daily_limit:
                self._connection.commit()
                return
            self._connection.execute(
                """INSERT INTO provider_token_budget_limits
                   (provider_id, model_id, daily_limit, configured_at)
                   VALUES (?, ?, ?, ?)""",
                (provider_id, model_id, daily_limit, configured_at),
            )
            self._connection.commit()
        except sqlite3.Error as exc:
            self._connection.rollback()
            raise RuntimeError(f"Could not persist token budget policy: {type(exc).__name__}") from exc

    def reserve(self, provider_id: str, model_id: str, daily_limit: int, max_tokens_per_request: int, now: datetime | None = None, *, attempt_id: str | None = None) -> str:
        import uuid
        utc_day, recorded_at = self._identity(provider_id, model_id, now)
        if attempt_id is not None and (not isinstance(attempt_id, str) or not attempt_id.strip() or len(attempt_id) > 64):
            raise ValueError("attempt_id must be short non-empty text when supplied.")
        for name, value in (("daily_limit", daily_limit), ("max_tokens_per_request", max_tokens_per_request)):
            if not isinstance(value, int) or isinstance(value, bool) or value <= 0:
                raise ValueError(f"{name} must be a positive integer.")
        if max_tokens_per_request > daily_limit:
            raise ValueError("max_tokens_per_request cannot exceed daily_limit.")
        reservation_id = uuid.uuid4().hex
        try:
            self._connection.execute("BEGIN IMMEDIATE")
            latest = self._connection.execute(
                """SELECT daily_limit FROM provider_token_budget_limits
                   WHERE provider_id = ? AND model_id = ?
                   ORDER BY configured_at DESC, limit_id DESC LIMIT 1""",
                (provider_id, model_id),
            ).fetchone()
            effective_daily_limit = (
                min(daily_limit, int(latest["daily_limit"]))
                if latest is not None else daily_limit
            )
            if max_tokens_per_request > effective_daily_limit:
                raise DailyTokenBudgetExceeded(
                    "The reservation exceeds the latest persisted daily token policy."
                )
            usage = self._connection.execute("SELECT COALESCE(SUM(input_tokens + output_tokens), 0) AS used, COALESCE(SUM(CASE WHEN metered = 0 THEN 1 ELSE 0 END), 0) AS unmetered FROM provider_daily_token_events WHERE provider_id = ? AND model_id = ? AND utc_date = ?", (provider_id, model_id, utc_day)).fetchone()
            reserved = self._connection.execute("SELECT COALESCE(SUM(reserved_tokens), 0) AS total FROM provider_token_reservations WHERE provider_id = ? AND model_id = ? AND utc_date = ?", (provider_id, model_id, utc_day)).fetchone()["total"]
            if int(usage["unmetered"] or 0):
                raise TokenUsageUnavailable("A previous provider attempt had no exact token counts; token-budget enforcement is paused.")
            if int(usage["used"] or 0) + int(reserved or 0) + max_tokens_per_request > effective_daily_limit:
                raise DailyTokenBudgetExceeded("Daily token budget cannot safely reserve the maximum for another request.")
            self._connection.execute(
                """INSERT INTO provider_token_reservations
                   (reservation_id,provider_id,model_id,utc_date,reserved_tokens,created_at,attempt_id)
                   VALUES (?,?,?,?,?,?,?)""",
                (reservation_id, provider_id, model_id, utc_day, max_tokens_per_request, recorded_at, attempt_id),
            )
            self._connection.execute(
                """INSERT INTO provider_token_reservation_events
                   (reservation_id,provider_id,model_id,utc_date,event_type,token_count,recorded_at,attempt_id)
                   VALUES (?,?,?,?,'reserved',?,?,?)""",
                (reservation_id, provider_id, model_id, utc_day, max_tokens_per_request, recorded_at, attempt_id),
            )
            self._connection.commit()
            return reservation_id
        except (DailyTokenBudgetExceeded, TokenUsageUnavailable):
            self._connection.rollback()
            raise
        except (sqlite3.Error, ValueError) as exc:
            self._connection.rollback()
            if isinstance(exc, ValueError): raise
            raise RuntimeError(f"Could not reserve daily token budget: {type(exc).__name__}") from exc

    def mark_dispatch_intent(self, reservation_id: str, now: datetime | None = None) -> None:
        """Commit a durable marker immediately before invoking the provider adapter."""
        if not isinstance(reservation_id, str) or not reservation_id:
            raise ValueError("reservation_id must be non-empty text.")
        try:
            self._connection.execute("BEGIN IMMEDIATE")
            reservation = self._connection.execute(
                "SELECT * FROM provider_token_reservations WHERE reservation_id=?",
                (reservation_id,),
            ).fetchone()
            if reservation is None:
                raise ValueError("Unknown or already finalized token reservation.")
            recorded_at = self._identity(reservation["provider_id"], reservation["model_id"], now)[1]
            self._connection.execute(
                """INSERT INTO provider_token_reservation_events
                   (reservation_id,provider_id,model_id,utc_date,event_type,token_count,recorded_at,attempt_id)
                   VALUES (?,?,?,?, 'dispatch_intent',0,?,?)""",
                (reservation_id,reservation["provider_id"],reservation["model_id"],
                 reservation["utc_date"],recorded_at,reservation["attempt_id"]),
            )
            self._connection.commit()
        except ValueError:
            self._connection.rollback()
            raise
        except sqlite3.Error as exc:
            self._connection.rollback()
            raise RuntimeError(f"Could not persist token dispatch intent: {type(exc).__name__}") from exc

    def release_not_dispatched(self, reservation_id: str, now: datetime | None = None) -> bool:
        """Release only when the ledger proves no dispatch-intent marker was committed."""
        if not isinstance(reservation_id, str) or not reservation_id:
            raise ValueError("reservation_id must be non-empty text.")
        try:
            self._connection.execute("BEGIN IMMEDIATE")
            reservation = self._connection.execute(
                "SELECT * FROM provider_token_reservations WHERE reservation_id=?",
                (reservation_id,),
            ).fetchone()
            if reservation is None:
                self._connection.commit()
                return False
            dispatched = self._connection.execute(
                "SELECT 1 FROM provider_token_reservation_events WHERE reservation_id=? AND event_type='dispatch_intent'",
                (reservation_id,),
            ).fetchone()
            if dispatched is not None or reservation["attempt_id"] is None:
                # Legacy/unlinked reservations predate the durable dispatch protocol.
                self._connection.rollback()
                return False
            recorded_at = self._identity(reservation["provider_id"], reservation["model_id"], now)[1]
            self._connection.execute(
                """INSERT INTO provider_token_reservation_events
                   (reservation_id,provider_id,model_id,utc_date,event_type,token_count,recorded_at,attempt_id)
                   VALUES (?,?,?,?, 'not_sent',0,?,?)""",
                (reservation_id,reservation["provider_id"],reservation["model_id"],
                 reservation["utc_date"],recorded_at,reservation["attempt_id"]),
            )
            self._connection.execute(
                "DELETE FROM provider_token_reservations WHERE reservation_id=?",
                (reservation_id,),
            )
            self._connection.commit()
            return True
        except ValueError:
            self._connection.rollback()
            raise
        except sqlite3.Error as exc:
            self._connection.rollback()
            raise RuntimeError(f"Could not safely release token reservation: {type(exc).__name__}") from exc

    def recover_not_dispatched(self, older_than: datetime) -> tuple[str, ...]:
        """Idempotently release stale reservations with no durable dispatch marker."""
        if not isinstance(older_than, datetime) or older_than.tzinfo is None:
            raise ValueError("older_than must be a timezone-aware datetime.")
        cutoff = older_than.astimezone(timezone.utc).isoformat()
        rows = self._connection.execute(
            """SELECT reservation_id FROM provider_token_reservations
               WHERE created_at <= ?
                 AND attempt_id IS NOT NULL
                 AND NOT EXISTS (
                     SELECT 1 FROM provider_token_reservation_events e
                     WHERE e.reservation_id=provider_token_reservations.reservation_id
                       AND e.event_type='dispatch_intent'
                 )
               ORDER BY created_at,reservation_id""",
            (cutoff,),
        ).fetchall()
        released = []
        for row in rows:
            if self.release_not_dispatched(row["reservation_id"]):
                released.append(row["reservation_id"])
        return tuple(released)

    def settle(self, reservation_id: str, input_tokens: int | None, output_tokens: int | None, now: datetime | None = None) -> dict:
        if not isinstance(reservation_id, str) or not reservation_id: raise ValueError("reservation_id must be non-empty text.")
        metered = input_tokens is not None and output_tokens is not None
        if not metered and (input_tokens is not None or output_tokens is not None): raise ValueError("Both exact token counts are required.")
        for name, value in (("input_tokens", input_tokens), ("output_tokens", output_tokens)):
            if value is not None and (not isinstance(value, int) or isinstance(value, bool) or value < 0): raise ValueError(f"{name} must be a non-negative integer.")
        try:
            self._connection.execute("BEGIN IMMEDIATE")
            reservation = self._connection.execute("SELECT * FROM provider_token_reservations WHERE reservation_id = ?", (reservation_id,)).fetchone()
            if reservation is None: raise ValueError("Unknown or already settled token reservation.")
            recorded_at = self._identity(reservation["provider_id"], reservation["model_id"], now)[1]
            usage_cursor = self._connection.execute("INSERT INTO provider_daily_token_events (provider_id, model_id, utc_date, input_tokens, output_tokens, metered, recorded_at) VALUES (?, ?, ?, ?, ?, ?, ?)", (reservation["provider_id"], reservation["model_id"], reservation["utc_date"], input_tokens, output_tokens, int(metered), recorded_at))
            usage_event_id = usage_cursor.lastrowid
            self._connection.execute("INSERT INTO provider_token_reservation_events (reservation_id, provider_id, model_id, utc_date, event_type, token_count, recorded_at, usage_event_id, attempt_id) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)", (reservation_id, reservation["provider_id"], reservation["model_id"], reservation["utc_date"], "settled" if metered else "unknown", input_tokens + output_tokens if metered else 0, recorded_at, usage_event_id, reservation["attempt_id"]))
            self._connection.execute("DELETE FROM provider_token_reservations WHERE reservation_id = ?", (reservation_id,))
            self._connection.commit()
        except ValueError:
            self._connection.rollback()
            raise
        except sqlite3.Error as exc:
            self._connection.rollback()
            raise RuntimeError(f"Could not settle daily token reservation: {type(exc).__name__}") from exc
        moment = datetime.fromisoformat(reservation["utc_date"]).replace(tzinfo=timezone.utc)
        return self.usage(reservation["provider_id"], reservation["model_id"], moment)

    def usage(self, provider_id: str, model_id: str, now: datetime | None = None) -> dict:
        utc_day, _ = self._identity(provider_id, model_id, now)
        row = self._connection.execute(
            """SELECT COUNT(*) AS attempts,
               SUM(CASE WHEN metered = 0 THEN 1 ELSE 0 END) AS unmetered,
               SUM(input_tokens) AS input_tokens,
               SUM(output_tokens) AS output_tokens
               FROM provider_daily_token_events
               WHERE provider_id = ? AND model_id = ? AND utc_date = ?""",
            (provider_id, model_id, utc_day),
        ).fetchone()
        return {
            "utc_date": utc_day,
            "attempts": int(row["attempts"] or 0),
            "unmetered_attempts": int(row["unmetered"] or 0),
            "input_tokens": int(row["input_tokens"] or 0),
            "output_tokens": int(row["output_tokens"] or 0),
            "total_tokens": int(row["input_tokens"] or 0) + int(row["output_tokens"] or 0),
        }

    def check_available(self, provider_id: str, model_id: str, daily_limit: int,
                        now: datetime | None = None) -> dict:
        if not isinstance(daily_limit, int) or isinstance(daily_limit, bool) or daily_limit <= 0:
            raise ValueError("daily_limit must be a positive integer.")
        utc_day, _ = self._identity(provider_id, model_id, now)
        try:
            # One read snapshot must include usage, active reservations, and the
            # latest policy. Serialize with reserve()/configure_limit() so a
            # dashboard never overstates capacity while another request is in flight.
            self._connection.execute("BEGIN IMMEDIATE")
            usage = self._connection.execute(
                """SELECT COUNT(*) AS attempts,
                          SUM(CASE WHEN metered = 0 THEN 1 ELSE 0 END) AS unmetered,
                          SUM(input_tokens) AS input_tokens,
                          SUM(output_tokens) AS output_tokens
                   FROM provider_daily_token_events
                   WHERE provider_id = ? AND model_id = ? AND utc_date = ?""",
                (provider_id, model_id, utc_day),
            ).fetchone()
            latest = self._connection.execute(
                """SELECT daily_limit FROM provider_token_budget_limits
                   WHERE provider_id = ? AND model_id = ?
                   ORDER BY configured_at DESC, limit_id DESC LIMIT 1""",
                (provider_id, model_id),
            ).fetchone()
            reserved = self._connection.execute(
                """SELECT COALESCE(SUM(reserved_tokens), 0) AS total
                   FROM provider_token_reservations
                   WHERE provider_id = ? AND model_id = ? AND utc_date = ?""",
                (provider_id, model_id, utc_day),
            ).fetchone()
            effective_daily_limit = (
                min(daily_limit, int(latest["daily_limit"]))
                if latest is not None else daily_limit
            )
            current = {
                "utc_date": utc_day,
                "attempts": int(usage["attempts"] or 0),
                "unmetered_attempts": int(usage["unmetered"] or 0),
                "input_tokens": int(usage["input_tokens"] or 0),
                "output_tokens": int(usage["output_tokens"] or 0),
            }
            current["total_tokens"] = current["input_tokens"] + current["output_tokens"]
            reserved_tokens = int(reserved["total"] or 0)
            if current["unmetered_attempts"]:
                raise TokenUsageUnavailable(
                    "A previous provider attempt had no exact token counts; token-budget enforcement is paused."
                )
            if current["total_tokens"] + reserved_tokens >= effective_daily_limit:
                raise DailyTokenBudgetExceeded(
                    "Daily provider/model token budget is fully consumed or reserved."
                )
            current["reserved_tokens"] = reserved_tokens
            current["daily_limit"] = effective_daily_limit
            current["remaining_tokens"] = (
                effective_daily_limit - current["total_tokens"] - reserved_tokens
            )
            self._connection.commit()
            return current
        except (DailyTokenBudgetExceeded, TokenUsageUnavailable):
            self._connection.rollback()
            raise
        except sqlite3.Error as exc:
            self._connection.rollback()
            raise RuntimeError(f"Could not check daily token availability: {type(exc).__name__}") from exc

    def record(self, provider_id: str, model_id: str, input_tokens: int | None,
               output_tokens: int | None, now: datetime | None = None) -> dict:
        utc_day, recorded_at = self._identity(provider_id, model_id, now)
        metered = input_tokens is not None and output_tokens is not None
        if not metered and (input_tokens is not None or output_tokens is not None):
            raise ValueError("Both exact input and output token counts are required.")
        for name, value in (("input_tokens", input_tokens), ("output_tokens", output_tokens)):
            if value is not None and (not isinstance(value, int) or isinstance(value, bool) or value < 0):
                raise ValueError(f"{name} must be a non-negative integer.")
        try:
            with self._connection:
                self._connection.execute(
                    """INSERT INTO provider_daily_token_events
                    (provider_id, model_id, utc_date, input_tokens, output_tokens, metered, recorded_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?)""",
                    (provider_id, model_id, utc_day, input_tokens, output_tokens, int(metered), recorded_at),
                )
        except sqlite3.Error as exc:
            raise RuntimeError(f"Could not record daily token usage: {type(exc).__name__}") from exc
        return self.usage(provider_id, model_id, now)

    def close(self) -> None:
        self._connection.close()

    def __enter__(self) -> "DailyTokenUsageLedger":
        return self

    def __exit__(self, exc_type, exc, traceback) -> None:
        self.close()
