"""Durable, tamper-evident journal for agent-to-agent handoffs.

The journal stores artifact digests, never artifact text. Its SHA-256 chain detects
accidental or unsophisticated modification; it is not a signature and does not
protect against an attacker able to rewrite the database and recompute the chain.
"""
from __future__ import annotations

import hashlib
import json
from pathlib import Path
import re
import sqlite3
from typing import Iterable

_ID = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$")
_DIGEST = re.compile(r"^[0-9a-f]{64}$")
_ZERO_HASH = "0" * 64
_MAX_ARTIFACTS = 40
_MAX_ROWS = 100_000


class HandoffJournalError(ValueError):
    """Raised when a handoff event is invalid or journal integrity fails."""


def _canonical(value: object) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True,
                      separators=(",", ":"), allow_nan=False)


def _event_hash(event: dict[str, object]) -> str:
    return hashlib.sha256(_canonical(event).encode("utf-8")).hexdigest()


class SQLiteHandoffJournal:
    """SQLite append-only event journal with idempotency and a global hash chain."""

    def __init__(self, db_path: str | Path):
        if not isinstance(db_path, (str, Path)) or not str(db_path).strip():
            raise HandoffJournalError("An explicit journal database path is required.")
        self.db_path = str(db_path)
        try:
            self._db = sqlite3.connect(self.db_path, timeout=10, isolation_level=None)
            self._db.row_factory = sqlite3.Row
            self._db.execute("PRAGMA busy_timeout=10000")
            self._db.execute("PRAGMA journal_mode=WAL")
            self._db.execute("PRAGMA synchronous=FULL")
            self._db.executescript("""
                CREATE TABLE IF NOT EXISTS agent_handoff_events (
                    sequence INTEGER PRIMARY KEY AUTOINCREMENT,
                    idempotency_key TEXT NOT NULL UNIQUE,
                    task_id TEXT NOT NULL,
                    from_agent TEXT NOT NULL,
                    to_agent TEXT NOT NULL,
                    phase TEXT NOT NULL,
                    artifact_digests_json TEXT NOT NULL,
                    occurred_at INTEGER NOT NULL,
                    previous_hash TEXT NOT NULL,
                    event_hash TEXT NOT NULL UNIQUE
                );
                CREATE TRIGGER IF NOT EXISTS agent_handoff_events_no_update
                BEFORE UPDATE ON agent_handoff_events
                BEGIN SELECT RAISE(ABORT, 'handoff events are append-only'); END;
                CREATE TRIGGER IF NOT EXISTS agent_handoff_events_no_delete
                BEFORE DELETE ON agent_handoff_events
                BEGIN SELECT RAISE(ABORT, 'handoff events are append-only'); END;
            """)
        except sqlite3.Error as exc:
            raise HandoffJournalError(
                f"Could not initialize handoff journal: {type(exc).__name__}"
            ) from exc

    @staticmethod
    def _validate(
        task_id: str, from_agent: str, to_agent: str, phase: str,
        artifact_digests: Iterable[str], idempotency_key: str, occurred_at: int,
    ) -> tuple[str, ...]:
        for label, value in (
            ("task_id", task_id), ("from_agent", from_agent),
            ("to_agent", to_agent), ("phase", phase),
            ("idempotency_key", idempotency_key),
        ):
            if not isinstance(value, str) or not _ID.fullmatch(value):
                raise HandoffJournalError(f"Invalid {label}.")
        if from_agent == to_agent:
            raise HandoffJournalError("A handoff must have distinct source and target agents.")
        if isinstance(occurred_at, bool) or not isinstance(occurred_at, int) or occurred_at < 0:
            raise HandoffJournalError("occurred_at must be a non-negative integer.")
        if isinstance(artifact_digests, (str, bytes)):
            raise HandoffJournalError("Artifact digests must be a bounded sequence.")
        try:
            iterator = iter(artifact_digests)
            collected = []
            for _ in range(_MAX_ARTIFACTS + 1):
                try:
                    collected.append(next(iterator))
                except StopIteration:
                    break
            digests = tuple(collected)
        except TypeError as exc:
            raise HandoffJournalError("Artifact digests must be iterable.") from exc
        if not 1 <= len(digests) <= _MAX_ARTIFACTS:
            raise HandoffJournalError("A handoff must contain 1 to 40 artifact digests.")
        if any(not isinstance(item, str) or not _DIGEST.fullmatch(item) for item in digests):
            raise HandoffJournalError("Every artifact reference must be a lowercase SHA-256 digest.")
        if len(set(digests)) != len(digests):
            raise HandoffJournalError("Duplicate artifact digests are not accepted.")
        return digests

    def record_handoff(
        self, *, task_id: str, from_agent: str, to_agent: str, phase: str,
        artifact_digests: Iterable[str], idempotency_key: str, occurred_at: int,
    ) -> bool:
        """Append one handoff; return False only for an exact idempotent replay."""
        digests = self._validate(
            task_id, from_agent, to_agent, phase, artifact_digests,
            idempotency_key, occurred_at,
        )
        digest_json = _canonical(list(digests))
        try:
            self._db.execute("BEGIN IMMEDIATE")
            existing = self._db.execute(
                "SELECT task_id,from_agent,to_agent,phase,artifact_digests_json,occurred_at "
                "FROM agent_handoff_events WHERE idempotency_key=?",
                (idempotency_key,),
            ).fetchone()
            expected = (task_id, from_agent, to_agent, phase, digest_json, occurred_at)
            if existing is not None:
                actual = tuple(existing[key] for key in (
                    "task_id", "from_agent", "to_agent", "phase",
                    "artifact_digests_json", "occurred_at",
                ))
                if actual != expected:
                    raise HandoffJournalError(
                        "Idempotency key was already used for different handoff data."
                    )
                self._db.execute("COMMIT")
                return False

            previous = self._db.execute(
                "SELECT event_hash FROM agent_handoff_events ORDER BY sequence DESC LIMIT 1"
            ).fetchone()
            previous_hash = previous["event_hash"] if previous else _ZERO_HASH
            sequence = self._db.execute(
                "SELECT COALESCE(MAX(sequence), 0) + 1 FROM agent_handoff_events"
            ).fetchone()[0]
            event = {
                "sequence": sequence, "idempotency_key": idempotency_key,
                "task_id": task_id, "from_agent": from_agent, "to_agent": to_agent,
                "phase": phase, "artifact_digests": list(digests),
                "occurred_at": occurred_at, "previous_hash": previous_hash,
            }
            self._db.execute(
                """INSERT INTO agent_handoff_events
                   (sequence,idempotency_key,task_id,from_agent,to_agent,phase,
                    artifact_digests_json,occurred_at,previous_hash,event_hash)
                   VALUES(?,?,?,?,?,?,?,?,?,?)""",
                (sequence, idempotency_key, task_id, from_agent, to_agent, phase,
                 digest_json, occurred_at, previous_hash, _event_hash(event)),
            )
            self._db.execute("COMMIT")
            return True
        except HandoffJournalError:
            if self._db.in_transaction:
                self._db.execute("ROLLBACK")
            raise
        except sqlite3.Error as exc:
            if self._db.in_transaction:
                self._db.execute("ROLLBACK")
            raise HandoffJournalError(
                f"Could not append handoff event: {type(exc).__name__}"
            ) from exc

    def events(self, task_id: str) -> tuple[dict[str, object], ...]:
        if not isinstance(task_id, str) or not _ID.fullmatch(task_id):
            raise HandoffJournalError("Invalid task_id.")
        rows = self._db.execute(
            "SELECT * FROM agent_handoff_events WHERE task_id=? ORDER BY sequence",
            (task_id,),
        ).fetchall()
        return tuple({
            "sequence": row["sequence"], "idempotency_key": row["idempotency_key"],
            "task_id": row["task_id"], "from_agent": row["from_agent"],
            "to_agent": row["to_agent"], "phase": row["phase"],
            "artifact_digests": json.loads(row["artifact_digests_json"]),
            "occurred_at": row["occurred_at"], "previous_hash": row["previous_hash"],
            "event_hash": row["event_hash"],
        } for row in rows)

    def verify(
        self, *, max_rows: int = _MAX_ROWS,
        checkpoint_sequence: int | None = None,
    ) -> dict[str, object]:
        """Verify the complete journal using a separate read-only snapshot."""
        return verify_handoff_journal(
            self.db_path, max_rows=max_rows,
            checkpoint_sequence=checkpoint_sequence,
        )

    def close(self) -> None:
        self._db.close()

    def __enter__(self) -> "SQLiteHandoffJournal":
        return self

    def __exit__(self, exc_type, exc, traceback) -> None:
        self.close()


def verify_handoff_journal(
    db_path: str | Path, *, max_rows: int = _MAX_ROWS,
    checkpoint_sequence: int | None = None,
) -> dict[str, object]:
    """Verify the complete global sequence and optionally return one prefix hash.

    checkpoint_sequence=0 refers to the empty-chain zero hash. A positive
    checkpoint is returned only when that exact event exists in the verified chain.
    """
    if not isinstance(db_path, (str, Path)) or not str(db_path).strip():
        raise HandoffJournalError("An explicit journal database path is required.")
    if isinstance(max_rows, bool) or not isinstance(max_rows, int) or not 1 <= max_rows <= _MAX_ROWS:
        raise HandoffJournalError("max_rows must be between 1 and 100000.")
    if (checkpoint_sequence is not None
            and (isinstance(checkpoint_sequence, bool)
                 or not isinstance(checkpoint_sequence, int)
                 or checkpoint_sequence < 0)):
        raise HandoffJournalError("checkpoint_sequence must be a non-negative integer.")
    path = Path(db_path).expanduser().resolve()
    if not path.is_file():
        raise FileNotFoundError("Handoff journal does not exist.")
    connection = sqlite3.connect(path.as_uri() + "?mode=ro", uri=True, timeout=5)
    connection.row_factory = sqlite3.Row
    issues: list[dict[str, str]] = []
    try:
        connection.execute("PRAGMA query_only=ON")
        integrity = [row[0] for row in connection.execute("PRAGMA integrity_check")]
        if integrity != ["ok"]:
            issues.append({"code": "sqlite_integrity", "detail": "; ".join(map(str, integrity))[:500]})
        tables = {row[0] for row in connection.execute(
            "SELECT name FROM sqlite_master WHERE type='table'"
        )}
        if "agent_handoff_events" not in tables:
            return {"ok": False, "read_only": True, "event_count": 0,
                    "issues": [{"code": "missing_table", "detail": "agent_handoff_events"}]}
        triggers = {row[0] for row in connection.execute(
            "SELECT name FROM sqlite_master WHERE type='trigger'"
        )}
        for required_trigger in (
            "agent_handoff_events_no_update",
            "agent_handoff_events_no_delete",
        ):
            if required_trigger not in triggers:
                issues.append({
                    "code": "missing_append_only_trigger",
                    "detail": required_trigger,
                })
        count = connection.execute("SELECT COUNT(*) FROM agent_handoff_events").fetchone()[0]
        if count > max_rows:
            return {"ok": False, "read_only": True, "event_count": count,
                    "truncated": True,
                    "issues": [{"code": "row_limit_exceeded", "detail": str(count)}]}
        rows = connection.execute(
            "SELECT * FROM agent_handoff_events ORDER BY sequence"
        ).fetchall()
        previous_hash = _ZERO_HASH
        checkpoint_hash = _ZERO_HASH if checkpoint_sequence == 0 else None
        seen_keys: set[str] = set()
        for expected_sequence, row in enumerate(rows, start=1):
            try:
                digests = json.loads(row["artifact_digests_json"])
            except (TypeError, json.JSONDecodeError):
                issues.append({"code": "invalid_artifact_digest_json",
                               "detail": f"sequence={row['sequence']}"})
                continue
            if row["sequence"] != expected_sequence:
                issues.append({"code": "sequence_gap", "detail": f"sequence={row['sequence']}"})
            if row["idempotency_key"] in seen_keys:
                issues.append({"code": "duplicate_idempotency_key",
                               "detail": f"sequence={row['sequence']}"})
            seen_keys.add(row["idempotency_key"])
            if row["previous_hash"] != previous_hash:
                issues.append({"code": "previous_hash_mismatch",
                               "detail": f"sequence={row['sequence']}"})
            event = {
                "sequence": row["sequence"], "idempotency_key": row["idempotency_key"],
                "task_id": row["task_id"], "from_agent": row["from_agent"],
                "to_agent": row["to_agent"], "phase": row["phase"],
                "artifact_digests": digests, "occurred_at": row["occurred_at"],
                "previous_hash": row["previous_hash"],
            }
            actual_hash = _event_hash(event)
            if row["event_hash"] != actual_hash:
                issues.append({"code": "event_hash_mismatch",
                               "detail": f"sequence={row['sequence']}"})
            previous_hash = row["event_hash"]
            if checkpoint_sequence == row["sequence"]:
                checkpoint_hash = row["event_hash"]
        result = {"ok": not issues, "read_only": True, "event_count": count,
                  "last_hash": previous_hash, "issues": issues, "truncated": False}
        if checkpoint_sequence is not None:
            result["checkpoint_hash"] = checkpoint_hash
        return result
    finally:
        connection.close()
