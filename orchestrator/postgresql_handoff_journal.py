"""PostgreSQL append-only, hash-chained agent handoff journal."""
from __future__ import annotations

import json
from typing import Any, Callable

from .handoff_journal import (
    HandoffJournalError, SQLiteHandoffJournal, _MAX_ROWS, _ZERO_HASH,
    _event_hash, _ID,
)


class PostgreSQLHandoffJournal:
    """DB-API journal with a serialized global hash chain and idempotent writes."""

    def __init__(self, connection_factory: Callable[[], Any]):
        if not callable(connection_factory):
            raise HandoffJournalError("An explicit PostgreSQL connection factory is required.")
        self._connection_factory = connection_factory

    def _connect(self):
        try:
            connection = self._connection_factory()
        except Exception as exc:
            raise HandoffJournalError(
                f"Could not connect to PostgreSQL handoff journal: {type(exc).__name__}"
            ) from exc
        def close_after_validation_failure():
            try:
                close = getattr(connection, "close", None)
                if callable(close):
                    close()
            except Exception:
                pass

        try:
            cursor_factory = getattr(connection, "cursor", None)
            autocommit = getattr(connection, "autocommit", False)
        except Exception as exc:
            close_after_validation_failure()
            raise HandoffJournalError(
                f"Could not validate PostgreSQL handoff journal connection: {type(exc).__name__}"
            ) from exc
        if not callable(cursor_factory):
            close_after_validation_failure()
            raise HandoffJournalError("Connection factory must return a DB-API connection.")
        if autocommit:
            close_after_validation_failure()
            raise HandoffJournalError(
                "PostgreSQL handoff journal connections must have autocommit disabled."
            )
        return connection

    def record_handoff(
        self, *, task_id: str, from_agent: str, to_agent: str, phase: str,
        artifact_digests, idempotency_key: str, occurred_at: int,
    ) -> bool:
        digests = SQLiteHandoffJournal._validate(
            task_id, from_agent, to_agent, phase, artifact_digests,
            idempotency_key, occurred_at,
        )
        digest_json = json.dumps(
            list(digests), ensure_ascii=False, sort_keys=True,
            separators=(",", ":"), allow_nan=False,
        )
        connection = self._connect()
        cursor = None
        try:
            cursor = connection.cursor()
            # This lock protects the global sequence/hash predecessor across
            # independent processes; row locks alone cannot lock an empty tail.
            cursor.execute("SELECT pg_advisory_xact_lock(%s,%s)", (731904222, 0))
            cursor.execute(
                """SELECT task_id,from_agent,to_agent,phase,
                          artifact_digests_json,occurred_at
                   FROM agent_handoff_events WHERE idempotency_key=%s""",
                (idempotency_key,),
            )
            existing = cursor.fetchone()
            expected = (
                task_id, from_agent, to_agent, phase, digest_json, occurred_at,
            )
            if existing is not None:
                actual = (
                    existing[0], existing[1], existing[2], existing[3],
                    json.dumps(
                        json.loads(existing[4]), ensure_ascii=False,
                        sort_keys=True, separators=(",", ":"), allow_nan=False,
                    ),
                    int(existing[5]),
                )
                if actual != expected:
                    raise HandoffJournalError(
                        "Idempotency key was already used for different handoff data."
                    )
                connection.commit()
                return False

            cursor.execute(
                "SELECT event_hash FROM agent_handoff_events ORDER BY sequence DESC LIMIT 1"
            )
            previous = cursor.fetchone()
            previous_hash = previous[0] if previous is not None else _ZERO_HASH
            cursor.execute(
                "SELECT COALESCE(MAX(sequence),0) + 1 FROM agent_handoff_events"
            )
            sequence_row = cursor.fetchone()
            if sequence_row is None or not isinstance(sequence_row[0], int):
                raise HandoffJournalError("PostgreSQL did not allocate a handoff sequence.")
            sequence = sequence_row[0]
            event = {
                "sequence": sequence, "idempotency_key": idempotency_key,
                "task_id": task_id, "from_agent": from_agent, "to_agent": to_agent,
                "phase": phase, "artifact_digests": list(digests),
                "occurred_at": occurred_at, "previous_hash": previous_hash,
            }
            cursor.execute(
                """INSERT INTO agent_handoff_events(
                       sequence,idempotency_key,task_id,from_agent,to_agent,phase,
                       artifact_digests_json,occurred_at,previous_hash,event_hash
                   ) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)""",
                (
                    sequence, idempotency_key, task_id, from_agent, to_agent,
                    phase, digest_json, occurred_at, previous_hash, _event_hash(event),
                ),
            )
            connection.commit()
            return True
        except HandoffJournalError:
            connection.rollback()
            raise
        except Exception as exc:
            connection.rollback()
            raise HandoffJournalError(
                f"Could not append PostgreSQL handoff event: {type(exc).__name__}"
            ) from exc
        finally:
            if cursor is not None:
                try:
                    cursor.close()
                except Exception:
                    pass
            connection.close()

    def events(self, task_id: str) -> tuple[dict[str, object], ...]:
        if not isinstance(task_id, str) or not _ID.fullmatch(task_id):
            raise HandoffJournalError("Invalid task_id.")
        connection = self._connect()
        cursor = None
        try:
            cursor = connection.cursor()
            cursor.execute(
                """SELECT sequence,idempotency_key,task_id,from_agent,to_agent,
                          phase,artifact_digests_json,occurred_at,previous_hash,event_hash
                   FROM agent_handoff_events WHERE task_id=%s ORDER BY sequence""",
                (task_id,),
            )
            rows = cursor.fetchall()
            result = []
            for row in rows:
                try:
                    digests = json.loads(row[6])
                except (TypeError, json.JSONDecodeError) as exc:
                    raise HandoffJournalError(
                        "PostgreSQL handoff journal contains invalid digest JSON."
                    ) from exc
                result.append({
                    "sequence": row[0], "idempotency_key": row[1],
                    "task_id": row[2], "from_agent": row[3], "to_agent": row[4],
                    "phase": row[5], "artifact_digests": digests,
                    "occurred_at": row[7], "previous_hash": row[8],
                    "event_hash": row[9],
                })
            connection.commit()
            return tuple(result)
        except HandoffJournalError:
            connection.rollback()
            raise
        except Exception as exc:
            connection.rollback()
            raise HandoffJournalError(
                f"Could not read PostgreSQL handoff events: {type(exc).__name__}"
            ) from exc
        finally:
            if cursor is not None:
                try:
                    cursor.close()
                except Exception:
                    pass
            connection.close()

    def verify(
        self, *, max_rows: int = _MAX_ROWS,
        checkpoint_sequence: int | None = None,
    ) -> dict[str, object]:
        if (isinstance(max_rows, bool) or not isinstance(max_rows, int)
                or not 1 <= max_rows <= _MAX_ROWS):
            raise HandoffJournalError("max_rows must be between 1 and 100000.")
        if (checkpoint_sequence is not None
                and (isinstance(checkpoint_sequence, bool)
                     or not isinstance(checkpoint_sequence, int)
                     or checkpoint_sequence < 0)):
            raise HandoffJournalError("checkpoint_sequence must be a non-negative integer.")
        connection = self._connect()
        cursor = None
        issues: list[dict[str, str]] = []
        try:
            cursor = connection.cursor()
            cursor.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
            cursor.execute("SELECT to_regclass('agent_handoff_events')")
            relation = cursor.fetchone()
            if relation is None or relation[0] is None:
                return {
                    "ok": False, "read_only": True, "event_count": 0,
                    "issues": [{"code": "missing_table", "detail": "agent_handoff_events"}],
                }
            cursor.execute(
                """SELECT tgname,tgenabled FROM pg_trigger
                   WHERE tgrelid=to_regclass('agent_handoff_events')
                     AND NOT tgisinternal"""
            )
            trigger_states = {row[0]: row[1] for row in cursor.fetchall()}
            for required in (
                "agent_handoff_events_no_update_or_delete",
                "agent_handoff_events_no_truncate",
            ):
                if required not in trigger_states:
                    issues.append({
                        "code": "missing_append_only_trigger", "detail": required,
                    })
                elif trigger_states[required] not in ("O", "A"):
                    issues.append({
                        "code": "disabled_append_only_trigger", "detail": required,
                    })
            cursor.execute("SELECT COUNT(*) FROM agent_handoff_events")
            count_row = cursor.fetchone()
            count = int(count_row[0]) if count_row else -1
            if count < 0:
                raise HandoffJournalError("PostgreSQL returned an invalid handoff event count.")
            if count > max_rows:
                return {
                    "ok": False, "read_only": True, "event_count": count,
                    "truncated": True,
                    "issues": [{"code": "row_limit_exceeded", "detail": str(count)}],
                }
            cursor.execute(
                """SELECT sequence,idempotency_key,task_id,from_agent,to_agent,
                          phase,artifact_digests_json,occurred_at,previous_hash,event_hash
                   FROM agent_handoff_events ORDER BY sequence"""
            )
            rows = cursor.fetchall()
            previous_hash = _ZERO_HASH
            checkpoint_hash = _ZERO_HASH if checkpoint_sequence == 0 else None
            seen_keys: set[str] = set()
            for expected_sequence, row in enumerate(rows, start=1):
                try:
                    digests = json.loads(row[6])
                except (TypeError, json.JSONDecodeError):
                    issues.append({
                        "code": "invalid_artifact_digest_json",
                        "detail": f"sequence={row[0]}",
                    })
                    continue
                if row[0] != expected_sequence:
                    issues.append({"code": "sequence_gap", "detail": f"sequence={row[0]}"})
                if row[1] in seen_keys:
                    issues.append({
                        "code": "duplicate_idempotency_key", "detail": f"sequence={row[0]}",
                    })
                seen_keys.add(row[1])
                if row[8] != previous_hash:
                    issues.append({
                        "code": "previous_hash_mismatch", "detail": f"sequence={row[0]}",
                    })
                event = {
                    "sequence": row[0], "idempotency_key": row[1],
                    "task_id": row[2], "from_agent": row[3], "to_agent": row[4],
                    "phase": row[5], "artifact_digests": digests,
                    "occurred_at": row[7], "previous_hash": row[8],
                }
                actual_hash = _event_hash(event)
                if row[9] != actual_hash:
                    issues.append({
                        "code": "event_hash_mismatch", "detail": f"sequence={row[0]}",
                    })
                previous_hash = row[9]
                if checkpoint_sequence == row[0]:
                    checkpoint_hash = row[9]
            result = {
                "ok": not issues, "read_only": True, "event_count": count,
                "last_hash": previous_hash, "issues": issues, "truncated": False,
            }
            if checkpoint_sequence is not None:
                result["checkpoint_hash"] = checkpoint_hash
            connection.commit()
            return result
        except HandoffJournalError:
            connection.rollback()
            raise
        except Exception as exc:
            connection.rollback()
            raise HandoffJournalError(
                f"Could not verify PostgreSQL handoff journal: {type(exc).__name__}"
            ) from exc
        finally:
            if cursor is not None:
                try:
                    cursor.close()
                except Exception:
                    pass
            connection.close()

    def close(self) -> None:
        """The adapter owns no persistent connection."""
        return None
