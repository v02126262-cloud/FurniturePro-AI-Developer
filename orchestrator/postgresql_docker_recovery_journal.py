"""PostgreSQL generation-fenced, append-only Docker recovery journal."""
from __future__ import annotations

import hashlib
import json
import re
from typing import Any, Callable, Mapping

from .execution_recovery_journal import (
    RecoveryClaim, RecoveryEvent, RecoveryJournalError,
)

_EXECUTION_ID = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")
_CONTAINER_ID = re.compile(r"^[0-9a-f]{64}$")
_WORKER_ID = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$")
_EVENT_TYPES = frozenset({
    "reserved", "candidate_recorded", "rejected_recorded",
    "completed", "blocked", "lease_expired",
})


class PostgreSQLDockerRecoveryJournal:
    """DB-API adapter with advisory-locked claims and generation-fenced events."""

    def __init__(self, connection_factory: Callable[[], Any]):
        if not callable(connection_factory):
            raise RecoveryJournalError("An explicit PostgreSQL connection factory is required.")
        self._connection_factory = connection_factory

    def _connect(self):
        try:
            connection = self._connection_factory()
        except Exception as exc:
            raise RecoveryJournalError(
                f"Could not connect to PostgreSQL recovery journal: {type(exc).__name__}"
            ) from None
        if not callable(getattr(connection, "cursor", None)):
            try:
                connection.close()
            except Exception:
                pass
            raise RecoveryJournalError("Connection factory must return a DB-API connection.")
        if getattr(connection, "autocommit", False):
            connection.close()
            raise RecoveryJournalError("PostgreSQL recovery connections must have autocommit disabled.")
        return connection

    @staticmethod
    def _validate(execution_id: str, container_id: str, worker_id: str) -> None:
        if not isinstance(execution_id, str) or not _EXECUTION_ID.fullmatch(execution_id):
            raise RecoveryJournalError("Invalid execution ID.")
        if not isinstance(container_id, str) or not _CONTAINER_ID.fullmatch(container_id):
            raise RecoveryJournalError("A canonical full container ID is required.")
        if not isinstance(worker_id, str) or not _WORKER_ID.fullmatch(worker_id):
            raise RecoveryJournalError("Invalid recovery worker ID.")

    @staticmethod
    def _event_key(execution_id: str, generation: int, event_type: str) -> str:
        raw = f"{execution_id}:{generation}:{event_type}".encode("utf-8")
        return hashlib.sha256(raw).hexdigest()

    @staticmethod
    def _append_event(
        cursor, *, key: str, execution_id: str, container_id: str,
        worker_id: str, generation: int, event_type: str,
        payload: Mapping[str, object],
    ) -> bool:
        try:
            encoded = json.dumps(
                dict(payload), ensure_ascii=False, sort_keys=True,
                separators=(",", ":"), allow_nan=False,
            )
        except (TypeError, ValueError) as exc:
            raise RecoveryJournalError("Recovery event payload must be finite JSON data.") from None
        if len(encoded.encode("utf-8")) > 16_384:
            raise RecoveryJournalError("Event payload exceeds the 16 KiB limit.")
        cursor.execute(
            """SELECT container_id,worker_id,generation,event_type,payload_json
               FROM docker_recovery_events WHERE idempotency_key=%s""",
            (key,),
        )
        row = cursor.fetchone()
        if row is not None:
            if (row[0], row[1], int(row[2]), row[3], row[4]) != (
                container_id, worker_id, generation, event_type, encoded,
            ):
                raise RecoveryJournalError(
                    "Idempotency key already exists with different event data."
                )
            return False
        cursor.execute(
            """INSERT INTO docker_recovery_events(
                   idempotency_key,execution_id,container_id,worker_id,generation,
                   event_type,payload_json,occurred_at
               ) VALUES (%s,%s,%s,%s,%s,%s,%s,
                         floor(extract(epoch from clock_timestamp()))::bigint)""",
            (key, execution_id, container_id, worker_id, generation,
             event_type, encoded),
        )
        return True

    def claim(
        self, execution_id: str, container_id: str, worker_id: str, *,
        now_epoch: int | None = None, lease_seconds: int = 300,
    ) -> RecoveryClaim | None:
        # Keep the portable journal call shape; PostgreSQL remains the
        # authoritative clock for leases and event timestamps.
        if now_epoch is not None and (
            isinstance(now_epoch, bool) or not isinstance(now_epoch, int) or now_epoch < 0
        ):
            raise RecoveryJournalError("now_epoch must be a non-negative integer.")
        self._validate(execution_id, container_id, worker_id)
        if (isinstance(lease_seconds, bool) or not isinstance(lease_seconds, int)
                or not 30 <= lease_seconds <= 3600):
            raise RecoveryJournalError("lease_seconds must be between 30 and 3600.")
        connection = self._connect()
        try:
            cursor = connection.cursor()
            cursor.execute(
                "SELECT pg_advisory_xact_lock(hashtext(%s), hashtext('docker-recovery'))",
                (execution_id,),
            )
            cursor.execute(
                """SELECT container_id,status,worker_id,lease_until,generation
                   FROM docker_recovery_executions WHERE execution_id=%s FOR UPDATE""",
                (execution_id,),
            )
            row = cursor.fetchone()
            cursor.execute("SELECT floor(extract(epoch from clock_timestamp()))::bigint")
            now_epoch = int(cursor.fetchone()[0])
            if row is not None:
                if row[0] != container_id:
                    raise RecoveryJournalError(
                        "Execution ID is already bound to another container."
                    )
                if row[1] in ("completed", "blocked"):
                    connection.commit()
                    return None
                if int(row[3]) > now_epoch:
                    connection.commit()
                    return None
                generation = int(row[4]) + 1
                if row[2]:
                    self._append_event(
                        cursor,
                        key=self._event_key(execution_id, int(row[4]), "lease_expired"),
                        execution_id=execution_id, container_id=container_id,
                        worker_id=row[2], generation=int(row[4]),
                        event_type="lease_expired",
                        payload={"previous_worker": row[2], "generation": int(row[4])},
                    )
                cursor.execute(
                    """UPDATE docker_recovery_executions
                       SET worker_id=%s,
                           lease_until=floor(extract(epoch from clock_timestamp()))::bigint + %s,
                           generation=%s,
                           updated_at=floor(extract(epoch from clock_timestamp()))::bigint
                       WHERE execution_id=%s
                       RETURNING lease_until""",
                    (worker_id, lease_seconds, generation, execution_id),
                )
                lease_until = int(cursor.fetchone()[0])
                if cursor.rowcount != 1:
                    raise RecoveryJournalError("Recovery reclaim compare-and-set failed.")
            else:
                generation = 1
                cursor.execute(
                    """INSERT INTO docker_recovery_executions(
                           execution_id,container_id,status,worker_id,lease_until,
                           generation,updated_at
                       ) VALUES (
                           %s,%s,'reserved',%s,
                           floor(extract(epoch from clock_timestamp()))::bigint + %s,
                           1,
                           floor(extract(epoch from clock_timestamp()))::bigint
                       )
                       RETURNING lease_until""",
                    (execution_id, container_id, worker_id, lease_seconds),
                )
                lease_until = int(cursor.fetchone()[0])
            self._append_event(
                cursor,
                key=self._event_key(execution_id, generation, "reserved"),
                execution_id=execution_id, container_id=container_id,
                worker_id=worker_id, generation=generation,
                event_type="reserved",
                payload={"worker_id": worker_id, "generation": generation,
                         "lease_until": lease_until},
            )
            connection.commit()
            return RecoveryClaim(
                execution_id, container_id, worker_id, generation,
                lease_until,
            )
        except RecoveryJournalError:
            connection.rollback()
            raise
        except Exception as exc:
            connection.rollback()
            raise RecoveryJournalError(
                f"Could not reserve PostgreSQL recovery execution: {type(exc).__name__}"
            ) from None
        finally:
            connection.close()

    def _assert_live_claim(self, cursor, claim: RecoveryClaim) -> None:
        cursor.execute(
            """SELECT container_id,worker_id,lease_until,generation,status
               FROM docker_recovery_executions WHERE execution_id=%s FOR UPDATE""",
            (claim.execution_id,),
        )
        row = cursor.fetchone()
        cursor.execute("SELECT floor(extract(epoch from clock_timestamp()))::bigint")
        database_now = int(cursor.fetchone()[0])
        if row is None or (
            row[0] != claim.container_id or row[1] != claim.worker_id
            or int(row[3]) != claim.generation or row[4] != "reserved"
            or int(row[2]) <= database_now
        ):
            raise RecoveryJournalError(
                "Recovery claim is stale, expired, or no longer owned."
            )

    def record(
        self, claim: RecoveryClaim, event_type: str, *,
        payload: Mapping[str, object], now_epoch: int | None = None,
    ) -> bool:
        # Compatibility argument only; event time is generated by PostgreSQL.
        if now_epoch is not None and (
            isinstance(now_epoch, bool) or not isinstance(now_epoch, int) or now_epoch < 0
        ):
            raise RecoveryJournalError("now_epoch must be a non-negative integer.")
        if not isinstance(claim, RecoveryClaim):
            raise RecoveryJournalError("A valid recovery claim is required.")
        self._validate(claim.execution_id, claim.container_id, claim.worker_id)
        if event_type not in ("candidate_recorded", "rejected_recorded"):
            raise RecoveryJournalError(
                "Only candidate/rejection evidence can be recorded through this method."
            )
        if not isinstance(payload, Mapping):
            raise RecoveryJournalError("Event payload must be a mapping.")
        connection = self._connect()
        try:
            cursor = connection.cursor()
            self._assert_live_claim(cursor, claim)
            inserted = self._append_event(
                cursor,
                key=self._event_key(claim.execution_id, claim.generation, event_type),
                execution_id=claim.execution_id, container_id=claim.container_id,
                worker_id=claim.worker_id, generation=claim.generation,
                event_type=event_type, payload=payload,
            )
            connection.commit()
            return inserted
        except RecoveryJournalError:
            connection.rollback()
            raise
        except Exception as exc:
            connection.rollback()
            raise RecoveryJournalError(
                f"Could not append PostgreSQL recovery evidence: {type(exc).__name__}"
            ) from None
        finally:
            connection.close()

    def finish(
        self, claim: RecoveryClaim, *, outcome: str,
        now_epoch: int | None = None, reason: str = "",
    ) -> bool:
        # Compatibility argument only; transition time is generated by PostgreSQL.
        if now_epoch is not None and (
            isinstance(now_epoch, bool) or not isinstance(now_epoch, int) or now_epoch < 0
        ):
            raise RecoveryJournalError("now_epoch must be a non-negative integer.")
        if not isinstance(claim, RecoveryClaim):
            raise RecoveryJournalError("A valid recovery claim is required.")
        if outcome not in ("completed", "blocked"):
            raise RecoveryJournalError("Outcome must be completed or blocked.")
        self._validate(claim.execution_id, claim.container_id, claim.worker_id)
        if not isinstance(reason, str) or len(reason) > 500:
            raise RecoveryJournalError("Reason must be a string of at most 500 characters.")
        connection = self._connect()
        try:
            cursor = connection.cursor()
            self._assert_live_claim(cursor, claim)
            self._append_event(
                cursor,
                key=self._event_key(claim.execution_id, claim.generation, outcome),
                execution_id=claim.execution_id, container_id=claim.container_id,
                worker_id=claim.worker_id, generation=claim.generation,
                event_type=outcome,
                payload={"worker_id": claim.worker_id,
                         "generation": claim.generation, "reason": reason},
            )
            cursor.execute(
                """UPDATE docker_recovery_executions
                   SET status=%s,worker_id=NULL,lease_until=NULL,
                       updated_at=floor(extract(epoch from clock_timestamp()))::bigint
                   WHERE execution_id=%s AND generation=%s AND worker_id=%s
                     AND status='reserved'""",
                (outcome, claim.execution_id, claim.generation, claim.worker_id),
            )
            if cursor.rowcount != 1:
                raise RecoveryJournalError("Recovery terminal transition compare-and-set failed.")
            connection.commit()
            return True
        except RecoveryJournalError:
            connection.rollback()
            raise
        except Exception as exc:
            connection.rollback()
            raise RecoveryJournalError(
                f"Could not finish PostgreSQL recovery execution: {type(exc).__name__}"
            ) from None
        finally:
            connection.close()

    def events(self, execution_id: str) -> tuple[RecoveryEvent, ...]:
        if not isinstance(execution_id, str) or not _EXECUTION_ID.fullmatch(execution_id):
            raise RecoveryJournalError("Invalid execution ID.")
        connection = self._connect()
        try:
            cursor = connection.cursor()
            cursor.execute(
                """SELECT event_id,idempotency_key,execution_id,container_id,
                          event_type,payload_json,occurred_at
                   FROM docker_recovery_events WHERE execution_id=%s ORDER BY event_id""",
                (execution_id,),
            )
            result = tuple(RecoveryEvent(
                int(row[0]), row[1], row[2], row[3], row[4],
                json.loads(row[5]), int(row[6]),
            ) for row in cursor.fetchall())
            connection.commit()
            return result
        except Exception as exc:
            connection.rollback()
            raise RecoveryJournalError(
                f"Could not read PostgreSQL recovery journal: {type(exc).__name__}"
            ) from None
        finally:
            connection.close()

    def close(self) -> None:
        """The adapter owns no persistent connection."""
        return None
