"""PostgreSQL-backed global reservations for supervised OS child-process slots.

These leases are intentionally distinct from queued-task leases. A reservation
must be acquired by the parent before launching a child and released only after
the process supervisor confirms that the complete process group/job has stopped.
"""
from __future__ import annotations

from dataclasses import dataclass
import re
from typing import Any, Callable
from uuid import UUID, uuid4


_IDENTIFIER = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$")
_WORKER_ID = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,99}$")
_MIN_LEASE_SECONDS = 5
_MAX_LEASE_SECONDS = 900
_DEFAULT_LOCK_TIMEOUT_MS = 5_000
_DEFAULT_STATEMENT_TIMEOUT_MS = 10_000
_MAX_OPERATION_TIMEOUT_MS = 120_000


class PostgreSQLWorkerSlotError(RuntimeError):
    """Raised when the process-slot coordinator cannot safely complete an operation."""


@dataclass(frozen=True)
class WorkerProcessSlotReservation:
    scope_id: str
    worker_id: str
    reservation_id: UUID
    generation: int
    expires_at: Any


def _validate_identity(scope_id: str, worker_id: str) -> None:
    if not isinstance(scope_id, str) or not _IDENTIFIER.fullmatch(scope_id):
        raise ValueError("scope_id must be a safe identifier.")
    if not isinstance(worker_id, str) or not _WORKER_ID.fullmatch(worker_id):
        raise ValueError("worker_id must be a safe identifier.")


def _validate_lease(lease_seconds: int) -> None:
    if (
        isinstance(lease_seconds, bool)
        or not isinstance(lease_seconds, int)
        or not _MIN_LEASE_SECONDS <= lease_seconds <= _MAX_LEASE_SECONDS
    ):
        raise ValueError("lease_seconds is outside the permitted range.")


def _validate_capacity(capacity: int) -> None:
    if isinstance(capacity, bool) or not isinstance(capacity, int) or not 1 <= capacity <= 256:
        raise ValueError("capacity must be an integer from 1 to 256.")


class PostgreSQLWorkerProcessSlotRegistry:
    """Atomic, database-time-based process-slot leases for one coordination database.

    The connection factory is explicit and must point to a dedicated trusted
    coordination database. It is never inferred from a worker task DSN.
    """

    def __init__(
        self,
        connection_factory: Callable[[], Any],
        *,
        lock_timeout_ms: int = _DEFAULT_LOCK_TIMEOUT_MS,
        statement_timeout_ms: int = _DEFAULT_STATEMENT_TIMEOUT_MS,
    ):
        if not callable(connection_factory):
            raise ValueError("An explicit PostgreSQL connection factory is required.")
        for name, value in (
            ("lock_timeout_ms", lock_timeout_ms),
            ("statement_timeout_ms", statement_timeout_ms),
        ):
            if (
                isinstance(value, bool)
                or not isinstance(value, int)
                or not 1 <= value <= _MAX_OPERATION_TIMEOUT_MS
            ):
                raise ValueError(f"{name} must be an integer from 1 to 120000.")
        if lock_timeout_ms > statement_timeout_ms:
            raise ValueError("lock_timeout_ms must not exceed statement_timeout_ms.")
        self._connection_factory = connection_factory
        self._lock_timeout_ms = lock_timeout_ms
        self._statement_timeout_ms = statement_timeout_ms

    def _configure_operation_timeouts(self, cursor: Any) -> None:
        """Bound database lock waits and individual statements in this transaction."""
        cursor.execute(
            "SELECT set_config('lock_timeout', %s, true), "
            "set_config('statement_timeout', %s, true)",
            (f"{self._lock_timeout_ms}ms", f"{self._statement_timeout_ms}ms"),
        )

    def reserve(
        self, scope_id: str, worker_id: str, *, capacity: int, lease_seconds: int,
    ) -> WorkerProcessSlotReservation | None:
        _validate_identity(scope_id, worker_id)
        _validate_capacity(capacity)
        _validate_lease(lease_seconds)
        reservation_id = uuid4()
        connection = None
        cursor = None
        try:
            connection = self._connection_factory()
            if getattr(connection, "autocommit", False):
                raise PostgreSQLWorkerSlotError("Coordinator connections must have autocommit disabled.")
            cursor = connection.cursor()
            self._configure_operation_timeouts(cursor)
            # One transaction-scoped lock serializes all capacity decisions. It
            # is intentionally global: collisions only reduce concurrency.
            cursor.execute("SELECT pg_advisory_xact_lock(%s,%s)", (731904221, 1))
            cursor.execute(
                """SELECT DISTINCT capacity
                   FROM worker_process_slot_reservations
                   WHERE scope_id=%s""",
                (scope_id,),
            )
            scope_capacities = {int(row[0]) for row in cursor.fetchall()}
            if scope_capacities and scope_capacities != {capacity}:
                raise PostgreSQLWorkerSlotError(
                    "A process-slot scope cannot change its configured global capacity."
                )
            cursor.execute(
                """SELECT status, expires_at > clock_timestamp()
                   FROM worker_process_slot_reservations
                   WHERE scope_id=%s AND worker_id=%s FOR UPDATE""",
                (scope_id, worker_id),
            )
            current = cursor.fetchone()
            if current is not None and current[0] == "active" and current[1]:
                connection.commit()
                return None

            cursor.execute(
                """SELECT count(*)
                   FROM worker_process_slot_reservations
                   WHERE scope_id=%s AND status='active'
                     AND expires_at > clock_timestamp()""",
                (scope_id,),
            )
            active_count = int(cursor.fetchone()[0])
            if active_count >= capacity:
                connection.commit()
                return None

            cursor.execute(
                """INSERT INTO worker_process_slot_reservations(
                       scope_id,worker_id,reservation_id,capacity,generation,status,
                       reserved_at,expires_at,updated_at
                   ) VALUES (
                       %s,%s,%s,%s,1,'active',clock_timestamp(),
                       clock_timestamp() + make_interval(secs => %s),
                       clock_timestamp()
                   )
                   ON CONFLICT(scope_id,worker_id) DO UPDATE SET
                       reservation_id=EXCLUDED.reservation_id,
                       generation=worker_process_slot_reservations.generation + 1,
                       status='active',
                       reserved_at=clock_timestamp(),
                       expires_at=clock_timestamp() + make_interval(secs => %s),
                       updated_at=clock_timestamp()
                   WHERE worker_process_slot_reservations.status <> 'active'
                      OR worker_process_slot_reservations.expires_at <= clock_timestamp()
                   RETURNING reservation_id,generation,expires_at""",
                (scope_id, worker_id, reservation_id, capacity, lease_seconds, lease_seconds),
            )
            row = cursor.fetchone()
            if row is None:
                connection.commit()
                return None
            connection.commit()
            return WorkerProcessSlotReservation(
                scope_id, worker_id, row[0], int(row[1]), row[2],
            )
        except PostgreSQLWorkerSlotError:
            if connection is not None:
                try:
                    connection.rollback()
                except Exception:
                    pass
            raise
        except Exception as exc:
            if connection is not None:
                try:
                    connection.rollback()
                except Exception:
                    pass
            raise PostgreSQLWorkerSlotError(
                f"Process-slot reservation failed: {type(exc).__name__}"
            ) from None
        finally:
            if cursor is not None:
                try:
                    cursor.close()
                except Exception:
                    pass
            if connection is not None:
                try:
                    connection.close()
                except Exception:
                    pass

    def renew(
        self, reservation_id: UUID, generation: int, *, lease_seconds: int,
    ) -> bool:
        if not isinstance(reservation_id, UUID):
            raise ValueError("reservation_id must be a UUID.")
        if isinstance(generation, bool) or not isinstance(generation, int) or generation < 1:
            raise ValueError("generation must be a positive integer.")
        _validate_lease(lease_seconds)
        return self._update_lease(
            """UPDATE worker_process_slot_reservations
               SET expires_at=clock_timestamp() + make_interval(secs => %s),
                   updated_at=clock_timestamp()
               WHERE reservation_id=%s AND generation=%s AND status='active'
                 AND expires_at > clock_timestamp()""",
            (lease_seconds, reservation_id, generation),
        )

    def release(self, reservation_id: UUID, generation: int) -> bool:
        if not isinstance(reservation_id, UUID):
            raise ValueError("reservation_id must be a UUID.")
        if isinstance(generation, bool) or not isinstance(generation, int) or generation < 1:
            raise ValueError("generation must be a positive integer.")
        return self._update_lease(
            """UPDATE worker_process_slot_reservations
               SET status='released',expires_at=clock_timestamp(),
                   updated_at=clock_timestamp()
               WHERE reservation_id=%s AND generation=%s AND status='active'""",
            (reservation_id, generation),
        )

    def _update_lease(self, statement: str, parameters: tuple[Any, ...]) -> bool:
        connection = None
        cursor = None
        try:
            connection = self._connection_factory()
            if getattr(connection, "autocommit", False):
                raise PostgreSQLWorkerSlotError("Coordinator connections must have autocommit disabled.")
            cursor = connection.cursor()
            self._configure_operation_timeouts(cursor)
            cursor.execute(statement, parameters)
            updated = cursor.rowcount == 1
            connection.commit()
            return updated
        except PostgreSQLWorkerSlotError:
            if connection is not None:
                try:
                    connection.rollback()
                except Exception:
                    pass
            raise
        except Exception as exc:
            if connection is not None:
                try:
                    connection.rollback()
                except Exception:
                    pass
            raise PostgreSQLWorkerSlotError(
                f"Process-slot update failed: {type(exc).__name__}"
            ) from None
        finally:
            if cursor is not None:
                try:
                    cursor.close()
                except Exception:
                    pass
            if connection is not None:
                try:
                    connection.close()
                except Exception:
                    pass
