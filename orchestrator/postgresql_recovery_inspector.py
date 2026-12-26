"""Read-only PostgreSQL verifier and crash-recovery coordinator for Docker journal data."""
from __future__ import annotations

import hashlib
import json
import re
from typing import Any, Callable

_EXECUTION_ID = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")
_CONTAINER_ID = re.compile(r"^[0-9a-f]{64}$")
_WORKER_ID = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$")
_EVENT_TYPES = frozenset({
    "reserved", "candidate_recorded", "rejected_recorded",
    "completed", "blocked", "lease_expired",
})


class PostgreSQLRecoveryInspectionError(RuntimeError):
    """Raised when a read-only PostgreSQL recovery inspection cannot complete."""


def _event_key(execution_id: str, generation: int, event_type: str) -> str:
    return hashlib.sha256(
        f"{execution_id}:{generation}:{event_type}".encode("utf-8")
    ).hexdigest()


def _connect(connection_factory: Callable[[], Any]):
    if not callable(connection_factory):
        raise PostgreSQLRecoveryInspectionError("An explicit PostgreSQL connection factory is required.")
    try:
        connection = connection_factory()
    except Exception as exc:
        raise PostgreSQLRecoveryInspectionError(
            f"Could not connect to PostgreSQL recovery journal: {type(exc).__name__}"
        ) from exc
    if not callable(getattr(connection, "cursor", None)):
        try:
            connection.close()
        except Exception:
            pass
        raise PostgreSQLRecoveryInspectionError("Connection factory must return a DB-API connection.")
    if getattr(connection, "autocommit", False):
        connection.close()
        raise PostgreSQLRecoveryInspectionError("Recovery inspection requires autocommit disabled.")
    return connection


def _snapshot_fingerprint(executions: list[tuple], events: list[tuple]) -> str:
    """Fingerprint every recovery row in one database snapshot."""
    payload = {
        "executions": [list(row) for row in executions],
        "events": [list(row) for row in events],
    }
    encoded = json.dumps(
        payload, ensure_ascii=True, sort_keys=True, separators=(",", ":"),
    ).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def verify_postgresql_recovery_journal(
    connection_factory: Callable[[], Any], *, max_rows: int = 10_000,
) -> dict[str, object]:
    """Verify PostgreSQL recovery state in a bounded, repeatable-read, read-only snapshot."""
    if isinstance(max_rows, bool) or not isinstance(max_rows, int) or not 1 <= max_rows <= 100_000:
        raise ValueError("max_rows must be between 1 and 100000.")
    connection = _connect(connection_factory)
    issues: list[dict[str, str]] = []
    try:
        cursor = connection.cursor()
        cursor.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        cursor.execute(
            "SELECT to_regclass('docker_recovery_executions'), to_regclass('docker_recovery_events')"
        )
        tables = cursor.fetchone()
        missing = [
            name for name, value in zip(
                ("docker_recovery_executions", "docker_recovery_events"), tables,
            ) if value is None
        ]
        if missing:
            connection.commit()
            return {
                "ok": False, "read_only": True, "database": "postgresql",
                "execution_count": 0, "event_count": 0,
                "issues": [{"code": "missing_tables", "detail": ",".join(missing)}],
                "truncated": False,
            }

        required_triggers = {
            "docker_recovery_executions": {
                "docker_recovery_executions_insert_guard": (
                    7, "guard_docker_recovery_execution_insert",
                ),
                "docker_recovery_executions_transition_guard": (
                    19, "guard_docker_recovery_execution_transition",
                ),
                "docker_recovery_executions_no_delete": (
                    11, "reject_append_only_mutation",
                ),
                "docker_recovery_executions_no_truncate": (
                    34, "reject_append_only_mutation",
                ),
            },
            "docker_recovery_events": {
                "docker_recovery_events_claim_guard": (
                    7, "guard_docker_recovery_event_claim",
                ),
                "docker_recovery_events_no_update_or_delete": (
                    27, "reject_append_only_mutation",
                ),
                "docker_recovery_events_no_truncate": (
                    34, "reject_append_only_mutation",
                ),
            },
        }
        cursor.execute(
            """SELECT c.relname,t.tgname,t.tgenabled,t.tgtype,p.proname
               FROM pg_trigger t
               JOIN pg_class c ON c.oid=t.tgrelid
               JOIN pg_proc p ON p.oid=t.tgfoid
               WHERE t.tgrelid IN (
                   to_regclass('docker_recovery_executions'),
                   to_regclass('docker_recovery_events')
               )
                 AND NOT t.tgisinternal"""
        )
        trigger_states = {
            (table, name): (enabled, int(trigger_type), function_name)
            for table, name, enabled, trigger_type, function_name in cursor.fetchall()
        }
        for table, required in required_triggers.items():
            for name, (expected_type, expected_function) in required.items():
                state = trigger_states.get((table, name))
                if state is None:
                    issues.append({
                        "code": "missing_required_trigger",
                        "detail": f"{table}.{name}",
                    })
                    continue
                enabled, trigger_type, function_name = state
                if enabled not in ("O", "A"):
                    issues.append({
                        "code": "disabled_required_trigger",
                        "detail": f"{table}.{name}",
                    })
                if trigger_type != expected_type or function_name != expected_function:
                    issues.append({
                        "code": "invalid_required_trigger_definition",
                        "detail": f"{table}.{name}",
                    })

        cursor.execute(
            """SELECT
                   (SELECT COUNT(*) FROM docker_recovery_executions),
                   (SELECT COUNT(*) FROM docker_recovery_events)"""
        )
        execution_count, event_count = map(int, cursor.fetchone())
        if execution_count + event_count > max_rows:
            connection.commit()
            return {
                "ok": False, "read_only": True, "database": "postgresql",
                "execution_count": execution_count, "event_count": event_count,
                "issues": [{
                    "code": "row_limit_exceeded",
                    "detail": f"{execution_count} executions + {event_count} events exceeds {max_rows}",
                }],
                "truncated": True,
            }

        cursor.execute(
            """SELECT execution_id,container_id,status,worker_id,lease_until,
                      generation,updated_at
               FROM docker_recovery_executions ORDER BY execution_id"""
        )
        executions = cursor.fetchall()
        cursor.execute(
            """SELECT event_id,idempotency_key,execution_id,container_id,worker_id,
                      generation,event_type,payload_json,occurred_at
               FROM docker_recovery_events ORDER BY event_id"""
        )
        rows = cursor.fetchall()
        snapshot_fingerprint = _snapshot_fingerprint(executions, rows)
        grouped: dict[str, list[dict[str, object]]] = {}
        last_event_id = 0
        for row in rows:
            (event_id,key,execution_id,container_id,worker_id,generation,
             event_type,payload_json,occurred_at) = row
            if isinstance(event_id, bool) or not isinstance(event_id, int) or event_id <= last_event_id:
                issues.append({"code": "event_order", "detail": f"event_id={event_id}"})
            if isinstance(event_id, int):
                last_event_id = event_id
            if event_type not in _EVENT_TYPES:
                issues.append({"code": "unknown_event_type", "detail": f"event_id={event_id}"})
            if not isinstance(execution_id, str) or not _EXECUTION_ID.fullmatch(execution_id):
                issues.append({"code": "invalid_execution_id", "detail": f"event_id={event_id}"})
            if not isinstance(container_id, str) or not _CONTAINER_ID.fullmatch(container_id):
                issues.append({"code": "invalid_container_id", "detail": f"event_id={event_id}"})
            if not isinstance(worker_id, str) or not _WORKER_ID.fullmatch(worker_id):
                issues.append({"code": "invalid_worker_id", "detail": f"event_id={event_id}"})
            if isinstance(generation, bool) or not isinstance(generation, int) or generation < 1:
                issues.append({"code": "invalid_event_generation", "detail": f"event_id={event_id}"})
            if isinstance(occurred_at, bool) or not isinstance(occurred_at, int) or occurred_at < 0:
                issues.append({"code": "invalid_event_time", "detail": f"event_id={event_id}"})
            try:
                payload = json.loads(payload_json)
                if not isinstance(payload, dict):
                    raise ValueError("payload is not an object")
            except (TypeError, ValueError, json.JSONDecodeError):
                payload = {}
                issues.append({"code": "invalid_payload_json", "detail": f"event_id={event_id}"})
            if (isinstance(execution_id, str) and isinstance(generation, int)
                    and not isinstance(generation, bool) and event_type in _EVENT_TYPES):
                if key != _event_key(execution_id, generation, event_type):
                    issues.append({"code": "idempotency_key_mismatch", "detail": f"{execution_id}:{event_id}"})
                if event_type in ("reserved", "lease_expired", "completed", "blocked"):
                    payload_worker = payload.get(
                        "previous_worker" if event_type == "lease_expired" else "worker_id"
                    )
                    if payload.get("generation") != generation or payload_worker != worker_id:
                        issues.append({"code": "event_payload_claim_mismatch", "detail": f"{execution_id}:{event_id}"})
            if isinstance(execution_id, str):
                grouped.setdefault(execution_id, []).append({
                    "event_id": event_id, "container_id": container_id,
                    "worker_id": worker_id, "generation": generation,
                    "event_type": event_type, "payload": payload,
                    "occurred_at": occurred_at,
                })

        execution_ids: set[str] = set()
        for row in executions:
            execution_id,container_id,status,worker_id,lease_until,generation,updated_at = row
            if not isinstance(execution_id, str) or not _EXECUTION_ID.fullmatch(execution_id):
                issues.append({"code": "invalid_execution_id", "detail": "execution row"})
                continue
            execution_ids.add(execution_id)
            if not isinstance(container_id, str) or not _CONTAINER_ID.fullmatch(container_id):
                issues.append({"code": "invalid_container_id", "detail": execution_id})
            if status not in ("reserved", "completed", "blocked"):
                issues.append({"code": "invalid_execution_status", "detail": execution_id})
            if isinstance(updated_at, bool) or not isinstance(updated_at, int) or updated_at < 0:
                issues.append({"code": "invalid_execution_time", "detail": execution_id})
            if isinstance(generation, bool) or not isinstance(generation, int) or generation < 1:
                issues.append({"code": "invalid_generation", "detail": execution_id})
                continue
            history = grouped.get(execution_id, [])
            if any(item["container_id"] != container_id for item in history):
                issues.append({"code": "container_identity_mismatch", "detail": execution_id})
            by_generation: dict[int, list[str]] = {}
            for item in history:
                if item["worker_id"] is None or not isinstance(item["worker_id"], str):
                    issues.append({"code": "invalid_event_worker", "detail": f"{execution_id}:{item['event_id']}"})
                event_generation = item["generation"]
                if not isinstance(event_generation, int) or isinstance(event_generation, bool):
                    continue
                by_generation.setdefault(event_generation, []).append(str(item["event_type"]))
                if event_generation > generation:
                    issues.append({"code": "future_event_generation", "detail": f"{execution_id}:{item['event_id']}"})
            prior_generations = {
                value for value in by_generation if 1 <= value < generation
            }
            if len(prior_generations) != generation - 1:
                issues.append({"code": "generation_gap", "detail": execution_id})
            for prior_generation in prior_generations:
                types = by_generation.get(prior_generation, [])
                if types.count("reserved") != 1 or types.count("lease_expired") != 1:
                    issues.append({"code": "invalid_prior_generation", "detail": f"{execution_id}:{prior_generation}"})
            current = by_generation.get(generation, [])
            if current.count("reserved") != 1:
                issues.append({"code": "missing_or_duplicate_current_reservation", "detail": execution_id})
            if any(current.count(kind) > 1 for kind in _EVENT_TYPES):
                issues.append({"code": "duplicate_generation_event", "detail": execution_id})
            if status == "reserved":
                if current.count("completed") or current.count("blocked"):
                    issues.append({"code": "terminal_event_for_active_execution", "detail": execution_id})
                if not isinstance(worker_id, str) or not _WORKER_ID.fullmatch(worker_id):
                    issues.append({"code": "invalid_active_worker", "detail": execution_id})
                if isinstance(lease_until, bool) or not isinstance(lease_until, int):
                    issues.append({"code": "invalid_active_lease", "detail": execution_id})
            else:
                if current.count(status) != 1:
                    issues.append({"code": "missing_or_duplicate_terminal_event", "detail": execution_id})
                if worker_id is not None or lease_until is not None:
                    issues.append({"code": "terminal_execution_has_lease", "detail": execution_id})
        for execution_id in grouped:
            if execution_id not in execution_ids:
                issues.append({"code": "orphan_event", "detail": execution_id})

        connection.commit()
        return {
            "ok": not issues, "read_only": True, "database": "postgresql",
            "execution_count": execution_count, "event_count": event_count,
            "snapshot_fingerprint": snapshot_fingerprint,
            "issues": issues, "truncated": False,
        }
    except PostgreSQLRecoveryInspectionError:
        connection.rollback()
        raise
    except Exception as exc:
        connection.rollback()
        raise PostgreSQLRecoveryInspectionError(
            f"Could not verify PostgreSQL recovery journal: {type(exc).__name__}"
        ) from exc
    finally:
        connection.close()


def inspect_postgresql_recovery_state(
    connection_factory: Callable[[], Any], *,
    now_epoch: int, max_items: int = 500,
) -> dict[str, object]:
    """Classify verified PostgreSQL recovery rows without claiming or resuming work."""
    if isinstance(now_epoch, bool) or not isinstance(now_epoch, int) or now_epoch < 0:
        raise ValueError("now_epoch must be a non-negative integer.")
    if isinstance(max_items, bool) or not isinstance(max_items, int) or not 1 <= max_items <= 1000:
        raise ValueError("max_items must be between 1 and 1000.")
    verification = verify_postgresql_recovery_journal(connection_factory, max_rows=10_000)
    if not verification["ok"]:
        return {
            "ok": False, "read_only": True, "automatic_resume": False,
            "reason": "journal_integrity_failed", "verification": verification,
            "items": [], "truncated": False,
        }
    connection = _connect(connection_factory)
    try:
        cursor = connection.cursor()
        cursor.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        cursor.execute(
            """SELECT execution_id,container_id,status,worker_id,lease_until,
                      generation,updated_at
               FROM docker_recovery_executions ORDER BY execution_id"""
        )
        rows = cursor.fetchall()
        cursor.execute(
            """SELECT event_id,idempotency_key,execution_id,container_id,worker_id,
                      generation,event_type,payload_json,occurred_at
               FROM docker_recovery_events ORDER BY event_id"""
        )
        event_rows = cursor.fetchall()
        inspected_fingerprint = _snapshot_fingerprint(rows, event_rows)
        truncated = len(rows) > max_items
        items = []
        for row in rows[:max_items]:
            execution_id,container_id,status,worker_id,lease_until,generation,updated_at = row
            if status in ("completed", "blocked"):
                classification, recommendation = "terminal", "no_resume"
                detail = "Execution is terminal; preserve its audit history."
            elif status == "reserved" and isinstance(lease_until, int) and lease_until > now_epoch:
                classification, recommendation = "active_lease", "wait_for_lease_or_operator_review"
                detail = "Lease has not expired; do not start a competing worker."
            elif status == "reserved" and isinstance(lease_until, int):
                classification, recommendation = "expired_lease", "operator_may_reclaim_with_fencing"
                detail = "Lease expired; a future claimant must use the journal claim API."
            else:
                classification, recommendation = "invalid_state", "manual_review"
                detail = "Unexpected persisted state; do not resume."
            items.append({
                "execution_id": execution_id, "container_id": container_id,
                "status": status, "worker_id": worker_id,
                "lease_until": lease_until, "generation": generation,
                "updated_at": updated_at, "classification": classification,
                "recommendation": recommendation, "detail": detail,
            })
        connection.commit()
    except Exception as exc:
        connection.rollback()
        raise PostgreSQLRecoveryInspectionError(
            f"Could not inspect PostgreSQL recovery state: {type(exc).__name__}"
        ) from exc
    finally:
        connection.close()
    final_verification = verify_postgresql_recovery_journal(connection_factory, max_rows=10_000)
    if (not final_verification["ok"]
            or final_verification.get("snapshot_fingerprint") != verification.get("snapshot_fingerprint")
            or inspected_fingerprint != verification.get("snapshot_fingerprint")):
        return {
            "ok": False, "read_only": True, "automatic_resume": False,
            "reason": "journal_changed_during_inspection",
            "verification": final_verification, "items": [], "truncated": False,
        }
    counts = {
        key: sum(item["classification"] == key for item in items)
        for key in ("active_lease", "expired_lease", "terminal", "invalid_state")
    }
    return {
        "ok": True, "read_only": True, "automatic_resume": False,
        "reason": "inspection_only", "verified": True,
        "execution_count": verification["execution_count"],
        "event_count": verification["event_count"],
        "snapshot_fingerprint": verification["snapshot_fingerprint"],
        "returned_count": len(items), "counts": counts,
        "items": items, "truncated": truncated,
    }
