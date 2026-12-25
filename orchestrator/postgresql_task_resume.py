"""Read-only PostgreSQL task/provider recovery inspection."""
from __future__ import annotations

from collections import defaultdict
from datetime import datetime
from typing import Any, Callable

_MAX_ROWS = 100_000
_TERMINAL = {
    "response_received", "transport_error_unknown", "provider_rejected", "not_sent",
}
_RESOLUTIONS = {"confirmed_received", "confirmed_not_received", "indeterminate"}


def inspect_postgresql_task_resume_state(
    connection_factory: Callable[[], Any],
    *,
    task_id: str | None = None,
    run=None,
    max_rows: int = _MAX_ROWS,
) -> dict[str, object]:
    """Check request-journal integrity and replay safety from one read-only snapshot.

    A task-specific inspection requires its saved run so a provider response can
    be matched to the immutable artifact for the same role and phase. Unknown or
    uncorrelated outcomes fail closed; this function never mutates queue state.
    """
    if not callable(connection_factory):
        raise ValueError("An explicit PostgreSQL connection factory is required.")
    if isinstance(max_rows, bool) or not isinstance(max_rows, int) or not 1 <= max_rows <= _MAX_ROWS:
        raise ValueError("max_rows must be between 1 and 100000.")
    if task_id is not None and (
        not isinstance(task_id, str) or not task_id.strip() or len(task_id) > 128
    ):
        raise ValueError("task_id must be non-empty text within 128 characters.")
    if task_id is not None and run is None:
        raise ValueError("A saved TaskRun is required for task-specific recovery inspection.")

    connection = None
    cursor = None
    issues: list[dict[str, str]] = []
    try:
        connection = connection_factory()
        if not callable(getattr(connection, "cursor", None)):
            raise ValueError("Connection factory must return a DB-API connection.")
        if getattr(connection, "autocommit", False):
            raise ValueError("Recovery inspection requires autocommit disabled.")
        cursor = connection.cursor()
        cursor.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")

        required = {
            "queued_tasks": {"task_id"},
            "artifacts": {"task_id", "role", "phase"},
            "provider_request_events": {
                "event_id", "attempt_id", "occurred_at", "provider_id",
                "model_id", "role", "task_id", "phase", "event_type",
            },
            "provider_request_reconciliations": {"attempt_id", "resolution"},
        }
        cursor.execute(
            """SELECT table_name,column_name
               FROM information_schema.columns
               WHERE table_schema=current_schema()
                 AND table_name = ANY(%s)""",
            (list(required),),
        )
        observed: dict[str, set[str]] = defaultdict(set)
        for table_name, column_name in cursor.fetchall():
            observed[table_name].add(column_name)
        for table, columns in required.items():
            missing = columns - observed.get(table, set())
            if missing:
                issues.append({
                    "code": "missing_schema",
                    "detail": f"{table}:{','.join(sorted(missing))}",
                })

        required_triggers = {
            "provider_request_events": (
                "provider_request_no_update_or_delete",
                "provider_request_no_truncate",
            ),
            "provider_request_reconciliations": (
                "provider_reconciliation_no_update_or_delete",
                "provider_reconciliation_no_truncate",
            ),
        }
        cursor.execute(
            """SELECT c.relname,t.tgname,t.tgenabled
               FROM pg_trigger t
               JOIN pg_class c ON c.oid=t.tgrelid
               JOIN pg_namespace n ON n.oid=c.relnamespace
               WHERE n.nspname=current_schema()
                 AND c.relname = ANY(%s)
                 AND NOT t.tgisinternal""",
            (list(required_triggers),),
        )
        trigger_states = {
            (table, name): enabled for table, name, enabled in cursor.fetchall()
        }
        for table, names in required_triggers.items():
            for name in names:
                enabled = trigger_states.get((table, name))
                if enabled is None:
                    issues.append({
                        "code": "missing_append_only_trigger",
                        "detail": f"{table}.{name}",
                    })
                elif enabled not in ("O", "A"):
                    issues.append({
                        "code": "disabled_append_only_trigger",
                        "detail": f"{table}.{name}",
                    })
        if issues:
            connection.rollback()
            return {
                "ok": False, "read_only": True, "provider_safety": "manual_reconciliation_required",
                "issues": issues, "automatic_provider_retry": False,
            }

        cursor.execute("SELECT COUNT(*) FROM provider_request_events")
        event_count = int(cursor.fetchone()[0])
        cursor.execute("SELECT COUNT(*) FROM provider_request_reconciliations")
        reconciliation_count = int(cursor.fetchone()[0])
        if event_count > max_rows or reconciliation_count > max_rows:
            connection.rollback()
            return {
                "ok": False, "read_only": True, "provider_safety": "manual_reconciliation_required",
                "event_count": event_count, "reconciliation_count": reconciliation_count,
                "truncated": True,
                "issues": [{"code": "row_limit_exceeded", "detail": str(max(event_count, reconciliation_count))}],
                "automatic_provider_retry": False,
            }

        cursor.execute(
            """SELECT event_id,attempt_id,occurred_at,provider_id,model_id,role,
                      task_id,phase,event_type
               FROM provider_request_events ORDER BY event_id"""
        )
        rows = cursor.fetchall()
        cursor.execute(
            """SELECT attempt_id,resolution
               FROM provider_request_reconciliations ORDER BY reconciled_at,attempt_id"""
        )
        reconciliation_rows = cursor.fetchall()
        reconciliations: dict[str, list[str]] = defaultdict(list)
        for attempt, resolution in reconciliation_rows:
            if not isinstance(attempt, str) or not attempt.strip() or resolution not in _RESOLUTIONS:
                issues.append({"code": "invalid_provider_reconciliation", "detail": "malformed identity or resolution"})
                continue
            reconciliations[attempt].append(resolution)

        task_ids = {row[6] for row in rows if isinstance(row[6], str)}
        cursor.execute(
            "SELECT task_id FROM queued_tasks WHERE task_id::text = ANY(%s::text[])",
            (list(task_ids),),
        )
        known_tasks = {row[0] for row in cursor.fetchall()}
        groups: dict[str, list[tuple]] = defaultdict(list)
        for row in rows:
            event_id, attempt, occurred_at, provider, model, role, correlated_task, phase, event_type = row
            if not isinstance(attempt, str) or not attempt.strip():
                issues.append({"code": "invalid_provider_attempt_id", "detail": f"event={event_id}"})
                continue
            groups[attempt].append(row)
            if (not isinstance(provider, str) or not provider.strip()
                    or not isinstance(model, str) or not model.strip()
                    or not isinstance(role, str) or not role.strip()):
                issues.append({"code": "invalid_provider_event_context", "detail": attempt[:80]})
            if (correlated_task is None) != (phase is None):
                issues.append({"code": "partial_provider_context", "detail": attempt[:80]})
            if event_type not in {"started", *_TERMINAL}:
                issues.append({"code": "invalid_provider_event_type", "detail": attempt[:80]})
            if correlated_task is not None and correlated_task not in known_tasks:
                issues.append({"code": "orphan_provider_attempt", "detail": attempt[:80]})
            if isinstance(occurred_at, datetime) and occurred_at.tzinfo is None:
                issues.append({"code": "invalid_provider_event_timestamp", "detail": attempt[:80]})

        for attempt, events in groups.items():
            types = [row[8] for row in events]
            context = {(row[3], row[4], row[5], row[6], row[7]) for row in events}
            if len(context) != 1:
                issues.append({"code": "provider_attempt_context_changed", "detail": attempt[:80]})
            if types.count("started") != 1 or types[0] != "started":
                issues.append({"code": "invalid_provider_event_sequence", "detail": attempt[:80]})
            if sum(value in _TERMINAL for value in types) > 1:
                issues.append({"code": "duplicate_provider_terminal", "detail": attempt[:80]})
            timestamps = [row[2] for row in events]
            if any(
                isinstance(left, datetime) and isinstance(right, datetime) and right < left
                for left, right in zip(timestamps, timestamps[1:])
            ):
                issues.append({"code": "provider_event_timestamp_order", "detail": attempt[:80]})
            if len(reconciliations.get(attempt, ())) > 1:
                issues.append({"code": "duplicate_provider_reconciliation", "detail": attempt[:80]})
            if attempt in reconciliations and types[-1] in ("response_received", "provider_rejected", "not_sent"):
                issues.append({"code": "reconciliation_after_conclusive_terminal", "detail": attempt[:80]})
            if events[0][6] is None and (
                len(types) == 1 or types[-1] == "transport_error_unknown"
            ) and attempt not in reconciliations:
                issues.append({"code": "unscoped_unresolved_provider_attempt", "detail": attempt[:80]})

        # A reconciliation must refer to an existing started attempt.
        for attempt in reconciliations:
            if attempt not in groups:
                issues.append({"code": "orphan_provider_reconciliation", "detail": attempt[:80]})

        provider_safety = "no_prior_provider_request"
        matching_attempts = []
        if task_id is not None:
            current_phase = getattr(getattr(run, "workflow", None), "phase", None)
            current_phase = getattr(current_phase, "value", current_phase)
            if not isinstance(current_phase, str) or not current_phase:
                issues.append({"code": "invalid_saved_run_phase", "detail": task_id[:80]})
            else:
                cursor.execute(
                    "SELECT role,phase FROM artifacts WHERE task_id=%s",
                    (task_id,),
                )
                saved_artifacts = {
                    (str(role).casefold(), str(phase).casefold())
                    for role, phase in cursor.fetchall()
                }
                for attempt, events in groups.items():
                    first = events[0]
                    if first[6] != task_id:
                        continue
                    matching_attempts.append(attempt)
                    types = [row[8] for row in events]
                    terminal = types[-1] if len(types) > 1 else None
                    resolution_values = reconciliations.get(attempt, ())
                    resolution = resolution_values[0] if resolution_values else None
                    if resolution == "confirmed_not_received":
                        continue
                    if resolution in ("confirmed_received", "indeterminate"):
                        provider_safety = "manual_reconciliation_required"
                        break
                    if terminal in ("started", "transport_error_unknown"):
                        provider_safety = "manual_reconciliation_required"
                        break
                    if terminal == "response_received":
                        role = str(first[5]).casefold()
                        if (role, str(first[7]).casefold()) not in saved_artifacts:
                            provider_safety = "manual_reconciliation_required"
                            break
                        provider_safety = "reuse_saved_artifacts"
                    elif terminal in ("provider_rejected", "not_sent"):
                        continue
                    else:
                        provider_safety = "manual_reconciliation_required"
                        break
            if issues:
                provider_safety = "manual_reconciliation_required"

        connection.commit()
        return {
            "ok": not issues, "read_only": True, "task_id": task_id,
            "provider_safety": provider_safety,
            "provider_attempt_count": len(matching_attempts),
            "event_count": event_count, "reconciliation_count": reconciliation_count,
            "issues": issues, "automatic_provider_retry": False,
        }
    except Exception as exc:
        if connection is not None:
            try:
                connection.rollback()
            except Exception:
                pass
        return {
            "ok": False, "read_only": True, "task_id": task_id,
            "provider_safety": "manual_reconciliation_required",
            "issues": [{"code": "inspection_failed", "detail": type(exc).__name__}],
            "automatic_provider_retry": False,
        }
    finally:
        if cursor is not None:
            try:
                cursor.close()
            except Exception:
                pass
        if connection is not None:
            connection.close()
