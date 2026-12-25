"""Read-only task-queue recovery inspection.

The inspector never mutates queue rows, renews leases, or dispatches workers.
Expired claims remain subject to the queue's existing atomic fencing protocol.
"""
from __future__ import annotations

from datetime import datetime, timezone
import json
from pathlib import Path
import sqlite3
from urllib.parse import quote

from orchestrator.task_contract import parse_task

_REQUIRED_TASK_COLUMNS = {
    "task_id", "spec_json", "status", "created_at", "updated_at",
    "worker_id", "lease_until", "attempts", "lease_generation", "next_attempt_at",
}
_REQUIRED_EVENT_COLUMNS = {
    "event_id", "task_id", "event_type", "actor_id", "occurred_at",
    "previous_status", "new_status", "attempt", "reason", "lease_generation",
}
_STATUSES = {"pending", "claimed", "completed", "blocked"}
_EVENT_TYPES = {
    "enqueued", "claimed", "reclaimed", "lease_renewed",
    "completed", "blocked", "requeued", "retry_scheduled",
}


def _timestamp(value: object, field: str) -> datetime:
    if not isinstance(value, str):
        raise ValueError(f"{field} is not a timestamp")
    parsed = datetime.fromisoformat(value)
    if parsed.tzinfo is None:
        raise ValueError(f"{field} must include a timezone")
    return parsed.astimezone(timezone.utc)


def inspect_task_queue_recovery(
    db_path: str | Path, *, now: datetime | None = None,
    max_rows: int = 10_000, max_items: int = 500,
) -> dict[str, object]:
    """Validate a bounded queue snapshot and classify tasks for operator review."""
    moment = now or datetime.now(timezone.utc)
    if not isinstance(moment, datetime) or moment.tzinfo is None:
        raise ValueError("now must be a timezone-aware datetime")
    moment = moment.astimezone(timezone.utc)
    if isinstance(max_rows, bool) or not isinstance(max_rows, int) or not 1 <= max_rows <= 100_000:
        raise ValueError("max_rows must be between 1 and 100000")
    if isinstance(max_items, bool) or not isinstance(max_items, int) or not 1 <= max_items <= 1000:
        raise ValueError("max_items must be between 1 and 1000")

    path = Path(db_path).expanduser().resolve()
    if not path.is_file():
        raise FileNotFoundError("Task queue database does not exist")
    uri = f"file:{quote(str(path), safe='/')}?mode=ro"
    connection = sqlite3.connect(uri, uri=True, timeout=5)
    connection.row_factory = sqlite3.Row
    issues: list[dict[str, str]] = []
    try:
        connection.execute("PRAGMA query_only=ON")
        connection.execute("BEGIN")
        integrity = [str(row[0]) for row in connection.execute("PRAGMA integrity_check")]
        if integrity != ["ok"]:
            issues.append({"code": "sqlite_integrity", "detail": "; ".join(integrity)[:500]})

        tables = {row["name"] for row in connection.execute(
            "SELECT name FROM sqlite_master WHERE type='table'"
        )}
        if not {"queued_tasks", "queue_events"}.issubset(tables):
            return {
                "ok": False, "read_only": True, "automatic_recovery": False,
                "reason": "missing_queue_tables", "issues": [
                    {"code": "missing_queue_tables", "detail": "queued_tasks or queue_events"}
                ], "items": [], "truncated": False,
            }
        task_columns = {row["name"] for row in connection.execute("PRAGMA table_info(queued_tasks)")}
        event_columns = {row["name"] for row in connection.execute("PRAGMA table_info(queue_events)")}
        if not _REQUIRED_TASK_COLUMNS.issubset(task_columns):
            issues.append({"code": "task_schema_incomplete", "detail": ",".join(sorted(_REQUIRED_TASK_COLUMNS - task_columns))})
        if not _REQUIRED_EVENT_COLUMNS.issubset(event_columns):
            issues.append({"code": "event_schema_incomplete", "detail": ",".join(sorted(_REQUIRED_EVENT_COLUMNS - event_columns))})
        if issues:
            return {
                "ok": False, "read_only": True, "automatic_recovery": False,
                "reason": "queue_validation_failed", "issues": issues,
                "items": [], "truncated": False,
            }

        task_count = connection.execute("SELECT COUNT(*) FROM queued_tasks").fetchone()[0]
        event_count = connection.execute("SELECT COUNT(*) FROM queue_events").fetchone()[0]
        if task_count + event_count > max_rows:
            return {
                "ok": False, "read_only": True, "automatic_recovery": False,
                "reason": "row_limit_exceeded",
                "issues": [{"code": "row_limit_exceeded", "detail": f"{task_count}+{event_count}>{max_rows}"}],
                "task_count": task_count, "event_count": event_count,
                "items": [], "truncated": True,
            }

        tasks = connection.execute("SELECT * FROM queued_tasks ORDER BY task_id").fetchall()
        events = connection.execute("SELECT * FROM queue_events ORDER BY event_id").fetchall()
        task_by_id = {}
        for row in tasks:
            task_id = row["task_id"]
            task_by_id[task_id] = row
            try:
                if not isinstance(task_id, str) or not task_id or len(task_id) > 64:
                    raise ValueError("invalid task ID")
                if row["status"] not in _STATUSES:
                    raise ValueError("invalid status")
                if isinstance(row["attempts"], bool) or not isinstance(row["attempts"], int) or row["attempts"] < 0:
                    raise ValueError("invalid attempts")
                if isinstance(row["lease_generation"], bool) or not isinstance(row["lease_generation"], int) or row["lease_generation"] < 0:
                    raise ValueError("invalid lease generation")
                spec = json.loads(row["spec_json"])
                parse_task(spec)
                _timestamp(row["created_at"], "created_at")
                _timestamp(row["updated_at"], "updated_at")
                if row["status"] == "claimed":
                    if not isinstance(row["worker_id"], str) or not row["worker_id"].strip():
                        raise ValueError("claimed task has no worker")
                    _timestamp(row["lease_until"], "lease_until")
                elif row["worker_id"] is not None or row["lease_until"] is not None:
                    raise ValueError("unclaimed task retains worker lease")
                if row["next_attempt_at"] is not None:
                    if row["status"] != "pending":
                        raise ValueError("retry schedule exists on a non-pending task")
                    _timestamp(row["next_attempt_at"], "next_attempt_at")
            except (TypeError, ValueError, KeyError) as exc:
                issues.append({"code": "invalid_task_record", "detail": f"{str(task_id)[:80]}:{type(exc).__name__}"})

        last_event_id = 0
        for row in events:
            event_id = row["event_id"]
            if not isinstance(event_id, int) or event_id <= last_event_id:
                issues.append({"code": "event_order", "detail": f"event_id={event_id}"})
            if isinstance(event_id, int):
                last_event_id = event_id
            if row["task_id"] not in task_by_id:
                issues.append({"code": "orphan_queue_event", "detail": f"event_id={event_id}"})
            if row["event_type"] not in _EVENT_TYPES:
                issues.append({"code": "unknown_queue_event", "detail": f"event_id={event_id}"})
            if row["new_status"] not in _STATUSES:
                issues.append({"code": "invalid_event_status", "detail": f"event_id={event_id}"})
            if (isinstance(row["attempt"], bool) or not isinstance(row["attempt"], int)
                    or row["attempt"] < 0 or isinstance(row["lease_generation"], bool)
                    or not isinstance(row["lease_generation"], int) or row["lease_generation"] < 0):
                issues.append({"code": "invalid_event_counters", "detail": f"event_id={event_id}"})
            try:
                _timestamp(row["occurred_at"], "occurred_at")
            except (TypeError, ValueError):
                issues.append({"code": "invalid_event_timestamp", "detail": f"event_id={event_id}"})

        # Validate the append-only journal as a state machine, not merely as
        # a collection of individually well-formed rows. A corrupt or partially
        # rewritten event must never be treated as a trustworthy recovery trail.
        transitions = {
            "enqueued": (None, "pending"),
            "claimed": ("pending", "claimed"),
            "reclaimed": ("claimed", "claimed"),
            "lease_renewed": ("claimed", "claimed"),
            "completed": ("claimed", "completed"),
            "blocked": ("claimed", "blocked"),
            "requeued": ("blocked", "pending"),
            "retry_scheduled": ("claimed", "pending"),
        }
        history_by_task: dict[str, list[sqlite3.Row]] = {}
        for event in events:
            task_id = event["task_id"]
            if task_id not in task_by_id:
                continue
            expected_transition = transitions.get(event["event_type"])
            if expected_transition is not None and (
                event["previous_status"], event["new_status"]
            ) != expected_transition:
                issues.append({
                    "code": "invalid_event_transition",
                    "detail": f"event_id={event['event_id']}",
                })
            history_by_task.setdefault(task_id, []).append(event)

        for task_id, history in history_by_task.items():
            previous = None
            previous_time = None
            for event in history:
                event_id = event["event_id"]
                occurred_at = None
                try:
                    occurred_at = _timestamp(event["occurred_at"], "occurred_at")
                except (TypeError, ValueError):
                    pass
                if previous is not None:
                    if event["previous_status"] != previous["new_status"]:
                        issues.append({
                            "code": "event_history_gap",
                            "detail": f"event_id={event_id}",
                        })
                    attempt_valid = (
                        isinstance(event["attempt"], int)
                        and not isinstance(event["attempt"], bool)
                        and event["attempt"] >= 0
                    )
                    previous_attempt_valid = (
                        isinstance(previous["attempt"], int)
                        and not isinstance(previous["attempt"], bool)
                        and previous["attempt"] >= 0
                    )
                    generation_valid = (
                        isinstance(event["lease_generation"], int)
                        and not isinstance(event["lease_generation"], bool)
                        and event["lease_generation"] >= 0
                    )
                    previous_generation_valid = (
                        isinstance(previous["lease_generation"], int)
                        and not isinstance(previous["lease_generation"], bool)
                        and previous["lease_generation"] >= 0
                    )
                    # Malformed counters are reported by the row-validation
                    # pass above. Never compare untrusted SQLite values here:
                    # SQLite's dynamic typing can otherwise raise TypeError
                    # and abort the read-only diagnostic itself.
                    if attempt_valid and previous_attempt_valid:
                        if event["attempt"] < previous["attempt"]:
                            issues.append({
                                "code": "event_attempt_regression",
                                "detail": f"event_id={event_id}",
                            })
                        if event["event_type"] in {"claimed", "reclaimed"}:
                            if event["attempt"] != previous["attempt"] + 1:
                                issues.append({
                                    "code": "event_attempt_step",
                                    "detail": f"event_id={event_id}",
                                })
                        elif event["attempt"] != previous["attempt"]:
                            issues.append({
                                "code": "event_attempt_unexpected_change",
                                "detail": f"event_id={event_id}",
                            })
                    if generation_valid and previous_generation_valid:
                        if event["lease_generation"] < previous["lease_generation"]:
                            issues.append({
                                "code": "event_generation_regression",
                                "detail": f"event_id={event_id}",
                            })
                        if event["event_type"] in {"claimed", "reclaimed"}:
                            # Pre-fencing journals were migrated with generation 0.
                            # Preserve those histories, but enforce exact increments
                            # as soon as a generation-bearing claim appears.
                            if (event["lease_generation"] > 0
                                    and event["lease_generation"] != previous["lease_generation"] + 1):
                                issues.append({
                                    "code": "event_generation_step",
                                    "detail": f"event_id={event_id}",
                                })
                        elif event["lease_generation"] != previous["lease_generation"]:
                            issues.append({
                                "code": "event_generation_unexpected_change",
                                "detail": f"event_id={event_id}",
                            })
                    if occurred_at is not None and previous_time is not None and occurred_at < previous_time:
                        issues.append({
                            "code": "event_time_regression",
                            "detail": f"event_id={event_id}",
                        })
                previous = event
                if occurred_at is not None:
                    previous_time = occurred_at

            latest = history[-1]
            task = task_by_id[task_id]
            if (
                latest["new_status"] != task["status"]
                or latest["attempt"] != task["attempts"]
                or latest["lease_generation"] != task["lease_generation"]
            ):
                issues.append({
                    "code": "event_task_state_mismatch",
                    "detail": str(task_id)[:80],
                })

        if issues:
            return {
                "ok": False, "read_only": True, "automatic_recovery": False,
                "reason": "queue_validation_failed", "task_count": task_count,
                "event_count": event_count, "issues": issues[:100],
                "items": [], "truncated": len(issues) > 100,
            }

        items = []
        for row in tasks[:max_items]:
            status = row["status"]
            lease_until = _timestamp(row["lease_until"], "lease_until") if status == "claimed" else None
            scheduled_at = _timestamp(row["next_attempt_at"], "next_attempt_at") if row["next_attempt_at"] else None
            if status == "pending" and scheduled_at is not None and scheduled_at > moment:
                classification, recommendation = "scheduled_wait", "wait_until_retry_due"
            elif status == "pending":
                classification, recommendation = "pending", "eligible_for_normal_dispatch"
            elif status == "claimed" and lease_until > moment:
                classification, recommendation = "active_lease", "wait_or_escalate_without_stealing_lease"
            elif status == "claimed":
                classification, recommendation = "expired_lease", "eligible_for_atomic_fenced_reclaim"
            else:
                classification, recommendation = "terminal", "preserve_terminal_record"
            items.append({
                "task_id": row["task_id"], "status": status,
                "worker_id": row["worker_id"], "lease_until": row["lease_until"],
                "attempts": row["attempts"], "lease_generation": row["lease_generation"],
                "next_attempt_at": row["next_attempt_at"],
                "classification": classification, "recommendation": recommendation,
            })
        connection.execute("COMMIT")
        return {
            "ok": True, "read_only": True, "automatic_recovery": False,
            "reason": "inspection_only", "task_count": task_count,
            "event_count": event_count, "returned_count": len(items),
            "counts": {key: sum(item["classification"] == key for item in items)
                       for key in ("pending", "scheduled_wait", "active_lease", "expired_lease", "terminal")},
            "items": items, "truncated": task_count > max_items,
            "integrity_check": integrity,
        }
    except sqlite3.Error as exc:
        if connection.in_transaction:
            connection.execute("ROLLBACK")
        raise RuntimeError(f"Could not inspect task queue: {type(exc).__name__}") from exc
    finally:
        connection.close()
