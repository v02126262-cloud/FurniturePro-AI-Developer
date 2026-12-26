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


def _validate_event_chains(events, task_by_id, issues: list[dict[str, str]]) -> None:
    """Check that the append-only journal explains each task's current state."""
    by_task: dict[str, list[sqlite3.Row]] = {}
    for event in events:
        task_id = event["task_id"]
        if task_id in task_by_id:
            by_task.setdefault(task_id, []).append(event)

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
    for task_id, task in task_by_id.items():
        history = by_task.get(task_id, [])
        if not history:
            issues.append({"code": "missing_task_event_history", "detail": str(task_id)[:80]})
            continue

        previous_status = None
        previous_attempt = 0
        previous_generation = 0
        previous_occurred_at = None
        for index, event in enumerate(history):
            event_id = event["event_id"]
            event_type = event["event_type"]
            try:
                occurred_at = _timestamp(event["occurred_at"], "occurred_at")
            except (TypeError, ValueError):
                occurred_at = None
            if occurred_at is not None:
                if previous_occurred_at is not None and occurred_at < previous_occurred_at:
                    issues.append({"code": "event_chain_timestamp_order", "detail": f"event_id={event_id}"})
                previous_occurred_at = occurred_at
            expected = transitions.get(event_type)
            if expected is None:
                continue  # The general event validator reports unknown types.
            if index == 0:
                if event_type != "enqueued" or event["previous_status"] is not None:
                    issues.append({"code": "event_chain_start", "detail": f"event_id={event_id}"})
            elif event["previous_status"] != previous_status:
                issues.append({"code": "event_chain_status", "detail": f"event_id={event_id}"})

            if (event["previous_status"], event["new_status"]) != expected:
                issues.append({"code": "event_transition", "detail": f"event_id={event_id}"})

            attempt = event["attempt"]
            generation = event["lease_generation"]
            if (isinstance(attempt, bool) or not isinstance(attempt, int) or attempt < 0
                    or isinstance(generation, bool) or not isinstance(generation, int)
                    or generation < 0):
                # The general event validator has already recorded the malformed
                # counter. Do not let corrupt values crash the recovery inspector.
                previous_status = event["new_status"]
                continue
            if index == 0:
                if attempt != 0 or generation != 0:
                    issues.append({"code": "event_chain_initial_counters", "detail": f"event_id={event_id}"})
            else:
                is_claim = event_type in {"claimed", "reclaimed"}
                expected_attempt = previous_attempt + 1 if is_claim else previous_attempt
                if attempt != expected_attempt:
                    issues.append({"code": "event_chain_attempt", "detail": f"event_id={event_id}"})

                # Generation zero is retained for pre-fencing legacy journal
                # entries. Once fencing is active, claims must advance exactly
                # one generation and non-claim events must preserve it.
                if generation == 0 and previous_generation == 0:
                    pass
                elif is_claim:
                    if generation != previous_generation + 1:
                        issues.append({"code": "event_chain_generation", "detail": f"event_id={event_id}"})
                elif generation != previous_generation:
                    issues.append({"code": "event_chain_generation", "detail": f"event_id={event_id}"})

            previous_status = event["new_status"]
            previous_attempt = attempt
            previous_generation = generation

        if history:
            first = history[0]
            latest = history[-1]
            if first["occurred_at"] != task["created_at"]:
                issues.append({"code": "event_chain_created_at_mismatch", "detail": str(task_id)[:80]})
            if latest["occurred_at"] != task["updated_at"]:
                issues.append({"code": "event_chain_updated_at_mismatch", "detail": str(task_id)[:80]})
            if (latest["new_status"] != task["status"]
                    or latest["attempt"] != task["attempts"]
                    or latest["lease_generation"] != task["lease_generation"]):
                issues.append({"code": "event_chain_state_mismatch", "detail": str(task_id)[:80]})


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
            actor_id = row["actor_id"]
            if not isinstance(actor_id, str) or not actor_id.strip() or len(actor_id) > 100:
                issues.append({"code": "invalid_event_actor", "detail": f"event_id={event_id}"})
            reason = row["reason"]
            if reason is not None and (
                not isinstance(reason, str) or not reason.strip() or len(reason) > 1000
            ):
                issues.append({"code": "invalid_event_reason", "detail": f"event_id={event_id}"})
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

        _validate_event_chains(events, task_by_id, issues)

        if issues:
            return {
                "ok": False, "read_only": True, "automatic_recovery": False,
                "reason": "queue_validation_failed", "task_count": task_count,
                "event_count": event_count, "issues": issues[:100],
                "items": [], "truncated": len(issues) > 100,
            }

        items = []
        counts = {
            key: 0 for key in (
                "pending", "scheduled_wait", "active_lease", "expired_lease", "terminal"
            )
        }
        for task_index, row in enumerate(tasks):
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
            counts[classification] += 1
            if task_index < max_items:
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
            "counts": counts,
            "items": items, "truncated": task_count > max_items,
            "integrity_check": integrity,
        }
    except sqlite3.Error as exc:
        if connection.in_transaction:
            connection.execute("ROLLBACK")
        raise RuntimeError(f"Could not inspect task queue: {type(exc).__name__}") from exc
    finally:
        connection.close()
