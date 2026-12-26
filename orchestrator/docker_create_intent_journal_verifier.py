"""Read-only integrity verifier for the durable Docker create-intent journal.

Verification never repairs, truncates, or rewrites journal data.
"""
from __future__ import annotations

import hashlib
import json
from pathlib import Path
import re
import sqlite3
from urllib.parse import quote

_EXECUTION_ID = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")
_DAEMON_ID = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,255}$")
_CONTAINER_ID = re.compile(r"^[0-9a-f]{64}$")
_EVENT_TYPES = {"create_intent", "create_ambiguous", "container_bound"}
_EVIDENCE = {"create_response", "daemon_label_reconciliation"}
_REQUIRED_TABLES = {"docker_create_intents", "docker_create_intent_events"}


def _event_key(execution_id: str, generation: int, event_type: str) -> str:
    raw = f"{execution_id}:{generation}:{event_type}".encode("utf-8")
    return hashlib.sha256(raw).hexdigest()


def verify_docker_create_intent_journal(
    db_path: str | Path, *, max_rows: int = 10_000,
) -> dict[str, object]:
    """Check SQLite integrity, append-only event history, and projection consistency."""
    if not isinstance(db_path, (str, Path)) or not str(db_path).strip():
        raise ValueError("An explicit non-empty journal path is required.")
    if isinstance(max_rows, bool) or not isinstance(max_rows, int) or not 1 <= max_rows <= 100_000:
        raise ValueError("max_rows must be between 1 and 100000.")
    path = Path(db_path).expanduser().resolve()
    if not path.is_file():
        raise FileNotFoundError("Docker create-intent journal does not exist.")

    uri = f"file:{quote(str(path), safe='/')}?mode=ro"
    connection = sqlite3.connect(uri, uri=True, timeout=5)
    connection.row_factory = sqlite3.Row
    issues: list[dict[str, str]] = []
    try:
        connection.execute("PRAGMA query_only=ON")
        connection.execute("BEGIN")
        integrity_rows = connection.execute("PRAGMA integrity_check").fetchall()
        integrity = [str(row[0]) for row in integrity_rows]
        if integrity != ["ok"]:
            issues.append({"code": "sqlite_integrity", "detail": "; ".join(integrity)[:500]})

        tables = {
            row["name"] for row in connection.execute(
                "SELECT name FROM sqlite_master WHERE type='table'"
            )
        }
        missing = sorted(_REQUIRED_TABLES - tables)
        if missing:
            issues.append({"code": "missing_tables", "detail": ",".join(missing)})
            return {
                "ok": False, "read_only": True, "database": path.name,
                "integrity_check": integrity, "intent_count": 0,
                "event_count": 0, "issues": issues, "truncated": False,
            }

        intent_count = connection.execute(
            "SELECT COUNT(*) FROM docker_create_intents"
        ).fetchone()[0]
        event_count = connection.execute(
            "SELECT COUNT(*) FROM docker_create_intent_events"
        ).fetchone()[0]
        if intent_count + event_count > max_rows:
            issues.append({
                "code": "row_limit_exceeded",
                "detail": f"{intent_count} intents + {event_count} events exceeds {max_rows}",
            })
            return {
                "ok": False, "read_only": True, "database": path.name,
                "integrity_check": integrity, "intent_count": intent_count,
                "event_count": event_count, "issues": issues, "truncated": True,
            }

        intents = connection.execute(
            "SELECT * FROM docker_create_intents ORDER BY execution_id"
        ).fetchall()
        events = connection.execute(
            "SELECT * FROM docker_create_intent_events ORDER BY event_id"
        ).fetchall()

        digest = hashlib.sha256()
        for table_name, rows in (("intents", intents), ("events", events)):
            digest.update(table_name.encode("ascii") + b"\\0")
            for row in rows:
                digest.update(repr(tuple(row)).encode("utf-8") + b"\\n")
        content_digest = digest.hexdigest()

        grouped: dict[str, list[dict[str, object]]] = {}
        last_event_id = 0
        for row in events:
            event_id = row["event_id"]
            execution_id = row["execution_id"]
            event_type = row["event_type"]
            daemon_id = row["daemon_id"]
            generation = row["generation"]
            occurred_at = row["occurred_at"]
            if isinstance(event_id, bool) or not isinstance(event_id, int) or event_id <= last_event_id:
                issues.append({"code": "event_order", "detail": f"event_id={event_id}"})
            if isinstance(event_id, int) and not isinstance(event_id, bool):
                last_event_id = max(last_event_id, event_id)
            if not isinstance(execution_id, str) or not _EXECUTION_ID.fullmatch(execution_id):
                issues.append({"code": "invalid_execution_id", "detail": f"event_id={event_id}"})
            if not isinstance(daemon_id, str) or not _DAEMON_ID.fullmatch(daemon_id):
                issues.append({"code": "invalid_daemon_id", "detail": f"event_id={event_id}"})
            if event_type not in _EVENT_TYPES:
                issues.append({"code": "unknown_event_type", "detail": f"event_id={event_id}"})
            if isinstance(generation, bool) or not isinstance(generation, int) or generation < 1:
                issues.append({"code": "invalid_generation", "detail": f"event_id={event_id}"})
            if isinstance(occurred_at, bool) or not isinstance(occurred_at, int) or occurred_at < 0:
                issues.append({"code": "invalid_event_timestamp", "detail": f"event_id={event_id}"})
            try:
                payload = json.loads(row["payload_json"])
                if not isinstance(payload, dict):
                    raise ValueError("payload is not an object")
            except (TypeError, ValueError, json.JSONDecodeError):
                payload = {}
                issues.append({"code": "invalid_payload_json", "detail": f"event_id={event_id}"})

            if isinstance(execution_id, str):
                grouped.setdefault(execution_id, []).append({
                    "event_id": event_id, "daemon_id": daemon_id,
                    "generation": generation, "event_type": event_type,
                    "payload": payload, "event_key": row["event_key"],
                    "occurred_at": occurred_at,
                })
            if (
                isinstance(execution_id, str)
                and isinstance(generation, int) and not isinstance(generation, bool)
                and isinstance(event_type, str) and event_type in _EVENT_TYPES
                and row["event_key"] != _event_key(execution_id, generation, event_type)
            ):
                issues.append({"code": "event_key_mismatch", "detail": f"event_id={event_id}"})

        intent_ids: set[str] = set()
        for intent in intents:
            execution_id = intent["execution_id"]
            daemon_id = intent["daemon_id"]
            generation = intent["generation"]
            state = intent["state"]
            container_id = intent["container_id"]
            created_at = intent["created_at"]
            updated_at = intent["updated_at"]
            if not isinstance(execution_id, str) or not _EXECUTION_ID.fullmatch(execution_id):
                issues.append({"code": "invalid_execution_id", "detail": "intent projection"})
                continue
            intent_ids.add(execution_id)
            if not isinstance(daemon_id, str) or not _DAEMON_ID.fullmatch(daemon_id):
                issues.append({"code": "invalid_daemon_id", "detail": execution_id})
            if isinstance(generation, bool) or not isinstance(generation, int) or generation < 1:
                issues.append({"code": "invalid_generation", "detail": execution_id})
                continue
            if state not in ("pending", "ambiguous", "bound"):
                issues.append({"code": "invalid_intent_state", "detail": execution_id})
            if isinstance(created_at, bool) or not isinstance(created_at, int) or created_at < 0:
                issues.append({"code": "invalid_created_at", "detail": execution_id})
            if isinstance(updated_at, bool) or not isinstance(updated_at, int) or updated_at < 0:
                issues.append({"code": "invalid_updated_at", "detail": execution_id})
            if isinstance(created_at, int) and isinstance(updated_at, int) and updated_at < created_at:
                issues.append({"code": "updated_before_created", "detail": execution_id})
            if state == "bound":
                if not isinstance(container_id, str) or not _CONTAINER_ID.fullmatch(container_id):
                    issues.append({"code": "invalid_bound_container_id", "detail": execution_id})
            elif container_id is not None:
                issues.append({"code": "unbound_intent_has_container", "detail": execution_id})

            history = grouped.get(execution_id, [])
            if any(
                item["daemon_id"] != daemon_id or item["generation"] != generation
                for item in history
            ):
                issues.append({"code": "event_identity_mismatch", "detail": execution_id})
            types = [item["event_type"] for item in history]
            event_timestamps = [
                item["occurred_at"] for item in history
                if isinstance(item["occurred_at"], int)
                and not isinstance(item["occurred_at"], bool)
            ]
            if any(
                current < previous
                for previous, current in zip(event_timestamps, event_timestamps[1:])
            ):
                issues.append({"code": "event_timestamp_regression", "detail": execution_id})
            if not types or types[0] != "create_intent" or types.count("create_intent") != 1:
                issues.append({"code": "missing_or_duplicate_create_intent", "detail": execution_id})
            if types.count("create_ambiguous") > 1 or types.count("container_bound") > 1:
                issues.append({"code": "duplicate_transition_event", "detail": execution_id})
            if any(value not in _EVENT_TYPES for value in types):
                issues.append({"code": "unknown_transition_event", "detail": execution_id})
            if types and types[0] == "create_intent":
                if types not in (
                    ["create_intent"],
                    ["create_intent", "create_ambiguous"],
                    ["create_intent", "container_bound"],
                    ["create_intent", "create_ambiguous", "container_bound"],
                ):
                    issues.append({"code": "invalid_event_transition_order", "detail": execution_id})

            expected_state = (
                "bound" if "container_bound" in types
                else "ambiguous" if "create_ambiguous" in types
                else "pending"
            )
            if state != expected_state:
                issues.append({"code": "projection_state_mismatch", "detail": execution_id})
            if state == "bound" and history:
                bound_events = [item for item in history if item["event_type"] == "container_bound"]
                if bound_events and bound_events[-1]["payload"].get("container_id") != container_id:
                    issues.append({"code": "projection_container_mismatch", "detail": execution_id})

            for item in history:
                payload = item["payload"]
                event_type = item["event_type"]
                if not isinstance(payload, dict):
                    continue
                if event_type == "create_intent":
                    payload_generation = payload.get("generation")
                    if (
                        set(payload) != {"generation"}
                        or isinstance(payload_generation, bool)
                        or not isinstance(payload_generation, int)
                        or payload_generation != generation
                    ):
                        issues.append({"code": "invalid_create_intent_payload", "detail": execution_id})
                elif event_type == "create_ambiguous":
                    reason = payload.get("reason")
                    if (
                        set(payload) != {"reason"}
                        or not isinstance(reason, str) or not reason or len(reason) > 500
                    ):
                        issues.append({"code": "invalid_ambiguity_payload", "detail": execution_id})
                elif event_type == "container_bound":
                    evidence = payload.get("evidence")
                    event_container = payload.get("container_id")
                    if (
                        set(payload) != {"container_id", "evidence"}
                        or not isinstance(event_container, str)
                        or not _CONTAINER_ID.fullmatch(event_container)
                        or not isinstance(evidence, str) or evidence not in _EVIDENCE
                    ):
                        issues.append({"code": "invalid_binding_payload", "detail": execution_id})
            if history and isinstance(created_at, int):
                first_timestamp = history[0]["occurred_at"]
                if first_timestamp != created_at:
                    issues.append({"code": "created_at_mismatch", "detail": execution_id})
            if history and isinstance(updated_at, int):
                timestamps = [
                    item["occurred_at"] for item in history
                    if isinstance(item["occurred_at"], int) and not isinstance(item["occurred_at"], bool)
                ]
                if timestamps and updated_at < max(timestamps):
                    issues.append({"code": "updated_at_before_event", "detail": execution_id})

        for execution_id in grouped:
            if execution_id not in intent_ids:
                issues.append({"code": "orphan_event", "detail": execution_id})

        return {
            "ok": not issues, "read_only": True, "database": path.name,
            "integrity_check": integrity, "intent_count": intent_count,
            "event_count": event_count, "issues": issues,
            "content_digest": content_digest, "truncated": False,
        }
    except sqlite3.Error as exc:
        raise RuntimeError(
            f"Could not verify Docker create-intent journal: {type(exc).__name__}"
        ) from exc
    finally:
        connection.close()
