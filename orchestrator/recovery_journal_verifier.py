"""Read-only integrity verifier for the durable Docker recovery journal.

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
_CONTAINER_ID = re.compile(r"^[0-9a-f]{64}$")
_IDEMPOTENCY_KEY = re.compile(r"^[0-9a-f]{64}$")
_MAX_SQLITE_INTEGER = (1 << 63) - 1
_EVENT_TYPES = {
    "reserved", "candidate_recorded", "rejected_recorded",
    "completed", "blocked", "lease_expired",
}
_REQUIRED_TABLES = {"docker_recovery_executions", "docker_recovery_events"}


def _normalize_schema_sql(sql: str | None) -> str:
    return " ".join((sql or "").lower().split()).rstrip(";")


_EXPECTED_SCHEMA = {
    "docker_recovery_executions": """CREATE TABLE docker_recovery_executions (
        execution_id TEXT PRIMARY KEY,
        container_id TEXT NOT NULL,
        status TEXT NOT NULL CHECK(status IN ('reserved','completed','blocked')),
        worker_id TEXT,
        lease_until INTEGER,
        generation INTEGER NOT NULL CHECK(generation >= 1),
        updated_at INTEGER NOT NULL
    )""",
    "docker_recovery_events": """CREATE TABLE docker_recovery_events (
        event_id INTEGER PRIMARY KEY AUTOINCREMENT,
        idempotency_key TEXT NOT NULL UNIQUE,
        execution_id TEXT NOT NULL,
        container_id TEXT NOT NULL,
        event_type TEXT NOT NULL CHECK(event_type IN
            ('reserved','candidate_recorded','rejected_recorded',
             'completed','blocked','lease_expired')),
        payload_json TEXT NOT NULL,
        occurred_at INTEGER NOT NULL
    )""",
    "idx_docker_recovery_events_execution": """CREATE INDEX idx_docker_recovery_events_execution
        ON docker_recovery_events(execution_id, event_id)""",
    "docker_recovery_events_no_update": """CREATE TRIGGER docker_recovery_events_no_update
        BEFORE UPDATE ON docker_recovery_events
        BEGIN SELECT RAISE(ABORT, 'recovery events are append-only'); END""",
    "docker_recovery_events_no_delete": """CREATE TRIGGER docker_recovery_events_no_delete
        BEFORE DELETE ON docker_recovery_events
        BEGIN SELECT RAISE(ABORT, 'recovery events are append-only'); END""",
}


def _event_key(execution_id: str, generation: int, event_type: str) -> str:
    raw = f"{execution_id}:{generation}:{event_type}".encode("utf-8")
    return hashlib.sha256(raw).hexdigest()


def _decode_payload(raw: object) -> dict[str, object]:
    """Accept only bounded, canonical JSON objects with unique keys and finite values."""
    if not isinstance(raw, str):
        raise ValueError("payload is not text")
    if len(raw.encode("utf-8")) > 16_384:
        raise ValueError("payload exceeds 16 KiB")

    def reject_duplicate_keys(pairs):
        result = {}
        for key, value in pairs:
            if key in result:
                raise ValueError("duplicate JSON object key")
            result[key] = value
        return result

    def reject_nonstandard_constant(value):
        raise ValueError(f"non-standard JSON constant: {value}")

    payload = json.loads(
        raw,
        object_pairs_hook=reject_duplicate_keys,
        parse_constant=reject_nonstandard_constant,
    )
    if not isinstance(payload, dict):
        raise ValueError("payload is not an object")
    canonical = json.dumps(
        payload, ensure_ascii=False, sort_keys=True,
        separators=(",", ":"), allow_nan=False,
    )
    if canonical != raw:
        raise ValueError("payload is not canonical JSON")
    return payload


def verify_recovery_journal(
    db_path: str | Path, *, max_rows: int = 10_000,
) -> dict[str, object]:
    """Check SQLite and journal invariants without opening a writable connection."""
    if not isinstance(db_path, (str, Path)) or not str(db_path).strip():
        raise ValueError("An explicit non-empty journal path is required.")
    if isinstance(max_rows, bool) or not isinstance(max_rows, int) or not 1 <= max_rows <= 100_000:
        raise ValueError("max_rows must be between 1 and 100000.")
    path = Path(db_path).expanduser().resolve()
    if not path.is_file():
        raise FileNotFoundError("Recovery journal does not exist.")

    uri = f"file:{quote(str(path), safe='/')}?mode=ro"
    connection = sqlite3.connect(uri, uri=True, timeout=5)
    connection.row_factory = sqlite3.Row
    issues: list[dict[str, str]] = []
    try:
        connection.execute("PRAGMA query_only=ON")
        # Keep integrity, counts, rows, and fingerprint on one SQLite snapshot.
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
                "integrity_check": integrity, "execution_count": 0,
                "event_count": 0, "issues": issues, "truncated": False,
            }

        schema_rows = connection.execute(
            "SELECT type,name,sql FROM sqlite_master WHERE name NOT LIKE 'sqlite_%'"
        ).fetchall()
        actual_schema = {row["name"]: row["sql"] for row in schema_rows}
        if set(actual_schema) != set(_EXPECTED_SCHEMA):
            issues.append({
                "code": "schema_object_set_mismatch",
                "detail": "Journal schema objects do not match the required set.",
            })
        else:
            for name, expected_sql in _EXPECTED_SCHEMA.items():
                if _normalize_schema_sql(actual_schema[name]) != _normalize_schema_sql(expected_sql):
                    issues.append({
                        "code": "schema_definition_mismatch",
                        "detail": name,
                    })

        execution_count = connection.execute(
            "SELECT COUNT(*) FROM docker_recovery_executions"
        ).fetchone()[0]
        event_count = connection.execute(
            "SELECT COUNT(*) FROM docker_recovery_events"
        ).fetchone()[0]
        truncated = execution_count + event_count > max_rows
        if truncated:
            issues.append({
                "code": "row_limit_exceeded",
                "detail": f"{execution_count} executions + {event_count} events exceeds {max_rows}",
            })
            return {
                "ok": False, "read_only": True, "database": path.name,
                "integrity_check": integrity, "execution_count": execution_count,
                "event_count": event_count, "issues": issues, "truncated": True,
            }

        executions = connection.execute(
            "SELECT * FROM docker_recovery_executions ORDER BY execution_id"
        ).fetchall()
        events = connection.execute(
            "SELECT * FROM docker_recovery_events ORDER BY event_id"
        ).fetchall()
        # Fingerprint the exact verified rows so read-only consumers can detect
        # same-count mutations between verification and their own snapshot read.
        snapshot_hash = hashlib.sha256()
        for table_name, rows in (
            ("docker_recovery_executions", executions),
            ("docker_recovery_events", events),
        ):
            snapshot_hash.update(table_name.encode("ascii") + b"\\0")
            for row in rows:
                values = []
                for value in tuple(row):
                    if isinstance(value, bytes):
                        values.append({"blob_hex": value.hex()})
                    elif isinstance(value, float):
                        values.append({"float_hex": value.hex()})
                    else:
                        values.append(value)
                encoded_row = json.dumps(
                    values, ensure_ascii=True, separators=(",", ":"), allow_nan=False,
                ).encode("utf-8")
                snapshot_hash.update(len(encoded_row).to_bytes(8, "big"))
                snapshot_hash.update(encoded_row)
        snapshot_digest = snapshot_hash.hexdigest()

        grouped: dict[str, list[dict[str, object]]] = {}
        last_event_id = 0

        for row in events:
            event_id = row["event_id"]
            execution_id = row["execution_id"]
            event_type = row["event_type"]
            container_id = row["container_id"]
            if not isinstance(event_id, int) or event_id <= last_event_id:
                issues.append({"code": "event_order", "detail": f"event_id={event_id}"})
            last_event_id = event_id if isinstance(event_id, int) else last_event_id
            if event_type not in _EVENT_TYPES:
                issues.append({"code": "unknown_event_type", "detail": f"event_id={event_id}"})
            if not isinstance(execution_id, str) or not _EXECUTION_ID.fullmatch(execution_id):
                issues.append({"code": "invalid_execution_id", "detail": f"event_id={event_id}"})
            if not isinstance(container_id, str) or not _CONTAINER_ID.fullmatch(container_id):
                issues.append({"code": "invalid_container_id", "detail": f"event_id={event_id}"})
            if (
                not isinstance(row["idempotency_key"], str)
                or not _IDEMPOTENCY_KEY.fullmatch(row["idempotency_key"])
            ):
                issues.append({"code": "invalid_idempotency_key", "detail": f"event_id={event_id}"})
            occurred_at = row["occurred_at"]
            if (
                isinstance(occurred_at, bool)
                or not isinstance(occurred_at, int)
                or not 0 <= occurred_at <= _MAX_SQLITE_INTEGER
            ):
                issues.append({"code": "invalid_event_timestamp", "detail": f"event_id={event_id}"})
            try:
                payload = _decode_payload(row["payload_json"])
            except (TypeError, ValueError, UnicodeError, RecursionError):
                payload = {}
                issues.append({"code": "invalid_payload_json", "detail": f"event_id={event_id}"})
            if isinstance(execution_id, str):
                grouped.setdefault(execution_id, []).append({
                    "event_id": event_id, "container_id": container_id,
                    "event_type": event_type, "payload": payload,
                    "idempotency_key": row["idempotency_key"],
                    "occurred_at": row["occurred_at"],
                })

        execution_ids = set()
        for execution in executions:
            execution_id = execution["execution_id"]
            container_id = execution["container_id"]
            status = execution["status"]
            generation = execution["generation"]
            execution_ids.add(execution_id)
            if not isinstance(execution_id, str) or not _EXECUTION_ID.fullmatch(execution_id):
                issues.append({"code": "invalid_execution_id", "detail": "execution row"})
                continue
            if not isinstance(container_id, str) or not _CONTAINER_ID.fullmatch(container_id):
                issues.append({"code": "invalid_container_id", "detail": execution_id})
            if status not in ("reserved", "completed", "blocked"):
                issues.append({"code": "invalid_execution_status", "detail": execution_id})
            updated_at = execution["updated_at"]
            if (
                isinstance(updated_at, bool)
                or not isinstance(updated_at, int)
                or not 0 <= updated_at <= _MAX_SQLITE_INTEGER
            ):
                issues.append({"code": "invalid_execution_timestamp", "detail": execution_id})
            if isinstance(generation, bool) or not isinstance(generation, int) or not 1 <= generation <= _MAX_SQLITE_INTEGER:
                issues.append({"code": "invalid_generation", "detail": execution_id})
                continue

            history = grouped.get(execution_id, [])
            if any(item["container_id"] != container_id for item in history):
                issues.append({"code": "container_identity_mismatch", "detail": execution_id})
            by_generation: dict[int, list[str]] = {}
            lifecycle_event_times: dict[int, dict[str, list[object]]] = {}
            active_generation: int | None = None
            last_reserved_generation = 0
            for item in history:
                event_type = item["event_type"]
                payload = item["payload"]
                if not isinstance(payload, dict):
                    continue
                event_generation = payload.get("generation")
                valid_generation = (
                    isinstance(event_generation, int)
                    and not isinstance(event_generation, bool)
                    and 1 <= event_generation <= _MAX_SQLITE_INTEGER
                )
                if event_type in ("reserved", "lease_expired", "completed", "blocked"):
                    if valid_generation:
                        by_generation.setdefault(event_generation, []).append(event_type)
                        lifecycle_event_times.setdefault(event_generation, {}).setdefault(
                            event_type, []
                        ).append(item["occurred_at"])
                    else:
                        issues.append({"code": "missing_event_generation", "detail": f"{execution_id}:{item['event_id']}"})
                expected_key = None
                if event_type in ("reserved", "lease_expired", "completed", "blocked"):
                    if valid_generation:
                        expected_key = _event_key(execution_id, event_generation, event_type)
                elif event_type in ("candidate_recorded", "rejected_recorded"):
                    if active_generation is None:
                        issues.append({"code": "evidence_without_active_reservation", "detail": f"{execution_id}:{item['event_id']}"})
                    else:
                        supplied_generation = payload.get("generation")
                        if "generation" in payload and (
                            isinstance(supplied_generation, bool)
                            or not isinstance(supplied_generation, int)
                            or supplied_generation != active_generation
                        ):
                            issues.append({"code": "evidence_generation_mismatch", "detail": f"{execution_id}:{item['event_id']}"})
                        expected_key = _event_key(execution_id, active_generation, event_type)
                if expected_key is not None and item["idempotency_key"] != expected_key:
                    issues.append({"code": "idempotency_key_mismatch", "detail": f"{execution_id}:{item['event_id']}"})
                if event_type == "reserved":
                    if valid_generation:
                        if active_generation is not None or event_generation != last_reserved_generation + 1:
                            issues.append({"code": "invalid_generation_transition", "detail": f"{execution_id}:{item['event_id']}"})
                        last_reserved_generation = event_generation
                        active_generation = event_generation
                    else:
                        active_generation = None
                elif event_type in ("lease_expired", "completed", "blocked"):
                    if valid_generation:
                        if active_generation != event_generation:
                            issues.append({"code": "event_without_active_generation", "detail": f"{execution_id}:{item['event_id']}"})
                        else:
                            active_generation = None

            # Bind every reservation's lease deadline to its immutable event.
            # Otherwise a row-only lease extension could silently prolong ownership.
            for reserved_generation, event_types in by_generation.items():
                reservation_rows = [
                    item for item in history
                    if item["event_type"] == "reserved"
                    and isinstance(item["payload"], dict)
                    and isinstance(item["payload"].get("generation"), int)
                    and not isinstance(item["payload"].get("generation"), bool)
                    and item["payload"].get("generation") == reserved_generation
                ]
                expiration_rows = [
                    item for item in history
                    if item["event_type"] == "lease_expired"
                    and isinstance(item["payload"], dict)
                    and isinstance(item["payload"].get("generation"), int)
                    and not isinstance(item["payload"].get("generation"), bool)
                    and item["payload"].get("generation") == reserved_generation
                ]
                if len(reservation_rows) != 1:
                    continue
                reservation = reservation_rows[0]
                reservation_payload = reservation["payload"]
                reserved_worker = reservation_payload.get("worker_id")
                reserved_deadline = reservation_payload.get("lease_until")
                if (
                    not isinstance(reserved_worker, str)
                    or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._:-]{0,127}", reserved_worker)
                    or isinstance(reserved_deadline, bool)
                    or not isinstance(reserved_deadline, int)
                    or not 0 <= reserved_deadline <= _MAX_SQLITE_INTEGER
                    or isinstance(reservation["occurred_at"], bool)
                    or not isinstance(reservation["occurred_at"], int)
                    or not 30 <= reserved_deadline - reservation["occurred_at"] <= 3600
                ):
                    issues.append({
                        "code": "invalid_reservation_lease",
                        "detail": f"{execution_id}:{reserved_generation}",
                    })
                    continue
                if reserved_generation == generation and status == "reserved":
                    if (
                        reserved_worker != execution["worker_id"]
                        or reserved_deadline != execution["lease_until"]
                    ):
                        issues.append({
                            "code": "reservation_lease_mismatch",
                            "detail": execution_id,
                        })
                if any(
                    item["payload"].get("previous_worker") != reserved_worker
                    for item in expiration_rows
                ):
                    issues.append({
                        "code": "lease_expiration_owner_mismatch",
                        "detail": f"{execution_id}:{reserved_generation}",
                    })
                if expiration_rows and any(
                    isinstance(item["occurred_at"], bool)
                    or not isinstance(item["occurred_at"], int)
                    or item["occurred_at"] < reserved_deadline
                    for item in expiration_rows
                ):
                    issues.append({
                        "code": "lease_expired_before_deadline",
                        "detail": f"{execution_id}:{reserved_generation}",
                    })

            prior_generations = {
                value for value in by_generation
                if isinstance(value, int) and 1 <= value < generation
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
            if status == "reserved":
                reserved_times = lifecycle_event_times.get(generation, {}).get("reserved", [])
                if len(reserved_times) == 1 and reserved_times[0] != updated_at:
                    issues.append({"code": "execution_timestamp_mismatch", "detail": execution_id})
                if current.count("completed") or current.count("blocked"):
                    issues.append({"code": "terminal_event_for_active_execution", "detail": execution_id})
                if current.count("lease_expired"):
                    issues.append({"code": "expired_current_generation", "detail": execution_id})
                worker_id = execution["worker_id"]
                lease_until = execution["lease_until"]
                if (
                    not isinstance(worker_id, str)
                    or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._:-]{0,127}", worker_id)
                    or isinstance(lease_until, bool)
                    or not isinstance(lease_until, int)
                    or lease_until < 0
                ):
                    issues.append({"code": "invalid_active_lease", "detail": execution_id})
            else:
                terminal_times = lifecycle_event_times.get(generation, {}).get(status, [])
                if len(terminal_times) == 1 and terminal_times[0] != updated_at:
                    issues.append({"code": "execution_timestamp_mismatch", "detail": execution_id})
                if current.count(status) != 1:
                    issues.append({"code": "missing_or_duplicate_terminal_event", "detail": execution_id})
                if execution["worker_id"] is not None or execution["lease_until"] is not None:
                    issues.append({"code": "terminal_execution_has_lease", "detail": execution_id})

        for execution_id in grouped:
            if execution_id not in execution_ids:
                issues.append({"code": "orphan_event", "detail": execution_id})

        return {
            "ok": not issues, "read_only": True, "database": path.name,
            "integrity_check": integrity, "execution_count": execution_count,
            "event_count": event_count, "issues": issues, "truncated": False,
            "snapshot_digest": snapshot_digest,
        }
    except sqlite3.Error as exc:
        raise RuntimeError(
            f"Could not verify recovery journal: {type(exc).__name__}"
        ) from exc
    finally:
        connection.close()
