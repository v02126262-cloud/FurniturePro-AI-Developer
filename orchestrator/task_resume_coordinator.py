"""Read-only cross-store task resume inspection.

Combines queue state, immutable run artifacts, and content-free provider request
events. It never claims work, calls a model, repairs a journal, or resumes tasks.
"""
from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path
import hashlib
import json
import sqlite3
from urllib.parse import quote

_MAX_ROWS = 100_000
_MAX_ITEMS = 1_000
_QUEUE_TABLES = {"queued_tasks", "queue_events"}
_RUN_TABLES = {"task_runs", "artifacts"}
_PROVIDER_TABLES = {"provider_request_events", "provider_request_reconciliations"}


def _open_readonly(path: str | Path) -> sqlite3.Connection:
    resolved = Path(path).expanduser().resolve()
    if not resolved.is_file():
        raise FileNotFoundError(f"Required recovery database is missing: {resolved.name}")
    uri = f"file:{quote(str(resolved), safe='/')}?mode=ro"
    connection = sqlite3.connect(uri, uri=True, timeout=5)
    connection.row_factory = sqlite3.Row
    connection.execute("PRAGMA query_only=ON")
    connection.execute("BEGIN")
    return connection


def _tables(connection: sqlite3.Connection) -> set[str]:
    return {row["name"] for row in connection.execute(
        "SELECT name FROM sqlite_master WHERE type='table'"
    )}


def _columns(connection: sqlite3.Connection, table: str) -> set[str]:
    return {row["name"] for row in connection.execute(f"PRAGMA table_info({table})")}


def _digest_rows(*tables: tuple[str, list[sqlite3.Row]]) -> str:
    """Fingerprint table contents, not just row counts, for cross-store consistency."""
    digest = hashlib.sha256()
    for table, rows in tables:
        digest.update(table.encode("utf-8"))
        digest.update(b"\\0")
        for row in rows:
            encoded = json.dumps(
                tuple(row), ensure_ascii=False, separators=(",", ":"), default=str,
            ).encode("utf-8")
            digest.update(encoded)
            digest.update(b"\\n")
    return digest.hexdigest()


def _fail(reason: str, issues: list[dict[str, str]]) -> dict[str, object]:
    return {
        "ok": False, "read_only": True, "automatic_resume": False,
        "automatic_provider_retry": False, "reason": reason,
        "issues": issues[:100], "items": [], "truncated": len(issues) > 100,
    }


def inspect_task_resume_state(
    queue_db: str | Path, run_db: str | Path, provider_db: str | Path,
    *, invocation_db: str | Path | None = None,
    now: datetime | None = None, max_rows: int = 20_000,
    max_items: int = 500,
) -> dict[str, object]:
    """Cross-check durable task, artifact, and provider histories without mutation."""
    moment = now or datetime.now(timezone.utc)
    if not isinstance(moment, datetime) or moment.tzinfo is None:
        raise ValueError("now must be a timezone-aware datetime")
    moment = moment.astimezone(timezone.utc)
    if isinstance(max_rows, bool) or not isinstance(max_rows, int) or not 1 <= max_rows <= _MAX_ROWS:
        raise ValueError("max_rows must be between 1 and 100000")
    if isinstance(max_items, bool) or not isinstance(max_items, int) or not 1 <= max_items <= _MAX_ITEMS:
        raise ValueError("max_items must be between 1 and 1000")

    connections: list[sqlite3.Connection] = []
    try:
        queue = _open_readonly(queue_db)
        connections.append(queue)
        runs = _open_readonly(run_db)
        connections.append(runs)
        provider = _open_readonly(provider_db)
        connections.append(provider)
        invocation = _open_readonly(invocation_db) if invocation_db is not None else None
        if invocation is not None:
            connections.append(invocation)

        required_stores = [
            ("queue", queue, _QUEUE_TABLES),
            ("run_store", runs, _RUN_TABLES),
            ("provider_ledger", provider, _PROVIDER_TABLES),
        ]
        if invocation is not None:
            required_stores.append(("provider_invocation", invocation, {
                "provider_invocation_dispatches", "provider_invocation_events",
            }))
        for label, connection, required in required_stores:
            if not required.issubset(_tables(connection)):
                return _fail("missing_required_tables", [{
                    "code": "missing_tables",
                    "detail": f"{label}:{','.join(sorted(required - _tables(connection)))}",
                }])

        run_schema_version = int(runs.execute("PRAGMA user_version").fetchone()[0])
        required_columns = {
            "queue": {
                "queued_tasks": {"task_id", "status", "worker_id", "lease_until", "attempts",
                                 "lease_generation", "next_attempt_at"},
                "queue_events": {"event_id", "task_id", "event_type", "actor_id",
                                 "occurred_at", "new_status", "attempt", "lease_generation"},
            },
            "run_store": {
                "task_runs": {"task_id", "workflow_json", "assignments_json"},
                "artifacts": {"artifact_id", "task_id", "role", "kind", "phase"},
            },
            "provider_ledger": {
                "provider_request_events": {"event_id", "attempt_id", "occurred_at", "task_id", "phase",
                                            "provider_id", "model_id", "role", "event_type"},
                "provider_request_reconciliations": {"attempt_id", "reconciled_at", "resolution"},
            },
        }
        if "task_run_execution_identity" in _tables(runs):
            required_columns["run_store"]["task_run_execution_identity"] = {
                "task_id", "execution_id", "created_at", "identity_version",
            }
        if run_schema_version >= 4:
            required_columns["run_store"]["artifacts"].update({
                "execution_id", "request_revision", "attempt_id", "provider_id", "model_id",
            })
        if invocation is not None:
            required_columns["provider_invocation"] = {
                "provider_invocation_dispatches": {
                    "attempt_id", "task_id", "worker_id", "lease_generation", "execution_id",
                    "request_revision", "phase", "provider_id", "model_id", "role",
                    "request_digest", "created_at",
                },
                "provider_invocation_events": {
                    "event_id", "attempt_id", "occurred_at", "event_type",
                },
            }
        integrity_stores = [("queue", queue), ("run_store", runs), ("provider_ledger", provider)]
        if invocation is not None:
            integrity_stores.append(("provider_invocation", invocation))
        for label, connection in integrity_stores:
            integrity = [str(row[0]) for row in connection.execute("PRAGMA integrity_check")]
            if integrity != ["ok"]:
                return _fail("sqlite_integrity_failed", [{
                    "code": "integrity_check", "detail": label,
                }])
            foreign_key_violations = connection.execute("PRAGMA foreign_key_check").fetchall()
            if foreign_key_violations:
                return _fail("sqlite_foreign_key_failed", [{
                    "code": "foreign_key_check",
                    "detail": f"{label}:{len(foreign_key_violations)}",
                }])
            for table, expected in required_columns[label].items():
                missing = expected - _columns(connection, table)
                if missing:
                    return _fail("schema_validation_failed", [{
                        "code": "missing_columns", "detail": f"{label}.{table}:{','.join(sorted(missing))}",
                    }])

        snapshots: dict[str, tuple[int, int, int, str]] = {}
        datasets = {}
        snapshot_stores = [
            ("queue", queue, "queued_tasks", "queue_events"),
            ("run_store", runs, "task_runs", "artifacts"),
            ("provider_ledger", provider, "provider_request_events", "provider_request_reconciliations"),
        ]
        if invocation is not None:
            snapshot_stores.append((
                "provider_invocation", invocation,
                "provider_invocation_dispatches", "provider_invocation_events",
            ))
        for label, connection, table_a, table_b in snapshot_stores:
            count_a = int(connection.execute(f"SELECT COUNT(*) FROM {table_a}").fetchone()[0])
            count_b = int(connection.execute(f"SELECT COUNT(*) FROM {table_b}").fetchone()[0])
            if count_a + count_b > max_rows:
                return _fail("row_limit_exceeded", [{
                    "code": "row_limit_exceeded", "detail": f"{label}:{count_a}+{count_b}>{max_rows}",
                }])
            rows_a = connection.execute(f"SELECT * FROM {table_a} ORDER BY rowid").fetchall()
            rows_b = connection.execute(f"SELECT * FROM {table_b} ORDER BY rowid").fetchall()
            max_a = max((int(row[0]) for row in rows_a), default=0) if table_a not in (
                "queued_tasks", "task_runs", "provider_invocation_dispatches"
            ) else 0
            max_b = max((int(row[0]) for row in rows_b), default=0) if table_b not in (
                "artifacts", "provider_request_reconciliations"
            ) else 0
            digest_tables = [(table_a, rows_a), (table_b, rows_b)]
            if label == "run_store" and "task_run_execution_identity" in _tables(connection):
                identity_snapshot = connection.execute(
                    "SELECT task_id, execution_id, created_at, identity_version "
                    "FROM task_run_execution_identity ORDER BY task_id"
                ).fetchall()
                digest_tables.append(("task_run_execution_identity", identity_snapshot))
            snapshots[label] = (
                count_a, count_b, max_a + max_b,
                _digest_rows(*digest_tables),
            )
            datasets[label] = (rows_a, rows_b)

        task_rows, queue_events = datasets["queue"]
        run_rows, artifact_rows = datasets["run_store"]
        provider_events, reconciliations = datasets["provider_ledger"]
        identity_rows = []
        identity_table_present = "task_run_execution_identity" in _tables(runs)
        if run_schema_version >= 3 and not identity_table_present:
            return _fail("execution_identity_schema_missing", [{
                "code": "missing_execution_identity_table", "detail": "run_store",
            }])
        if identity_table_present:
            identity_rows = runs.execute(
                "SELECT task_id, execution_id, created_at, identity_version "
                "FROM task_run_execution_identity ORDER BY task_id"
            ).fetchall()
        invocation_dispatches = []
        invocation_events = []
        if invocation is not None:
            invocation_dispatches = invocation.execute(
                "SELECT * FROM provider_invocation_dispatches ORDER BY attempt_id"
            ).fetchall()
            invocation_events = invocation.execute(
                "SELECT * FROM provider_invocation_events ORDER BY event_id"
            ).fetchall()

        issues: list[dict[str, str]] = []
        tasks: dict[str, sqlite3.Row] = {}
        for row in task_rows:
            task_id = row["task_id"]
            if not isinstance(task_id, str) or not task_id or len(task_id) > 64 or task_id in tasks:
                issues.append({"code": "invalid_or_duplicate_task", "detail": str(task_id)[:80]})
                continue
            if row["status"] not in ("pending", "claimed", "completed", "blocked"):
                issues.append({"code": "invalid_queue_status", "detail": task_id})
            if isinstance(row["attempts"], bool) or not isinstance(row["attempts"], int) or row["attempts"] < 0:
                issues.append({"code": "invalid_attempt_count", "detail": task_id})
            if isinstance(row["lease_generation"], bool) or not isinstance(row["lease_generation"], int) or row["lease_generation"] < 0:
                issues.append({"code": "invalid_lease_generation", "detail": task_id})
            try:
                if row["status"] == "claimed":
                    expiry = datetime.fromisoformat(row["lease_until"])
                    if expiry.tzinfo is None or not isinstance(row["worker_id"], str) or not row["worker_id"]:
                        raise ValueError
                elif row["worker_id"] is not None or row["lease_until"] is not None:
                    raise ValueError
                if row["next_attempt_at"] is not None:
                    due = datetime.fromisoformat(row["next_attempt_at"])
                    if row["status"] != "pending" or due.tzinfo is None:
                        raise ValueError
            except (TypeError, ValueError):
                issues.append({"code": "invalid_lease_or_retry_schedule", "detail": task_id})
            tasks[task_id] = row

        queue_claims_by_task: dict[str, list[sqlite3.Row]] = {}
        for event in queue_events:
            if event["task_id"] not in tasks:
                issues.append({"code": "orphan_queue_event", "detail": str(event["event_id"])})
                continue
            if event["event_type"] in ("claimed", "reclaimed"):
                try:
                    occurred = datetime.fromisoformat(event["occurred_at"])
                    if (occurred.tzinfo is None or not isinstance(event["actor_id"], str)
                            or not event["actor_id"].strip()
                            or not isinstance(event["lease_generation"], int)
                            or isinstance(event["lease_generation"], bool)
                            or event["lease_generation"] <= 0
                            or event["new_status"] != "claimed"):
                        raise ValueError
                    queue_claims_by_task.setdefault(event["task_id"], []).append(event)
                except (TypeError, ValueError):
                    issues.append({"code": "invalid_queue_claim_event", "detail": str(event["event_id"])[:80]})
        runs_by_task = {}
        for row in run_rows:
            task_id = row["task_id"]
            if task_id in runs_by_task or task_id not in tasks:
                issues.append({"code": "orphan_or_duplicate_run", "detail": str(task_id)[:80]})
            runs_by_task[task_id] = row

        identities_by_task: dict[str, str] = {}
        seen_execution_ids: set[str] = set()
        for row in identity_rows:
            task_id, execution_id = row["task_id"], row["execution_id"]
            if (not isinstance(task_id, str) or task_id not in runs_by_task
                    or task_id in identities_by_task):
                issues.append({"code": "orphan_or_duplicate_execution_identity", "detail": str(task_id)[:80]})
                continue
            if (not isinstance(execution_id, str) or not execution_id.strip()
                    or execution_id in seen_execution_ids
                    or row["identity_version"] != 1
                    or not isinstance(row["created_at"], str) or not row["created_at"].strip()):
                issues.append({"code": "invalid_or_duplicate_execution_identity", "detail": task_id[:80]})
                continue
            identities_by_task[task_id] = execution_id
            seen_execution_ids.add(execution_id)

        artifacts_by_task: dict[str, list[sqlite3.Row]] = {}
        artifact_keys = set()
        for row in artifact_rows:
            task_id = row["task_id"]
            key = (task_id, row["role"], row["kind"])
            if task_id not in tasks:
                issues.append({"code": "orphan_artifact_task", "detail": str(row["artifact_id"])[:80]})
            if task_id not in runs_by_task:
                issues.append({"code": "orphan_artifact_run", "detail": str(row["artifact_id"])[:80]})
            if key in artifact_keys:
                issues.append({"code": "duplicate_artifact_identity", "detail": str(row["artifact_id"])[:80]})
            artifact_keys.add(key)
            artifacts_by_task.setdefault(task_id, []).append(row)

        reconciliation_by_attempt = {}
        for row in reconciliations:
            if row["attempt_id"] in reconciliation_by_attempt or row["resolution"] not in (
                "confirmed_received", "confirmed_not_received", "indeterminate"
            ):
                issues.append({"code": "invalid_provider_reconciliation", "detail": str(row["attempt_id"])[:80]})
            reconciliation_by_attempt[row["attempt_id"]] = row

        attempts: dict[str, dict[str, object]] = {}
        for event in provider_events:
            attempt_id = event["attempt_id"]
            if not isinstance(attempt_id, str) or not attempt_id:
                issues.append({"code": "invalid_provider_attempt_id", "detail": "empty"})
                continue
            item = attempts.setdefault(attempt_id, {
                "task_id": event["task_id"], "phase": event["phase"], "role": event["role"],
                "provider_id": event["provider_id"], "model_id": event["model_id"],
                "execution_id": event["execution_id"] if "execution_id" in event.keys() else None,
                "request_revision": event["request_revision"] if "request_revision" in event.keys() else None,
                "events": [], "event_types": [], "last_event_at": None,
            })
            try:
                event_time = datetime.fromisoformat(event["occurred_at"])
                if event_time.tzinfo is None:
                    raise ValueError
                event_time = event_time.astimezone(timezone.utc)
                if item["last_event_at"] is not None and event_time < item["last_event_at"]:
                    raise ValueError
                item["last_event_at"] = event_time
            except (TypeError, ValueError):
                issues.append({"code": "invalid_provider_event_timeline", "detail": attempt_id[:80]})
            if (
                item["task_id"], item["phase"], item["role"],
                item["provider_id"], item["model_id"],
                item["execution_id"], item["request_revision"],
            ) != (
                event["task_id"], event["phase"], event["role"],
                event["provider_id"], event["model_id"],
                event["execution_id"], event["request_revision"],
            ):
                issues.append({"code": "provider_attempt_context_changed", "detail": attempt_id[:80]})
            item["events"].append(event)
            item["event_types"].append(event["event_type"])
        attempts_by_task_phase: dict[tuple[str, str], list[dict[str, object]]] = {}
        for attempt_id, item in attempts.items():
            types = item["event_types"]
            if not types or types[0] != "started" or len(types) > 2 or any(
                value not in ("started", "response_received", "transport_error_unknown", "provider_rejected")
                for value in types
            ) or (len(types) == 2 and types[1] == "started"):
                issues.append({"code": "invalid_provider_event_sequence", "detail": attempt_id[:80]})
            if item["task_id"] is None and item["phase"] is None:
                if not any(value in types for value in ("response_received", "provider_rejected")) and (
                    "transport_error_unknown" in types
                    or attempt_id not in reconciliation_by_attempt
                    or reconciliation_by_attempt[attempt_id]["resolution"] != "confirmed_not_received"
                ):
                    issues.append({
                        "code": "unscoped_unresolved_provider_attempt",
                        "detail": attempt_id[:80],
                    })
                continue
            if not isinstance(item["task_id"], str) or not isinstance(item["phase"], str):
                issues.append({"code": "partial_provider_context", "detail": attempt_id[:80]})
                continue
            if item["task_id"] not in tasks:
                issues.append({"code": "orphan_provider_attempt", "detail": attempt_id[:80]})
            attempts_by_task_phase.setdefault((item["task_id"], item["phase"]), []).append({
                "attempt_id": attempt_id, "event_types": types,
                "role": item["role"], "phase": item["phase"],
                "execution_id": item["execution_id"],
                "request_revision": item["request_revision"],
                "resolution": reconciliation_by_attempt.get(attempt_id)["resolution"]
                    if attempt_id in reconciliation_by_attempt else None,
            })

        for attempt_id, reconciliation in reconciliation_by_attempt.items():
            attempt = attempts.get(attempt_id)
            if attempt is None:
                issues.append({
                    "code": "orphan_provider_reconciliation",
                    "detail": str(attempt_id)[:80],
                })
                continue
            try:
                reconciled_at = datetime.fromisoformat(reconciliation["reconciled_at"])
                if reconciled_at.tzinfo is None:
                    raise ValueError
                last_event_at = datetime.fromisoformat(attempt["events"][-1]["occurred_at"])
                if last_event_at.tzinfo is None:
                    raise ValueError
                if reconciled_at.astimezone(timezone.utc) < last_event_at.astimezone(timezone.utc):
                    raise ValueError
            except (IndexError, TypeError, ValueError):
                issues.append({
                    "code": "invalid_provider_reconciliation_timeline",
                    "detail": str(attempt_id)[:80],
                })
            if (
                reconciliation["resolution"] == "confirmed_not_received"
                and any(
                    event_type in ("response_received", "provider_rejected")
                    for event_type in attempt["event_types"]
                )
            ):
                issues.append({
                    "code": "contradictory_provider_reconciliation",
                    "detail": str(attempt_id)[:80],
                })

        if invocation is not None:
            provider_attempts: dict[str, tuple[str | None, str | None, str | None]] = {}
            provider_event_types_by_attempt: dict[str, list[str]] = {}
            for event in provider_events:
                provider_attempts[event["attempt_id"]] = (
                    event["task_id"], event["phase"], event["role"],
                    event["provider_id"], event["model_id"],
                )
                provider_event_types_by_attempt.setdefault(event["attempt_id"], []).append(
                    event["event_type"]
                )
            invocation_events_by_attempt: dict[str, list[sqlite3.Row]] = {}
            for event in invocation_events:
                invocation_events_by_attempt.setdefault(event["attempt_id"], []).append(event)
            seen_invocation_attempts: set[str] = set()
            for dispatch in invocation_dispatches:
                attempt_id = dispatch["attempt_id"]
                task_id = dispatch["task_id"]
                if attempt_id in seen_invocation_attempts or task_id not in tasks:
                    issues.append({"code": "orphan_or_duplicate_invocation_dispatch", "detail": str(attempt_id)[:80]})
                    continue
                seen_invocation_attempts.add(attempt_id)
                expected_execution = identities_by_task.get(task_id)
                if expected_execution is None or dispatch["execution_id"] != expected_execution:
                    issues.append({"code": "provider_execution_identity_mismatch", "detail": str(attempt_id)[:80]})
                if provider_attempts.get(attempt_id) != (
                    task_id, dispatch["phase"], dispatch["role"],
                    dispatch["provider_id"], dispatch["model_id"],
                ):
                    issues.append({"code": "provider_attempt_dispatch_mismatch", "detail": str(attempt_id)[:80]})
                dispatch_time = None
                try:
                    dispatch_time = datetime.fromisoformat(dispatch["created_at"])
                    if dispatch_time.tzinfo is None:
                        raise ValueError
                    dispatch_time = dispatch_time.astimezone(timezone.utc)
                    matching_claim = any(
                        claim["actor_id"] == dispatch["worker_id"]
                        and claim["lease_generation"] == dispatch["lease_generation"]
                        and datetime.fromisoformat(claim["occurred_at"]) <= dispatch_time
                        for claim in queue_claims_by_task.get(task_id, ())
                    )
                    if not matching_claim:
                        issues.append({
                            "code": "provider_dispatch_lease_mismatch",
                            "detail": str(attempt_id)[:80],
                        })
                except (TypeError, ValueError):
                    issues.append({
                        "code": "invalid_provider_dispatch_lease_identity",
                        "detail": str(attempt_id)[:80],
                    })
                lifecycle_rows = invocation_events_by_attempt.get(attempt_id, [])
                lifecycle = [event["event_type"] for event in lifecycle_rows]
                if dispatch_time is not None:
                    try:
                        previous_time = dispatch_time
                        for event in lifecycle_rows:
                            event_time = datetime.fromisoformat(event["occurred_at"])
                            if event_time.tzinfo is None:
                                raise ValueError
                            event_time = event_time.astimezone(timezone.utc)
                            if event_time < previous_time:
                                raise ValueError
                            previous_time = event_time
                    except (TypeError, ValueError):
                        issues.append({
                            "code": "invalid_invocation_event_timeline",
                            "detail": str(attempt_id)[:80],
                        })
                terminal_events = {
                    "response_received", "provider_rejected", "transport_error_unknown",
                    "cancelled_unknown", "child_exit_unknown",
                }
                unstarted_terminal_events = {
                    "transport_error_unknown", "cancelled_unknown", "child_exit_unknown",
                }
                valid_lifecycle = (
                    lifecycle in (
                        ["dispatch_committed"],
                        ["dispatch_committed", "child_started"],
                    )
                    or (
                        len(lifecycle) == 2
                        and lifecycle[0] == "dispatch_committed"
                        and lifecycle[1] in unstarted_terminal_events
                    )
                    or (
                        len(lifecycle) == 3
                        and lifecycle[0] == "dispatch_committed"
                        and lifecycle[1] == "child_started"
                        and lifecycle[2] in terminal_events
                    )
                )
                if not valid_lifecycle:
                    issues.append({"code": "invalid_invocation_event_sequence", "detail": str(attempt_id)[:80]})

                provider_types = provider_event_types_by_attempt.get(attempt_id, [])
                provider_terminal = provider_types[-1] if len(provider_types) == 2 else None
                invocation_terminal = lifecycle[-1] if lifecycle and lifecycle[-1] in terminal_events else None
                expected_provider_terminal = {
                    "response_received": "response_received",
                    "provider_rejected": "provider_rejected",
                    "transport_error_unknown": "transport_error_unknown",
                    "cancelled_unknown": "transport_error_unknown",
                    "child_exit_unknown": "transport_error_unknown",
                }.get(invocation_terminal)
                terminal_mismatch = (
                    expected_provider_terminal is not None
                    and provider_terminal != expected_provider_terminal
                ) or (
                    invocation_terminal is None
                    and provider_terminal in ("response_received", "provider_rejected")
                )
                if terminal_mismatch:
                    issues.append({
                        "code": "provider_invocation_terminal_mismatch",
                        "detail": str(attempt_id)[:80],
                    })
                reconciliation = reconciliation_by_attempt.get(attempt_id)
                if (
                    reconciliation is not None
                    and reconciliation["resolution"] == "confirmed_not_received"
                    and invocation_terminal in ("response_received", "provider_rejected")
                ):
                    issues.append({
                        "code": "contradictory_provider_reconciliation",
                        "detail": str(attempt_id)[:80],
                    })
            for attempt_id in invocation_events_by_attempt:
                if attempt_id not in seen_invocation_attempts:
                    issues.append({"code": "orphan_invocation_event", "detail": str(attempt_id)[:80]})

        # In schema v4, a generated artifact carries the identity of the provider
        # request that produced it. Cross-check that link against durable request
        # telemetry and, when present, the isolated invocation journal.
        if run_schema_version >= 4:
            dispatch_by_attempt = {row["attempt_id"]: row for row in invocation_dispatches}
            for artifact in artifact_rows:
                artifact_id = str(artifact["artifact_id"])[:80]
                fields = (
                    artifact["execution_id"], artifact["request_revision"],
                    artifact["provider_id"], artifact["model_id"],
                )
                if all(value is None for value in fields) and artifact["attempt_id"] is None:
                    # Historical v3 artifacts intentionally remain unprovenanced.
                    continue
                if any(not isinstance(value, str) or not value.strip() for value in fields):
                    issues.append({
                        "code": "incomplete_artifact_provider_provenance",
                        "detail": artifact_id,
                    })
                    continue
                if (len(artifact["request_revision"]) != 64
                        or any(ch not in "0123456789abcdef" for ch in artifact["request_revision"])):
                    issues.append({
                        "code": "invalid_artifact_request_revision",
                        "detail": artifact_id,
                    })
                    continue
                if artifact["execution_id"] != identities_by_task.get(artifact["task_id"]):
                    issues.append({
                        "code": "artifact_execution_identity_mismatch",
                        "detail": artifact_id,
                    })
                attempt_id = artifact["attempt_id"]
                if attempt_id is None:
                    continue
                attempt = attempts.get(attempt_id)
                if attempt is None:
                    issues.append({
                        "code": "artifact_provider_attempt_missing",
                        "detail": artifact_id,
                    })
                    continue
                expected_context = (
                    artifact["task_id"], artifact["phase"], artifact["role"],
                    artifact["provider_id"], artifact["model_id"],
                )
                actual_context = (
                    attempt["task_id"], attempt["phase"], attempt["role"],
                    attempt["provider_id"], attempt["model_id"],
                )
                if expected_context != actual_context:
                    issues.append({
                        "code": "artifact_provider_attempt_context_mismatch",
                        "detail": artifact_id,
                    })
                if (
                    attempt["execution_id"] is not None
                    and attempt["execution_id"] != artifact["execution_id"]
                ) or (
                    attempt["request_revision"] is not None
                    and attempt["request_revision"] != artifact["request_revision"]
                ):
                    issues.append({
                        "code": "artifact_provider_attempt_lineage_mismatch",
                        "detail": artifact_id,
                    })
                if "response_received" not in attempt["event_types"]:
                    issues.append({
                        "code": "artifact_provider_attempt_without_receipt",
                        "detail": artifact_id,
                    })
                dispatch = dispatch_by_attempt.get(attempt_id)
                if dispatch is not None and (
                    dispatch["execution_id"] != artifact["execution_id"]
                    or dispatch["request_revision"] != artifact["request_revision"]
                    or dispatch["phase"] != artifact["phase"]
                    or dispatch["role"] != artifact["role"]
                    or dispatch["provider_id"] != artifact["provider_id"]
                    or dispatch["model_id"] != artifact["model_id"]
                ):
                    issues.append({
                        "code": "artifact_invocation_provenance_mismatch",
                        "detail": artifact_id,
                    })

        if issues:
            return _fail("cross_store_validation_failed", issues)

        items = []
        for task_id in sorted(tasks)[:max_items]:
            task = tasks[task_id]
            status = task["status"]
            stored_run = runs_by_task.get(task_id)
            artifacts = artifacts_by_task.get(task_id, [])
            artifact_roles = sorted({row["role"] for row in artifacts})
            phase_attempts = []
            if stored_run is not None:
                try:
                    assignments = json.loads(stored_run["assignments_json"])
                    workflow = json.loads(stored_run["workflow_json"])
                    current_phase = workflow["phase"]
                    if not isinstance(assignments, list) or not isinstance(current_phase, str):
                        raise ValueError
                except (TypeError, ValueError, KeyError, json.JSONDecodeError):
                    return _fail("run_state_invalid", [{"code": "invalid_run_json", "detail": task_id}])
                phase_attempts = attempts_by_task_phase.get((task_id, current_phase), [])
            else:
                phase_attempts = [
                    attempt for (candidate, _), values in attempts_by_task_phase.items()
                    if candidate == task_id for attempt in values
                ]

            artifact_identities = {(row["role"], row["phase"]) for row in artifacts}
            unresolved = [
                attempt for attempt in phase_attempts
                if attempt["resolution"] != "confirmed_not_received"
                and not any(value in attempt["event_types"] for value in ("response_received", "provider_rejected"))
            ]
            response_without_artifact = [
                attempt for attempt in phase_attempts
                if "response_received" in attempt["event_types"]
                and (attempt["role"], attempt["phase"]) not in artifact_identities
            ]
            unknown_transport = [
                attempt for attempt in phase_attempts
                if "transport_error_unknown" in attempt["event_types"]
                and attempt["resolution"] != "confirmed_not_received"
            ]
            if unresolved or unknown_transport:
                provider_safety, provider_reason = "manual_reconciliation_required", "provider_outcome_unknown"
            elif response_without_artifact:
                provider_safety, provider_reason = "manual_reconciliation_required", "provider_response_without_artifact"
            elif artifacts:
                provider_safety, provider_reason = "reuse_saved_artifacts", "saved_artifacts_available"
            else:
                provider_safety, provider_reason = "no_prior_provider_request", "no_unresolved_provider_attempt"

            if status in ("completed", "blocked"):
                classification, recommendation = "terminal", "no_resume"
            elif status == "claimed":
                expiry = datetime.fromisoformat(task["lease_until"]).astimezone(timezone.utc)
                if expiry > moment:
                    classification, recommendation = "active_lease", "wait_for_lease_or_operator_review"
                else:
                    classification, recommendation = "expired_lease", "operator_may_reclaim_with_fencing"
            elif task["next_attempt_at"] is not None and datetime.fromisoformat(
                task["next_attempt_at"]
            ).astimezone(timezone.utc) > moment:
                classification, recommendation = "scheduled_wait", "wait_until_retry_due"
            elif provider_safety == "manual_reconciliation_required":
                if provider_reason == "provider_response_without_artifact":
                    classification, recommendation = "provider_response_without_artifact", "manual_reconcile_do_not_reissue"
                else:
                    classification, recommendation = "provider_outcome_unknown", "manual_provider_reconciliation_no_reissue"
            elif artifacts:
                classification, recommendation = "saved_artifacts_available", "reuse_immutable_artifacts_before_generation"
            else:
                classification, recommendation = "ready_for_normal_dispatch", "dispatch_through_existing_approval_and_budget_gates"

            items.append({
                "task_id": task_id, "queue_status": status,
                "attempts": task["attempts"], "lease_generation": task["lease_generation"],
                "current_phase": current_phase if stored_run is not None else None,
                "artifact_count": len(artifacts), "artifact_roles": artifact_roles,
                "provider_attempt_count": len(phase_attempts),
                "provider_safety": provider_safety, "provider_reason": provider_reason,
                "classification": classification, "recommendation": recommendation,
            })

        # Ensure none of the three stores changed while the independent snapshots were read.
        recheck_stores = [
            ("queue", queue_db, ("queued_tasks", "queue_events")),
            ("run_store", run_db, ("task_runs", "artifacts")),
            ("provider_ledger", provider_db, ("provider_request_events", "provider_request_reconciliations")),
        ]
        if invocation_db is not None:
            recheck_stores.append(("provider_invocation", invocation_db, (
                "provider_invocation_dispatches", "provider_invocation_events",
            )))
        for label, path, tables in recheck_stores:
            check = _open_readonly(path)
            try:
                table_a, table_b = tables
                current_a = check.execute(f"SELECT * FROM {table_a} ORDER BY rowid").fetchall()
                current_b = check.execute(f"SELECT * FROM {table_b} ORDER BY rowid").fetchall()
                digest_tables = [(table_a, current_a), (table_b, current_b)]
                if label == "run_store" and identity_table_present:
                    identity_check = check.execute(
                        "SELECT task_id, execution_id, created_at, identity_version "
                        "FROM task_run_execution_identity ORDER BY task_id"
                    ).fetchall()
                    digest_tables.append(("task_run_execution_identity", identity_check))
                current = (
                    len(current_a), len(current_b),
                    _digest_rows(*digest_tables),
                )
                if current != (snapshots[label][0], snapshots[label][1], snapshots[label][3]):
                    return _fail("store_changed_during_inspection", [{
                        "code": "concurrent_change", "detail": label,
                    }])
            finally:
                check.close()

        counts = {}
        for item in items:
            key = item["classification"]
            counts[key] = counts.get(key, 0) + 1
        return {
            "ok": True, "read_only": True, "automatic_resume": False,
            "automatic_provider_retry": False, "reason": "inspection_only",
            "task_count": len(tasks), "returned_count": len(items),
            "counts": counts, "items": items, "truncated": len(tasks) > max_items,
            "safety": {
                "provider_prompts_persisted": False,
                "provider_responses_exposed": False,
                "ambiguous_provider_calls_reissued": False,
                "queue_leases_claimed": False,
                "artifacts_modified": False,
            },
        }
    except (sqlite3.Error, OSError) as exc:
        return _fail("store_read_failed", [{
            "code": "read_error", "detail": type(exc).__name__,
        }])
    finally:
        for connection in reversed(connections):
            try:
                if connection.in_transaction:
                    connection.rollback()
                connection.close()
            except sqlite3.Error:
                pass
