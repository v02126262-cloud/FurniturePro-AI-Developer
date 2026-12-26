"""Read-only recovery audit for durable task leases and token reservations.

This module reports work that may need operator attention. It never reclaims
leases, settles token reservations, or changes the inspected database.
"""
from __future__ import annotations

import argparse
from datetime import datetime, timezone
import json
from pathlib import Path
import sqlite3
import sys
from urllib.parse import quote


def _moment(value: datetime | None) -> datetime:
    result = value or datetime.now(timezone.utc)
    if not isinstance(result, datetime) or result.tzinfo is None:
        raise ValueError("Audit time must be timezone-aware.")
    return result.astimezone(timezone.utc)


def _tables(connection: sqlite3.Connection) -> set[str]:
    return {
        row["name"] for row in connection.execute(
            "SELECT name FROM sqlite_master WHERE type='table'"
        )
    }


def build_recovery_audit(db_path: str | Path, *, now: datetime | None = None) -> dict:
    """Inspect queue leases and token reservations using a strictly read-only DB."""
    if not isinstance(db_path, (str, Path)) or not str(db_path).strip():
        raise ValueError("An explicit non-empty database path is required.")
    path = Path(db_path).expanduser().resolve()
    if not path.is_file():
        raise FileNotFoundError("Recovery audit database does not exist.")
    moment = _moment(now)
    stamp = moment.isoformat()
    uri = f"file:{quote(str(path), safe='/')}?mode=ro"
    connection = sqlite3.connect(uri, uri=True, timeout=5)
    connection.row_factory = sqlite3.Row
    try:
        connection.execute("PRAGMA query_only=ON")
        tables = _tables(connection)
        report = {
            "generated_at": stamp,
            "database": path.name,
            "read_only": True,
            "queue": {"available": "queued_tasks" in tables},
            "token_reservations": {"available": "provider_token_reservations" in tables},
            "provider_requests": {"available": "provider_request_events" in tables},
            "actions_taken": [],
        }
        if "queued_tasks" in tables:
            rows = connection.execute(
                """SELECT task_id, status, worker_id, lease_until, attempts, updated_at
                   FROM queued_tasks ORDER BY created_at, task_id"""
            ).fetchall()
            expired = []
            for row in rows:
                if row["status"] != "claimed":
                    continue
                if not row["lease_until"]:
                    expired.append({
                        "task_id": row["task_id"], "worker_id": row["worker_id"],
                        "attempts": row["attempts"], "lease_until": None,
                        "lease_state": "missing_timestamp",
                    })
                    continue
                try:
                    lease = datetime.fromisoformat(row["lease_until"])
                except (TypeError, ValueError):
                    expired.append({
                        "task_id": row["task_id"], "worker_id": row["worker_id"],
                        "attempts": row["attempts"], "lease_until": row["lease_until"],
                        "lease_state": "invalid_timestamp",
                    })
                    continue
                if lease.tzinfo is None:
                    state = "invalid_timestamp"
                elif lease.astimezone(timezone.utc) <= moment:
                    state = "expired"
                else:
                    continue
                item = {
                    "task_id": row["task_id"], "worker_id": row["worker_id"],
                    "attempts": row["attempts"], "lease_until": row["lease_until"],
                    "lease_state": state,
                }
                if state == "expired":
                    item["expired_seconds"] = max(
                        0, int((moment - lease.astimezone(timezone.utc)).total_seconds())
                    )
                expired.append(item)
            report["queue"] = {
                "available": True,
                "task_counts": {
                    status: sum(1 for row in rows if row["status"] == status)
                    for status in ("pending", "claimed", "completed", "blocked")
                },
                "expired_or_invalid_leases": expired,
                "operator_note": "Expired leases can be reclaimed by the normal queue claim operation; this report does not reclaim them.",
            }
        if "provider_token_reservations" in tables:
            reservations = connection.execute(
                """SELECT reservation_id, provider_id, model_id, utc_date,
                          reserved_tokens, created_at
                   FROM provider_token_reservations
                   ORDER BY created_at, reservation_id"""
            ).fetchall()
            report["token_reservations"] = {
                "available": True,
                "open_count": len(reservations),
                "reserved_tokens": sum(int(row["reserved_tokens"]) for row in reservations),
                "items": [
                    {
                        "reservation_id": row["reservation_id"],
                        "provider_id": row["provider_id"],
                        "model_id": row["model_id"],
                        "utc_date": row["utc_date"],
                        "reserved_tokens": int(row["reserved_tokens"]),
                        "created_at": row["created_at"],
                    }
                    for row in reservations
                ],
                "operator_note": "Reservations are intentionally not released automatically. Verify provider-side usage before any manual reconciliation.",
            }
        if "provider_request_events" in tables:
            has_reconciliations = "provider_request_reconciliations" in tables
            if has_reconciliations:
                reconciliation_join = "LEFT JOIN provider_request_reconciliations r ON r.attempt_id=s.attempt_id"
                reconciliation_columns = (
                    "r.resolution, r.actor_id AS reconciled_by, "
                    "r.reconciled_at, r.evidence_ref"
                )
                unresolved_filter = "(r.resolution IS NULL OR r.resolution='indeterminate')"
                reconciled = connection.execute(
                    """SELECT s.attempt_id, s.occurred_at, s.provider_id, s.model_id, s.role,
                        r.reconciled_at, r.actor_id, r.resolution, r.evidence_ref
                    FROM provider_request_events s
                    JOIN provider_request_reconciliations r ON r.attempt_id=s.attempt_id
                    WHERE s.event_type='started' AND r.resolution!='indeterminate'
                    ORDER BY s.event_id"""
                ).fetchall()
            else:
                reconciliation_join = ""
                reconciliation_columns = (
                    "NULL AS resolution, NULL AS reconciled_by, "
                    "NULL AS reconciled_at, NULL AS evidence_ref"
                )
                unresolved_filter = "1=1"
                reconciled = []
            unresolved = connection.execute(
                f"""SELECT s.attempt_id, s.occurred_at, s.provider_id, s.model_id, s.role,
                    (SELECT t.event_type FROM provider_request_events t
                     WHERE t.attempt_id=s.attempt_id AND t.event_type!='started'
                     ORDER BY t.event_id DESC LIMIT 1) AS terminal_event_type,
                    {reconciliation_columns}
                FROM provider_request_events s
                {reconciliation_join}
                WHERE s.event_type='started'
                  AND {unresolved_filter}
                  AND NOT EXISTS (
                    SELECT 1 FROM provider_request_events t
                    WHERE t.attempt_id=s.attempt_id AND t.event_type='response_received'
                  )
                ORDER BY s.event_id"""
            ).fetchall()
            report["provider_requests"] = {
                "available": True,
                "reconciliation_available": has_reconciliations,
                "unresolved_count": len(unresolved),
                "items": [dict(row) for row in unresolved],
                "reconciled_count": len(reconciled),
                "reconciled_items": [dict(row) for row in reconciled],
                "operator_note": "Both a crashed start and transport_error_unknown may have reached the provider. Only an explicit operator attestation backed by provider-side evidence clears an item; this audit never retries or resolves requests.",
            }
        return report
    except sqlite3.Error as exc:
        raise RuntimeError(
            f"Could not inspect recovery database: {type(exc).__name__}"
        ) from exc
    finally:
        connection.close()


def recovery_audit_json(db_path: str | Path, *, now: datetime | None = None) -> str:
    return json.dumps(
        build_recovery_audit(db_path, now=now),
        ensure_ascii=False, sort_keys=True, indent=2,
    ) + "\n"


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Inspect expired task leases and unsettled token reservations (read-only)."
    )
    parser.add_argument("--db", required=True, help="Explicit SQLite database path")
    parser.add_argument(
        "--now", help="Optional timezone-aware ISO-8601 audit time (for deterministic checks)"
    )
    args = parser.parse_args(argv)
    try:
        now = datetime.fromisoformat(args.now) if args.now else None
        sys.stdout.write(recovery_audit_json(args.db, now=now))
    except (ValueError, FileNotFoundError, RuntimeError) as exc:
        print(f"recovery audit error: {exc}", file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
