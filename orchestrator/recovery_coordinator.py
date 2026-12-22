"""Read-only crash recovery coordinator for the Docker recovery journal.

It classifies persisted executions after a process restart. It never claims
leases, resumes work, or invokes Docker; every suggested next step is advisory.
"""
from __future__ import annotations

from pathlib import Path
import sqlite3
from urllib.parse import quote

from orchestrator.recovery_journal_verifier import verify_recovery_journal


def inspect_recovery_state(
    db_path: str | Path, *, now_epoch: int, max_items: int = 500,
) -> dict[str, object]:
    """Return bounded, read-only recovery recommendations after journal verification."""
    if isinstance(now_epoch, bool) or not isinstance(now_epoch, int) or now_epoch < 0:
        raise ValueError("now_epoch must be a non-negative integer.")
    if isinstance(max_items, bool) or not isinstance(max_items, int) or not 1 <= max_items <= 1000:
        raise ValueError("max_items must be between 1 and 1000.")

    verification = verify_recovery_journal(db_path, max_rows=10_000)
    if not verification["ok"]:
        return {
            "ok": False, "read_only": True, "automatic_resume": False,
            "reason": "journal_integrity_failed", "verification": verification,
            "items": [], "truncated": False,
        }

    path = Path(db_path).expanduser().resolve()
    uri = f"file:{quote(str(path), safe='/')}?mode=ro"
    connection = sqlite3.connect(uri, uri=True, timeout=5)
    connection.row_factory = sqlite3.Row
    try:
        connection.execute("PRAGMA query_only=ON")
        connection.execute("BEGIN")
        rows = connection.execute(
            """SELECT execution_id, container_id, status, worker_id,
                      lease_until, generation, updated_at
               FROM docker_recovery_executions
               ORDER BY execution_id LIMIT ?""",
            (max_items + 1,),
        ).fetchall()
        truncated = len(rows) > max_items
        items = []
        for row in rows[:max_items]:
            status = row["status"]
            lease_until = row["lease_until"]
            if status in ("completed", "blocked"):
                classification = "terminal"
                recommendation = "no_resume"
                detail = "Execution is terminal; preserve its audit history."
            elif status == "reserved" and isinstance(lease_until, int) and lease_until > now_epoch:
                classification = "active_lease"
                recommendation = "wait_for_lease_or_operator_review"
                detail = "Lease has not expired; do not start a competing worker."
            elif status == "reserved" and isinstance(lease_until, int):
                classification = "expired_lease"
                recommendation = "operator_may_reclaim_with_fencing"
                detail = "Lease expired; a future claimant must use the journal claim API."
            else:
                classification = "invalid_state"
                recommendation = "manual_review"
                detail = "Unexpected persisted state; do not resume."
            items.append({
                "execution_id": row["execution_id"],
                "container_id": row["container_id"],
                "status": status,
                "worker_id": row["worker_id"],
                "lease_until": lease_until,
                "generation": row["generation"],
                "updated_at": row["updated_at"],
                "classification": classification,
                "recommendation": recommendation,
                "detail": detail,
            })
        connection.execute("COMMIT")
    except sqlite3.Error as exc:
        if connection.in_transaction:
            connection.execute("ROLLBACK")
        raise RuntimeError(
            f"Could not inspect recovery state: {type(exc).__name__}"
        ) from exc
    finally:
        connection.close()

    final_verification = verify_recovery_journal(db_path, max_rows=10_000)
    if not final_verification["ok"] or (
        final_verification["execution_count"] != verification["execution_count"]
        or final_verification["event_count"] != verification["event_count"]
        or final_verification.get("snapshot_digest") != verification.get("snapshot_digest")
    ):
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
        "returned_count": len(items), "counts": counts,
        "items": items, "truncated": truncated,
    }
