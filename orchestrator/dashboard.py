"""Read-only operational dashboard for a shared SQLite database.

The report aggregates metadata only. It never opens writable connections, executes
queued work, changes approvals, or exposes task text, prompts, completions or secrets.
"""
from __future__ import annotations

import argparse
from datetime import datetime, timezone
import json
from pathlib import Path
import sqlite3
import sys
from typing import Any


def _tables(connection: sqlite3.Connection) -> set[str]:
    return {row[0] for row in connection.execute(
        "SELECT name FROM sqlite_master WHERE type='table'"
    )}


def _count(connection: sqlite3.Connection, table: str) -> int:
    return int(connection.execute(f'SELECT COUNT(*) FROM "{table}"').fetchone()[0])


def _columns(connection: sqlite3.Connection, table: str) -> set[str]:
    return {row[1] for row in connection.execute(f'PRAGMA table_info("{table}")')}


def _component(available: bool, **values: Any) -> dict[str, Any]:
    return {"available": available, **values}


def build_dashboard(db_path: str | Path) -> dict[str, Any]:
    """Build deterministic, content-free status data using SQLite read-only mode."""
    if not isinstance(db_path, (str, Path)) or not str(db_path).strip():
        raise ValueError("An explicit non-empty dashboard database path is required.")
    path = Path(db_path).expanduser().resolve()
    if not path.is_file():
        raise FileNotFoundError("Dashboard database does not exist.")
    uri = path.as_uri() + "?mode=ro"
    try:
        connection = sqlite3.connect(uri, uri=True, timeout=5)
        connection.row_factory = sqlite3.Row
        connection.execute("PRAGMA query_only = ON")
        try:
            tables = _tables(connection)
            report: dict[str, Any] = {"schema": 1}

            if "queued_tasks" in tables:
                rows = connection.execute(
                    "SELECT status, COUNT(*) AS n FROM queued_tasks GROUP BY status ORDER BY status"
                ).fetchall()
                counts = {row["status"]: int(row["n"]) for row in rows}
                for status in ("pending", "claimed", "completed", "blocked"):
                    counts.setdefault(status, 0)
                queue_data: dict[str, Any] = {
                    "status_counts": counts,
                    "total": sum(counts.values()),
                }
                if "queue_events" in tables:
                    queue_data["journal_events"] = _count(connection, "queue_events")
                else:
                    queue_data["journal_events"] = None
                report["queue"] = _component(True, **queue_data)
            else:
                report["queue"] = _component(False)

            if "task_runs" in tables:
                phases: dict[str, int] = {}
                for row in connection.execute("SELECT workflow_json FROM task_runs"):
                    try:
                        phase = json.loads(row["workflow_json"]).get("phase", "unknown")
                    except (TypeError, ValueError, AttributeError):
                        phase = "invalid"
                    phases[phase] = phases.get(phase, 0) + 1
                artifacts = _count(connection, "artifacts") if "artifacts" in tables else None
                report["runs"] = _component(
                    True, total=_count(connection, "task_runs"),
                    by_phase=dict(sorted(phases.items())), artifacts=artifacts,
                )
            else:
                report["runs"] = _component(False)

            if "provider_usage_events" in tables:
                cols = _columns(connection, "provider_usage_events")
                token_in = "input_tokens" in cols
                token_out = "output_tokens" in cols
                select = ["outcome", "COUNT(*) AS n"]
                if token_in:
                    select.append("SUM(input_tokens) AS input_tokens")
                if token_out:
                    select.append("SUM(output_tokens) AS output_tokens")
                rows = connection.execute(
                    f"SELECT {', '.join(select)} FROM provider_usage_events GROUP BY outcome ORDER BY outcome"
                ).fetchall()
                outcomes = {row["outcome"]: int(row["n"]) for row in rows}
                total = sum(outcomes.values())
                success = outcomes.get("success", 0)
                report["providers"] = _component(
                    True, attempts=total, outcomes=outcomes,
                    errors=outcomes.get("provider_error", 0) + outcomes.get("output_rejected", 0),
                    success_rate=(success / total if total else None),
                    input_tokens=(sum(row["input_tokens"] or 0 for row in rows) if token_in else None),
                    output_tokens=(sum(row["output_tokens"] or 0 for row in rows) if token_out else None),
                    exact_token_counts_available=token_in and token_out,
                )
            else:
                report["providers"] = _component(False)

            if "provider_daily_token_events" in tables and "provider_token_budget_limits" in tables:
                utc_day = datetime.now(timezone.utc).date().isoformat()
                rows = connection.execute(
                    "SELECT p.provider_id, p.model_id, p.daily_limit, "
                    "COALESCE(SUM(CASE WHEN e.metered = 0 THEN 1 ELSE 0 END), 0) AS unmetered, "
                    "COALESCE(SUM(e.input_tokens), 0) AS input_tokens, "
                    "COALESCE(SUM(e.output_tokens), 0) AS output_tokens, "
                    "COALESCE((SELECT SUM(r.reserved_tokens) FROM provider_token_reservations r "
                    "WHERE r.provider_id = p.provider_id AND r.model_id = p.model_id "
                    "AND r.utc_date = ?), 0) AS reserved_tokens "
                    "FROM provider_token_budget_limits p "
                    "JOIN (SELECT provider_id, model_id, MAX(limit_id) AS latest_id "
                    "FROM provider_token_budget_limits GROUP BY provider_id, model_id) latest "
                    "ON latest.latest_id = p.limit_id "
                    "LEFT JOIN provider_daily_token_events e ON e.provider_id = p.provider_id "
                    "AND e.model_id = p.model_id AND e.utc_date = ? "
                    "GROUP BY p.provider_id, p.model_id, p.daily_limit", (utc_day, utc_day)
                ).fetchall()
                limit_total = sum(int(row["daily_limit"]) for row in rows)
                used = sum(int(row["input_tokens"] or 0) + int(row["output_tokens"] or 0) for row in rows)
                unmetered = sum(int(row["unmetered"] or 0) for row in rows)
                reserved = sum(int(row["reserved_tokens"] or 0) for row in rows)
                report["daily_token_budget"] = _component(
                    True, utc_date=utc_day, configured_provider_models=len(rows),
                    configured_limit_tokens=limit_total, used_exact_tokens=used,
                    reserved_tokens=reserved,
                    remaining_tokens=(max(0, limit_total - used - reserved) if not unmetered else None),
                    unmetered_attempts=unmetered,
                    enforcement_state=("paused_unmetered_usage" if unmetered else "metered"),
                    note="Aggregate only. Active reservations are deducted; actual usage above an operator-declared per-request cap can still exceed the limit.",
                )
            else:
                report["daily_token_budget"] = _component(False)
            if "approval_events" in tables:
                rows = connection.execute(
                    """
                    SELECT approved, COUNT(*) AS n FROM (
                        SELECT a.approved
                        FROM approval_events a
                        JOIN (
                            SELECT task_id, stage, MAX(approval_id) AS latest_id
                            FROM approval_events GROUP BY task_id, stage
                        ) latest ON latest.latest_id = a.approval_id
                    ) GROUP BY approved ORDER BY approved
                    """
                ).fetchall()
                decisions = {("approved" if row["approved"] else "rejected"): int(row["n"]) for row in rows}
                report["approvals"] = _component(
                    True, latest_decisions=decisions,
                    total_latest_decisions=sum(decisions.values()),
                    pending_count=None,
                    pending_note="Not represented by the append-only decision ledger.",
                )
            else:
                report["approvals"] = _component(False)

            if "model_price_records" in tables:
                report["pricing"] = _component(
                    True, source_attributed_price_records=_count(connection, "model_price_records")
                )
            else:
                report["pricing"] = _component(False)

            if "benchmark_campaigns" in tables:
                report["benchmarks"] = _component(
                    True, campaigns=_count(connection, "benchmark_campaigns")
                )
            else:
                report["benchmarks"] = _component(False)

            return report
        finally:
            connection.close()
    except sqlite3.Error as exc:
        raise RuntimeError(f"Could not read dashboard database: {type(exc).__name__}") from exc


def dashboard_json(db_path: str | Path) -> str:
    return json.dumps(build_dashboard(db_path), ensure_ascii=False, sort_keys=True, indent=2) + "\n"


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Print a read-only AI engineering operations report.")
    parser.add_argument("--db", required=True, help="Explicit SQLite database path")
    args = parser.parse_args(argv)
    try:
        sys.stdout.write(dashboard_json(args.db))
    except (ValueError, FileNotFoundError, RuntimeError) as exc:
        print(f"dashboard error: {exc}", file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
