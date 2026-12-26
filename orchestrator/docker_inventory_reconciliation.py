"""Read-only Docker inventory to dry-run plan and durable journal adapter.

Every listed container is inspected by its canonical full ID. The daemon identity
is pinned before and after inventory collection. Any incomplete or inconsistent
response aborts the whole operation rather than silently omitting a container.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Mapping

from .docker_engine_probe import DockerEngineAPIProbe, DockerEngineProbeError
from .docker_orphan_reconciliation import (
    ContainerInventoryItem, DockerReconciliationPlan, plan_orphan_reconciliation,
)
from .execution_recovery_journal import SQLiteDockerRecoveryJournal
from .reconciliation_journal_sync import JournalSyncResult, journal_reconciliation_plan

@dataclass(frozen=True)
class DockerInventoryReconciliationResult:
    inventory: tuple[ContainerInventoryItem, ...]
    plan: DockerReconciliationPlan
    journal: JournalSyncResult

def _epoch(value: object, field: str, *, optional: bool = False) -> int | None:
    if optional and value in (None, "", "0001-01-01T00:00:00Z"):
        return None
    if not isinstance(value, str):
        raise DockerEngineProbeError(f"Docker inspect {field} timestamp is missing or invalid.")
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        if parsed.tzinfo is None:
            raise ValueError("timezone missing")
        result = int(parsed.timestamp())
    except (TypeError, ValueError, OverflowError) as exc:
        raise DockerEngineProbeError(f"Docker inspect {field} timestamp is invalid.") from exc
    if result < 0:
        raise DockerEngineProbeError(f"Docker inspect {field} timestamp is outside the supported range.")
    return result

def build_inventory_plan_and_journal(
    probe: DockerEngineAPIProbe,
    journal: SQLiteDockerRecoveryJournal,
    *,
    worker_id: str,
    expected_daemon_id: str,
    now_epoch: int,
    stale_after_seconds: int = 3600,
    max_inventory: int = 100,
) -> DockerInventoryReconciliationResult:
    """Collect, inspect, plan and journal one bounded inventory without mutation."""
    if not isinstance(probe, DockerEngineAPIProbe):
        raise DockerEngineProbeError("A trusted Docker Engine API probe is required.")
    if not isinstance(journal, SQLiteDockerRecoveryJournal):
        raise TypeError("A durable SQLite Docker recovery journal is required.")
    before = probe.daemon_info()
    daemon_id = before.get("ID") if isinstance(before, Mapping) else None
    if not isinstance(daemon_id, str) or not daemon_id.strip():
        raise DockerEngineProbeError("Docker daemon identity is missing.")
    if not isinstance(expected_daemon_id, str) or not expected_daemon_id.strip() or daemon_id != expected_daemon_id:
        raise DockerEngineProbeError("Docker daemon identity differs from the operator-pinned identity.")
    if isinstance(max_inventory, bool) or not isinstance(max_inventory, int) or not 1 <= max_inventory <= 100:
        raise ValueError("max_inventory must be an integer from 1 to 100.")
    summaries = probe.list_containers(all_containers=True, limit=max_inventory + 1)
    # Docker returns the N most recently created containers for `limit=N`.
    # Request one sentinel item beyond our accepted inventory so exactly N
    # containers remain valid while N+1 proves the inventory is over capacity.
    # Abort before inspect, planning, or journal writes when the sentinel exists.
    if len(summaries) > max_inventory:
        raise DockerEngineProbeError(
            "Docker inventory exceeds its configured limit."
        )
    inventory = []
    for summary in summaries:
        container_id = summary.get("Id")
        if not isinstance(container_id, str) or len(container_id) != 64:
            raise DockerEngineProbeError("Docker inventory contains a non-canonical container ID.")
        payload = probe.inspect_container(container_id)
        if payload.get("Id") != container_id:
            raise DockerEngineProbeError("Docker inspect identity differs from the listed full ID.")
        config = payload.get("Config")
        state = payload.get("State")
        labels = config.get("Labels") if isinstance(config, Mapping) else None
        status = state.get("Status") if isinstance(state, Mapping) else None
        if not isinstance(labels, Mapping) or not isinstance(status, str):
            raise DockerEngineProbeError("Docker inspect omitted labels or container state.")
        if any(not isinstance(k, str) or not isinstance(v, str) for k, v in labels.items()):
            raise DockerEngineProbeError("Docker inspect labels must contain only strings.")
        created_at = _epoch(payload.get("Created"), "Created")
        finished_at = _epoch(state.get("FinishedAt"), "FinishedAt", optional=True)
        inventory.append(ContainerInventoryItem(
            container_id=container_id,
            labels=dict(labels),
            state=status,
            created_at=created_at,
            daemon_id=daemon_id,
            finished_at=finished_at,
        ))
    after = probe.daemon_info()
    if not isinstance(after, Mapping) or after.get("ID") != daemon_id:
        raise DockerEngineProbeError("Docker daemon identity changed during inventory collection.")
    plan = plan_orphan_reconciliation(
        tuple(inventory), expected_daemon_id=daemon_id, now_epoch=now_epoch,
        stale_after_seconds=stale_after_seconds, max_inventory=max_inventory, dry_run=True,
    )
    journal_result = journal_reconciliation_plan(
        journal, plan, worker_id=worker_id, now_epoch=now_epoch,
    )
    return DockerInventoryReconciliationResult(tuple(inventory), plan, journal_result)
