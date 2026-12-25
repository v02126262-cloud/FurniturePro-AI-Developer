"""Fail-closed, read-only planner for Docker orphan reconciliation.

This module never calls Docker and never deletes containers. It classifies only
containers returned by a separately trusted, daemon-pinned inventory adapter.
"""
from __future__ import annotations

from dataclasses import dataclass
import re
from typing import Mapping, Sequence

APP_LABEL = "com.furniturepro.ai-developer.managed"
NAMESPACE_LABEL = "com.furniturepro.ai-developer.namespace"
EXECUTION_LABEL = "com.furniturepro.ai-developer.execution-id"
APP_NAMESPACE = "worker-sandbox-v1"
_CONTAINER_ID = re.compile(r"^[0-9a-f]{64}$")
_EXECUTION_ID = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")
_ALLOWED_STATES = frozenset({"created", "running", "paused", "restarting", "exited", "dead"})


class DockerReconciliationError(ValueError):
    """Raised when reconciliation input exceeds safe bounds or is malformed."""


@dataclass(frozen=True)
class ContainerInventoryItem:
    container_id: str
    labels: Mapping[str, str]
    state: str
    created_at: int
    daemon_id: str
    finished_at: int | None = None


@dataclass(frozen=True)
class ReconciliationCandidate:
    container_id: str
    execution_id: str
    age_seconds: int
    reason: str


@dataclass(frozen=True)
class ReconciliationRejection:
    container_id: str
    reason: str


@dataclass(frozen=True)
class DockerReconciliationPlan:
    daemon_id: str
    dry_run: bool
    candidates: tuple[ReconciliationCandidate, ...]
    rejected: tuple[ReconciliationRejection, ...]
    actions: tuple[str, ...] = ()


def plan_orphan_reconciliation(
    inventory: Sequence[ContainerInventoryItem],
    *,
    expected_daemon_id: str,
    now_epoch: int,
    stale_after_seconds: int = 3600,
    max_inventory: int = 100,
    max_candidates: int = 20,
    dry_run: bool = True,
) -> DockerReconciliationPlan:
    """Identify stale, exited, app-owned containers; never performs cleanup."""
    if not isinstance(expected_daemon_id, str) or not expected_daemon_id.strip():
        raise DockerReconciliationError("A pinned daemon identity is required.")
    for name, value, low, high in (
        ("now_epoch", now_epoch, 0, 2**63 - 1),
        ("stale_after_seconds", stale_after_seconds, 60, 30 * 24 * 3600),
        ("max_inventory", max_inventory, 1, 1000),
        ("max_candidates", max_candidates, 1, 100),
    ):
        if isinstance(value, bool) or not isinstance(value, int) or not low <= value <= high:
            raise DockerReconciliationError(f"{name} is outside its permitted range.")
    if not isinstance(dry_run, bool) or dry_run is not True:
        raise DockerReconciliationError("Only dry-run planning is supported; cleanup is not implemented.")
    if not isinstance(inventory, Sequence) or isinstance(inventory, (str, bytes)):
        raise DockerReconciliationError("A bounded container inventory sequence is required.")
    if len(inventory) > max_inventory:
        raise DockerReconciliationError("Container inventory exceeds the configured bound.")

    rejected: list[ReconciliationRejection] = []
    eligible: list[tuple[ContainerInventoryItem, str, int]] = []
    container_id_counts: dict[str, int] = {}
    for record in inventory:
        if isinstance(record, ContainerInventoryItem) and isinstance(record.container_id, str):
            if _CONTAINER_ID.fullmatch(record.container_id):
                container_id_counts[record.container_id] = (
                    container_id_counts.get(record.container_id, 0) + 1
                )
    for item in inventory:
        if not isinstance(item, ContainerInventoryItem):
            raise DockerReconciliationError("Inventory contains an unsupported record.")
        cid = item.container_id if isinstance(item.container_id, str) else "<invalid>"
        labels = item.labels if isinstance(item.labels, Mapping) else {}
        if not _CONTAINER_ID.fullmatch(cid):
            rejected.append(ReconciliationRejection(cid, "invalid_container_id"))
            continue
        if container_id_counts.get(cid, 0) != 1:
            rejected.append(ReconciliationRejection(cid, "duplicate_container_id"))
            continue
        if not isinstance(item.daemon_id, str) or item.daemon_id != expected_daemon_id:
            rejected.append(ReconciliationRejection(cid, "daemon_identity_mismatch"))
            continue
        if labels.get(APP_LABEL) != "true" or labels.get(NAMESPACE_LABEL) != APP_NAMESPACE:
            rejected.append(ReconciliationRejection(cid, "not_owned_by_this_application"))
            continue
        execution_id = labels.get(EXECUTION_LABEL)
        if not isinstance(execution_id, str) or not _EXECUTION_ID.fullmatch(execution_id):
            rejected.append(ReconciliationRejection(cid, "missing_or_invalid_execution_id"))
            continue
        if not isinstance(item.state, str) or item.state not in _ALLOWED_STATES:
            rejected.append(ReconciliationRejection(cid, "unknown_container_state"))
            continue
        if (isinstance(item.created_at, bool) or not isinstance(item.created_at, int)
                or item.created_at < 0 or item.created_at > now_epoch):
            rejected.append(ReconciliationRejection(cid, "invalid_creation_time"))
            continue
        # Staleness is measured from termination, not container creation.
        # Missing or invalid FinishedAt must never make a container eligible.
        finished_at = item.finished_at
        if (isinstance(finished_at, bool) or not isinstance(finished_at, int)
                or finished_at < 0 or finished_at > now_epoch):
            rejected.append(ReconciliationRejection(cid, "invalid_finish_time"))
            continue
        if finished_at < item.created_at:
            rejected.append(ReconciliationRejection(cid, "invalid_finish_time"))
            continue
        age = now_epoch - finished_at
        if item.state != "exited" and item.state != "dead":
            rejected.append(ReconciliationRejection(cid, "container_not_stopped"))
            continue
        if age < stale_after_seconds:
            rejected.append(ReconciliationRejection(cid, "container_not_stale"))
            continue
        eligible.append((item, execution_id, age))

    counts: dict[str, int] = {}
    for _, execution_id, _ in eligible:
        counts[execution_id] = counts.get(execution_id, 0) + 1
    candidates: list[ReconciliationCandidate] = []
    for item, execution_id, age in eligible:
        if counts[execution_id] != 1:
            rejected.append(ReconciliationRejection(item.container_id, "duplicate_execution_id"))
        elif len(candidates) >= max_candidates:
            rejected.append(ReconciliationRejection(item.container_id, "candidate_limit_reached"))
        else:
            candidates.append(ReconciliationCandidate(
                item.container_id, execution_id, age, "stale_owned_stopped_container",
            ))
    return DockerReconciliationPlan(
        daemon_id=expected_daemon_id, dry_run=True,
        candidates=tuple(candidates), rejected=tuple(rejected), actions=(),
    )
