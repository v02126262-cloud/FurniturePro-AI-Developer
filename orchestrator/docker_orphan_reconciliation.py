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
    for item in inventory:
        if not isinstance(item, ContainerInventoryItem):
            raise DockerReconciliationError("Inventory contains an unsupported record.")
        cid = item.container_id if isinstance(item.container_id, str) else "<invalid>"
        labels = item.labels if isinstance(item.labels, Mapping) else {}
        if not _CONTAINER_ID.fullmatch(cid):
            rejected.append(ReconciliationRejection(cid, "invalid_container_id"))
            continue
        if item.daemon_id != expected_daemon_id:
            rejected.append(ReconciliationRejection(cid, "daemon_identity_mismatch"))
            continue
        if labels.get(APP_LABEL) != "true" or labels.get(NAMESPACE_LABEL) != APP_NAMESPACE:
            rejected.append(ReconciliationRejection(cid, "not_owned_by_this_application"))
            continue
        execution_id = labels.get(EXECUTION_LABEL)
        if not isinstance(execution_id, str) or not _EXECUTION_ID.fullmatch(execution_id):
            rejected.append(ReconciliationRejection(cid, "missing_or_invalid_execution_id"))
            continue
        if item.state not in _ALLOWED_STATES:
            rejected.append(ReconciliationRejection(cid, "unknown_container_state"))
            continue
        if isinstance(item.created_at, bool) or not isinstance(item.created_at, int) or item.created_at > now_epoch:
            rejected.append(ReconciliationRejection(cid, "invalid_creation_time"))
            continue
        age = now_epoch - item.created_at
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


def _parse_docker_created(value: object) -> int:
    """Parse Docker's RFC3339 Created timestamp into a UTC epoch second."""
    from datetime import datetime, timezone

    if not isinstance(value, str) or not value:
        raise DockerReconciliationError("Docker inspect returned an invalid Created timestamp.")
    normalized = value[:-1] + "+00:00" if value.endswith("Z") else value
    try:
        parsed = datetime.fromisoformat(normalized)
    except ValueError as exc:
        raise DockerReconciliationError("Docker inspect returned an invalid Created timestamp.") from exc
    if parsed.tzinfo is None:
        raise DockerReconciliationError("Docker Created timestamp must include a timezone.")
    return int(parsed.astimezone(timezone.utc).timestamp())


def build_reconciliation_plan(
    probe: object,
    *,
    now_epoch: int,
    stale_after_seconds: int = 3600,
    max_inventory: int = 100,
    max_candidates: int = 20,
) -> DockerReconciliationPlan:
    """Build a dry-run plan from one pinned Engine API probe.

    Every listed container is inspected by its full ID. The inspect response,
    not the list summary, supplies labels, state, creation time, and exact ID.
    Any malformed or inconsistent response aborts the whole plan (fail closed).
    """
    if not callable(getattr(probe, "daemon_info", None)):
        raise DockerReconciliationError("A Docker Engine probe is required.")
    if not callable(getattr(probe, "list_containers", None)):
        raise DockerReconciliationError("The probe does not support container inventory.")
    if not callable(getattr(probe, "inspect_container", None)):
        raise DockerReconciliationError("The probe does not support full container inspection.")

    try:
        daemon = probe.daemon_info()
        daemon_id = daemon.get("ID") if isinstance(daemon, Mapping) else None
        if not isinstance(daemon_id, str) or not daemon_id.strip():
            raise DockerReconciliationError("Docker daemon identity is missing.")
        summaries = probe.list_containers(all_containers=True, limit=max_inventory)
        if not isinstance(summaries, Sequence) or isinstance(summaries, (str, bytes)):
            raise DockerReconciliationError("Docker Engine returned an invalid inventory.")
        if len(summaries) > max_inventory:
            raise DockerReconciliationError("Docker Engine inventory exceeded the configured bound.")

        inventory: list[ContainerInventoryItem] = []
        for summary in summaries:
            if not isinstance(summary, Mapping):
                raise DockerReconciliationError("Docker inventory contains a malformed summary.")
            container_id = summary.get("Id")
            if not isinstance(container_id, str) or not _CONTAINER_ID.fullmatch(container_id):
                raise DockerReconciliationError("Docker inventory contains a non-canonical container ID.")
            inspected = probe.inspect_container(container_id)
            if not isinstance(inspected, Mapping) or inspected.get("Id") != container_id:
                raise DockerReconciliationError("Docker inspect ID does not match the listed container.")
            config = inspected.get("Config")
            state_info = inspected.get("State")
            labels = config.get("Labels") if isinstance(config, Mapping) else None
            state = state_info.get("Status") if isinstance(state_info, Mapping) else None
            created = _parse_docker_created(inspected.get("Created"))
            if not isinstance(labels, Mapping) or any(
                not isinstance(key, str) or not isinstance(value, str)
                for key, value in labels.items()
            ):
                labels = {}
            if not isinstance(state, str):
                state = "unknown"
            inventory.append(ContainerInventoryItem(
                container_id=container_id,
                labels=dict(labels),
                state=state,
                created_at=created,
                daemon_id=daemon_id,
            ))
        return plan_orphan_reconciliation(
            inventory,
            expected_daemon_id=daemon_id,
            now_epoch=now_epoch,
            stale_after_seconds=stale_after_seconds,
            max_inventory=max_inventory,
            max_candidates=max_candidates,
            dry_run=True,
        )
    except DockerReconciliationError:
        raise
    except Exception as exc:
        raise DockerReconciliationError("Docker inventory reconciliation failed closed.") from exc
