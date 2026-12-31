"""Read-only correlation of stopped Docker containers with live queue fences.

This module never starts, stops, or removes containers. It only produces
bounded dry-run candidates after matching immutable Docker labels against a
single SQLite snapshot of the task row and Worker Fleet registration.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import hashlib
import json
import re
from typing import Mapping, Sequence

from .docker_orphan_reconciliation import (
    DockerReconciliationPlan,
    ContainerInventoryItem,
    ReconciliationCandidate,
    APP_LABEL,
    APP_NAMESPACE,
    EXECUTION_LABEL,
    NAMESPACE_LABEL,
)
from .task_queue import QueueError, SQLiteTaskQueue

APP_LABEL_PREFIX = "com.furniturepro.ai-developer."
_TASK_ID = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")
_WORKER_ID = re.compile(r"^[!-~]{1,100}$")
_GENERATION = re.compile(r"^[1-9][0-9]{0,18}$")


class DockerExecutionReconciliationError(ValueError):
    """Raised when reconciliation cannot be bounded or trusted."""


@dataclass(frozen=True)
class DockerLeaseCandidate:
    container_id: str
    created_at: int
    age_seconds: int
    task_id: str
    worker_id: str
    lease_generation: int
    worker_registration_generation: int
    current_task_generation: int
    current_worker_generation: int
    current_worker_state: str
    worker_heartbeat_fresh: bool
    reason: str


@dataclass(frozen=True)
class DockerLeaseRejection:
    container_id: str
    reason: str


@dataclass(frozen=True)
class DockerLeaseReconciliationPlan:
    daemon_id: str
    dry_run: bool
    candidates: tuple[DockerLeaseCandidate, ...]
    rejected: tuple[DockerLeaseRejection, ...]
    plan_fingerprint: str
    actions: tuple[str, ...] = ()


def _generation(labels: dict[str, str], name: str) -> int:
    value = labels.get(APP_LABEL_PREFIX + name)
    if not isinstance(value, str) or not _GENERATION.fullmatch(value):
        raise DockerExecutionReconciliationError("missing_or_invalid_" + name.replace("-", "_"))
    parsed = int(value)
    if parsed > 2**63 - 1:
        raise DockerExecutionReconciliationError("out_of_range_" + name.replace("-", "_"))
    return parsed


def _timestamp(value: str | None) -> datetime:
    if not isinstance(value, str) or not value.strip():
        raise DockerExecutionReconciliationError("missing_or_invalid_lease_timestamp")
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as exc:
        raise DockerExecutionReconciliationError("missing_or_invalid_lease_timestamp") from exc
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise DockerExecutionReconciliationError("missing_or_invalid_lease_timestamp")
    return parsed.astimezone(timezone.utc)


def plan_docker_execution_reconciliation(
    inventory: Sequence[ContainerInventoryItem],
    stopped_plan: DockerReconciliationPlan,
    queue: SQLiteTaskQueue,
    *,
    now: datetime,
    worker_stale_after_seconds: int = 90,
    max_candidates: int = 20,
) -> DockerLeaseReconciliationPlan:
    """Correlate only stopped-plan candidates with authoritative SQLite rows."""
    if not isinstance(queue, SQLiteTaskQueue):
        raise DockerExecutionReconciliationError("A durable SQLiteTaskQueue is required.")
    if (not isinstance(stopped_plan, DockerReconciliationPlan)
            or stopped_plan.dry_run is not True or stopped_plan.actions
            or not isinstance(stopped_plan.daemon_id, str)
            or not stopped_plan.daemon_id.strip()
            or not isinstance(stopped_plan.candidates, tuple)):
        raise DockerExecutionReconciliationError("A valid read-only stopped-container plan is required.")
    if not isinstance(now, datetime) or now.tzinfo is None or now.utcoffset() is None:
        raise DockerExecutionReconciliationError("A timezone-aware reconciliation time is required.")
    if (not isinstance(worker_stale_after_seconds, int)
            or isinstance(worker_stale_after_seconds, bool)
            or not 15 <= worker_stale_after_seconds <= 86_400):
        raise DockerExecutionReconciliationError("worker_stale_after_seconds is outside its permitted range.")
    if (not isinstance(max_candidates, int) or isinstance(max_candidates, bool)
            or not 1 <= max_candidates <= 100):
        raise DockerExecutionReconciliationError("max_candidates is outside its permitted range.")
    if not isinstance(inventory, Sequence) or isinstance(inventory, (str, bytes)) or len(inventory) > 100:
        raise DockerExecutionReconciliationError("A bounded Docker inventory is required.")

    by_id: dict[str, ContainerInventoryItem] = {}
    for item in inventory:
        if (not isinstance(item, ContainerInventoryItem)
                or not isinstance(item.container_id, str)
                or not re.fullmatch(r"[0-9a-f]{64}", item.container_id)):
            raise DockerExecutionReconciliationError(
                "Inventory contains an unsupported record or non-canonical container ID."
            )
        if item.container_id in by_id:
            raise DockerExecutionReconciliationError("Inventory contains duplicate container IDs.")
        by_id[item.container_id] = item

    stopped_ids: set[str] = set()
    for candidate in stopped_plan.candidates:
        if (not isinstance(candidate, ReconciliationCandidate)
                or not isinstance(candidate.container_id, str)
                or not re.fullmatch(r"[0-9a-f]{64}", candidate.container_id)):
            raise DockerExecutionReconciliationError(
                "Stopped plan contains an unsupported candidate or non-canonical container ID."
            )
        if candidate.container_id in stopped_ids:
            raise DockerExecutionReconciliationError("Stopped plan contains duplicate container candidates.")
        stopped_ids.add(candidate.container_id)
    moment = now.astimezone(timezone.utc)
    worker_cutoff = moment - timedelta(seconds=worker_stale_after_seconds)
    candidates: list[DockerLeaseCandidate] = []
    rejected: list[DockerLeaseRejection] = []
    for stopped in stopped_plan.candidates:
        item = by_id.get(stopped.container_id)
        if (item is None or item.daemon_id != stopped_plan.daemon_id
                or not isinstance(item.container_id, str)
                or not re.fullmatch(r"[0-9a-f]{64}", item.container_id)):
            rejected.append(DockerLeaseRejection(stopped.container_id, "inventory_record_missing_or_daemon_mismatch"))
            continue
        if not isinstance(item.state, str) or item.state not in {"exited", "dead"}:
            rejected.append(DockerLeaseRejection(stopped.container_id, "container_not_stopped"))
            continue
        if (isinstance(item.created_at, bool) or not isinstance(item.created_at, int)
                or isinstance(stopped.age_seconds, bool)
                or not isinstance(stopped.age_seconds, int) or stopped.age_seconds < 0):
            rejected.append(DockerLeaseRejection(stopped.container_id, "container_age_evidence_invalid"))
            continue
        actual_age = int(moment.timestamp()) - item.created_at
        if item.created_at > int(moment.timestamp()) or actual_age != stopped.age_seconds:
            rejected.append(DockerLeaseRejection(stopped.container_id, "container_age_evidence_mismatch"))
            continue
        if not isinstance(item.labels, Mapping):
            rejected.append(DockerLeaseRejection(stopped.container_id, "container_labels_invalid"))
            continue
        labels = dict(item.labels)
        try:
            task_id = labels.get(APP_LABEL_PREFIX + "task-id")
            worker_id = labels.get(APP_LABEL_PREFIX + "worker-id")
            if not isinstance(task_id, str) or not _TASK_ID.fullmatch(task_id):
                raise DockerExecutionReconciliationError("missing_or_invalid_task_id")
            if task_id != stopped.execution_id or labels.get(EXECUTION_LABEL) != task_id:
                raise DockerExecutionReconciliationError("execution_id_task_id_mismatch")
            if not isinstance(worker_id, str) or not _WORKER_ID.fullmatch(worker_id):
                raise DockerExecutionReconciliationError("missing_or_invalid_worker_id")
            lease_generation = _generation(labels, "lease-generation")
            worker_generation = _generation(labels, "worker-registration-generation")
            snapshot = queue.inspect_execution_ownership(task_id, worker_id)
            if not snapshot.task_exists:
                raise DockerExecutionReconciliationError("authoritative_task_row_missing")
            if not snapshot.worker_exists:
                raise DockerExecutionReconciliationError("authoritative_worker_row_missing")
            if (not isinstance(snapshot.task_lease_generation, int)
                    or isinstance(snapshot.task_lease_generation, bool)
                    or snapshot.task_lease_generation < lease_generation):
                raise DockerExecutionReconciliationError("container_lease_generation_is_ahead_of_queue")
            if (not isinstance(snapshot.worker_generation, int)
                    or isinstance(snapshot.worker_generation, bool)
                    or snapshot.worker_generation < worker_generation):
                raise DockerExecutionReconciliationError("container_worker_generation_is_ahead_of_registry")
            if not isinstance(snapshot.worker_state, str) or snapshot.worker_state not in {"active", "stopped", "stale"}:
                raise DockerExecutionReconciliationError("invalid_worker_registry_state")
            if not isinstance(snapshot.task_status, str) or snapshot.task_status not in {"pending", "claimed", "completed", "blocked"}:
                raise DockerExecutionReconciliationError("invalid_authoritative_task_status")
            last_seen = _timestamp(snapshot.worker_last_seen_at)
            if last_seen > moment:
                raise DockerExecutionReconciliationError("worker_heartbeat_timestamp_is_in_future")
            if snapshot.task_status == "claimed":
                if (snapshot.task_lease_generation == lease_generation
                        and snapshot.task_worker_id == worker_id):
                    expiry = _timestamp(snapshot.task_lease_until)
                    if expiry > moment:
                        raise DockerExecutionReconciliationError("task_lease_still_active")
                elif snapshot.task_lease_generation == lease_generation:
                    raise DockerExecutionReconciliationError("same_generation_has_different_worker_owner")
            elif snapshot.task_worker_id is not None or snapshot.task_lease_until is not None:
                raise DockerExecutionReconciliationError("non_claimed_task_retains_lease_owner")
            # Worker freshness is audit evidence only. A stopped container is
            # not promoted solely because the worker heartbeat is stale.
            heartbeat_fresh = last_seen > worker_cutoff
            candidates.append(DockerLeaseCandidate(
                container_id=item.container_id, created_at=item.created_at,
                age_seconds=actual_age, task_id=task_id, worker_id=worker_id,
                lease_generation=lease_generation,
                worker_registration_generation=worker_generation,
                current_task_generation=snapshot.task_lease_generation,
                current_worker_generation=snapshot.worker_generation,
                current_worker_state=snapshot.worker_state,
                worker_heartbeat_fresh=heartbeat_fresh,
                reason="stopped_container_no_longer_matches_current_task_lease",
            ))
        except (DockerExecutionReconciliationError, QueueError) as exc:
            reason = str(exc) if isinstance(exc, DockerExecutionReconciliationError) else "authoritative_queue_snapshot_unavailable"
            rejected.append(DockerLeaseRejection(stopped.container_id, reason))
        if len(candidates) >= max_candidates:
            # Remaining plan candidates are explicitly rejected, never truncated silently.
            remaining = stopped_plan.candidates[len(candidates) + len(rejected):]
            for extra in remaining:
                rejected.append(DockerLeaseRejection(extra.container_id, "candidate_limit_reached"))
            break

    canonical = {
        "daemon_id": stopped_plan.daemon_id,
        "candidates": [
            {
                "container_id": c.container_id, "created_at": c.created_at,
                "age_seconds": c.age_seconds, "task_id": c.task_id,
                "worker_id": c.worker_id, "lease_generation": c.lease_generation,
                "worker_registration_generation": c.worker_registration_generation,
                "current_task_generation": c.current_task_generation,
                "current_worker_generation": c.current_worker_generation,
                "current_worker_state": c.current_worker_state,
                "worker_heartbeat_fresh": c.worker_heartbeat_fresh,
                "reason": c.reason,
            } for c in candidates
        ],
        "rejected": [{"container_id": r.container_id, "reason": r.reason} for r in rejected],
    }
    digest = hashlib.sha256(json.dumps(
        canonical, sort_keys=True, separators=(",", ":"), ensure_ascii=True,
    ).encode("utf-8")).hexdigest()
    return DockerLeaseReconciliationPlan(
        daemon_id=stopped_plan.daemon_id, dry_run=True,
        candidates=tuple(candidates), rejected=tuple(rejected),
        plan_fingerprint=digest, actions=(),
    )

@dataclass(frozen=True)
class RunningContainerAssessment:
    container_id: str
    created_at: int
    age_seconds: int
    state: str
    task_id: str
    worker_id: str
    lease_generation: int
    worker_registration_generation: int
    current_task_generation: int
    current_worker_generation: int
    current_worker_state: str
    worker_heartbeat_fresh: bool
    reason: str


@dataclass(frozen=True)
class RunningContainerRejection:
    container_id: str
    reason: str


@dataclass(frozen=True)
class RunningContainerRecoveryPlan:
    daemon_id: str
    dry_run: bool
    active: tuple[RunningContainerAssessment, ...]
    approval_required: tuple[RunningContainerAssessment, ...]
    rejected: tuple[RunningContainerRejection, ...]
    plan_fingerprint: str
    requires_explicit_approval: bool = True
    actions: tuple[str, ...] = ()


def inspect_running_docker_execution_recovery(
    inventory: Sequence[ContainerInventoryItem],
    queue: SQLiteTaskQueue,
    *,
    expected_daemon_id: str,
    now: datetime,
    worker_stale_after_seconds: int = 90,
    max_inventory: int = 100,
    max_recommendations: int = 20,
) -> RunningContainerRecoveryPlan:
    """Classify live Docker containers; never stops, removes, or authorizes them."""
    if not isinstance(queue, SQLiteTaskQueue):
        raise DockerExecutionReconciliationError("A durable SQLiteTaskQueue is required.")
    if not isinstance(expected_daemon_id, str) or not expected_daemon_id.strip():
        raise DockerExecutionReconciliationError("A pinned Docker daemon identity is required.")
    if not isinstance(now, datetime) or now.tzinfo is None or now.utcoffset() is None:
        raise DockerExecutionReconciliationError("A timezone-aware reconciliation time is required.")
    if (not isinstance(worker_stale_after_seconds, int)
            or isinstance(worker_stale_after_seconds, bool)
            or not 15 <= worker_stale_after_seconds <= 86_400):
        raise DockerExecutionReconciliationError("worker_stale_after_seconds is outside its permitted range.")
    if (not isinstance(max_inventory, int) or isinstance(max_inventory, bool)
            or not 1 <= max_inventory <= 100):
        raise DockerExecutionReconciliationError("max_inventory is outside its permitted range.")
    if (not isinstance(max_recommendations, int) or isinstance(max_recommendations, bool)
            or not 1 <= max_recommendations <= 100):
        raise DockerExecutionReconciliationError("max_recommendations is outside its permitted range.")
    if not isinstance(inventory, Sequence) or isinstance(inventory, (str, bytes)) or len(inventory) > max_inventory:
        raise DockerExecutionReconciliationError("A bounded Docker inventory is required.")
    seen_container_ids: set[str] = set()
    for item in inventory:
        if (not isinstance(item, ContainerInventoryItem)
                or not isinstance(item.container_id, str)
                or not re.fullmatch(r"[0-9a-f]{64}", item.container_id)):
            raise DockerExecutionReconciliationError(
                "Inventory contains an unsupported record or non-canonical container ID."
            )
        if item.container_id in seen_container_ids:
            raise DockerExecutionReconciliationError("Inventory contains duplicate container IDs.")
        seen_container_ids.add(item.container_id)

    moment = now.astimezone(timezone.utc)
    worker_cutoff = moment - timedelta(seconds=worker_stale_after_seconds)
    active: list[RunningContainerAssessment] = []
    approval_required: list[RunningContainerAssessment] = []
    rejected: list[RunningContainerRejection] = []
    live_states = {"created", "running", "paused", "restarting"}

    for item in inventory:
        if not isinstance(item.state, str):
            cid = item.container_id if isinstance(item.container_id, str) else "<invalid>"
            rejected.append(RunningContainerRejection(cid, "unknown_container_state"))
            continue
        if item.state in {"exited", "dead"}:
            # Known terminal states are outside the live-container assessment.
            continue
        if item.state not in live_states:
            cid = item.container_id
            rejected.append(RunningContainerRejection(cid, "unsupported_container_state"))
            continue
        cid = item.container_id
        try:
            if (not isinstance(cid, str) or not re.fullmatch(r"[0-9a-f]{64}", cid)
                    or item.daemon_id != expected_daemon_id):
                raise DockerExecutionReconciliationError("invalid_container_or_daemon_identity")
            if not isinstance(item.labels, Mapping):
                raise DockerExecutionReconciliationError("container_labels_invalid")
            labels = dict(item.labels)
            if labels.get(APP_LABEL) != "true" or labels.get(NAMESPACE_LABEL) != APP_NAMESPACE:
                raise DockerExecutionReconciliationError("container_not_owned_by_application")
            task_id = labels.get(APP_LABEL_PREFIX + "task-id")
            worker_id = labels.get(APP_LABEL_PREFIX + "worker-id")
            if not isinstance(task_id, str) or not _TASK_ID.fullmatch(task_id):
                raise DockerExecutionReconciliationError("missing_or_invalid_task_id")
            if labels.get(EXECUTION_LABEL) != task_id:
                raise DockerExecutionReconciliationError("execution_id_task_id_mismatch")
            if not isinstance(worker_id, str) or not _WORKER_ID.fullmatch(worker_id):
                raise DockerExecutionReconciliationError("missing_or_invalid_worker_id")
            lease_generation = _generation(labels, "lease-generation")
            worker_generation = _generation(labels, "worker-registration-generation")
            if isinstance(item.created_at, bool) or not isinstance(item.created_at, int):
                raise DockerExecutionReconciliationError("invalid_container_creation_time")
            age_seconds = int(moment.timestamp()) - item.created_at
            if age_seconds < 0:
                raise DockerExecutionReconciliationError("container_creation_time_is_in_future")

            snapshot = queue.inspect_execution_ownership(task_id, worker_id)
            if not snapshot.task_exists:
                raise DockerExecutionReconciliationError("authoritative_task_row_missing")
            if not snapshot.worker_exists:
                raise DockerExecutionReconciliationError("authoritative_worker_row_missing")
            if (not isinstance(snapshot.task_lease_generation, int)
                    or isinstance(snapshot.task_lease_generation, bool)
                    or snapshot.task_lease_generation < lease_generation):
                raise DockerExecutionReconciliationError("container_lease_generation_is_ahead_of_queue")
            if (not isinstance(snapshot.worker_generation, int)
                    or isinstance(snapshot.worker_generation, bool)
                    or snapshot.worker_generation < worker_generation):
                raise DockerExecutionReconciliationError("container_worker_generation_is_ahead_of_registry")
            if not isinstance(snapshot.worker_state, str) or snapshot.worker_state not in {"active", "stopped", "stale"}:
                raise DockerExecutionReconciliationError("invalid_worker_registry_state")
            if not isinstance(snapshot.task_status, str) or snapshot.task_status not in {"pending", "claimed", "completed", "blocked"}:
                raise DockerExecutionReconciliationError("invalid_authoritative_task_status")
            last_seen = _timestamp(snapshot.worker_last_seen_at)
            if last_seen > moment:
                raise DockerExecutionReconciliationError("worker_heartbeat_timestamp_is_in_future")
            heartbeat_fresh = last_seen > worker_cutoff

            exact_claim = (
                snapshot.task_status == "claimed"
                and snapshot.task_worker_id == worker_id
                and snapshot.task_lease_generation == lease_generation
            )
            if snapshot.task_status == "claimed" and snapshot.task_lease_generation == lease_generation and snapshot.task_worker_id != worker_id:
                raise DockerExecutionReconciliationError("same_generation_has_different_worker_owner")
            if snapshot.task_status != "claimed" and (
                snapshot.task_worker_id is not None or snapshot.task_lease_until is not None
            ):
                raise DockerExecutionReconciliationError("non_claimed_task_retains_lease_owner")

            if item.state == "created":
                # Docker's created state means the container has not started.
                # A matching lease is not proof that execution began; require
                # explicit recovery review rather than reporting it as active.
                reason = "container_created_but_not_started_recovery_required"
                target = approval_required
            elif exact_claim:
                expiry = _timestamp(snapshot.task_lease_until)
                if (expiry > moment and snapshot.worker_generation == worker_generation
                        and snapshot.worker_state == "active" and heartbeat_fresh):
                    reason = "exact_task_and_worker_generations_are_live"
                    target = active
                else:
                    reason = "task_or_worker_fence_is_expired_or_superseded"
                    target = approval_required
            else:
                reason = "container_generation_is_no_longer_the_current_task_claim"
                target = approval_required

            assessment = RunningContainerAssessment(
                container_id=cid, created_at=item.created_at, age_seconds=age_seconds,
                state=item.state, task_id=task_id, worker_id=worker_id,
                lease_generation=lease_generation,
                worker_registration_generation=worker_generation,
                current_task_generation=snapshot.task_lease_generation,
                current_worker_generation=snapshot.worker_generation,
                current_worker_state=snapshot.worker_state,
                worker_heartbeat_fresh=heartbeat_fresh, reason=reason,
            )
            if len(active) + len(approval_required) >= max_recommendations:
                rejected.append(RunningContainerRejection(cid, "recommendation_limit_reached"))
            else:
                target.append(assessment)
        except (DockerExecutionReconciliationError, QueueError) as exc:
            reason = str(exc) if isinstance(exc, DockerExecutionReconciliationError) else "authoritative_queue_snapshot_unavailable"
            rejected.append(RunningContainerRejection(cid if isinstance(cid, str) else "<invalid>", reason))

    canonical = {
        "daemon_id": expected_daemon_id,
        "active": [assessment.__dict__ for assessment in active],
        "approval_required": [assessment.__dict__ for assessment in approval_required],
        "rejected": [rejection.__dict__ for rejection in rejected],
    }
    digest = hashlib.sha256(json.dumps(
        canonical, sort_keys=True, separators=(",", ":"), ensure_ascii=True,
    ).encode("utf-8")).hexdigest()
    return RunningContainerRecoveryPlan(
        daemon_id=expected_daemon_id, dry_run=True,
        active=tuple(active), approval_required=tuple(approval_required),
        rejected=tuple(rejected), plan_fingerprint=digest,
        requires_explicit_approval=True, actions=(),
    )

