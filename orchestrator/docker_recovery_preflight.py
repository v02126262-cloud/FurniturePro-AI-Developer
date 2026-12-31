"""Read-only final Docker recovery preflight and single-use approval reservation.

This module never invokes Docker mutations. A future action must run its own
last-moment revalidation after this preflight and immediately before mutation.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Mapping, Protocol

from .docker_execution_reconciliation import (
    APP_LABEL_PREFIX,
    DockerExecutionReconciliationError,
    RunningContainerAssessment,
    RunningContainerRecoveryPlan,
    _timestamp,
)
from .docker_orphan_reconciliation import APP_LABEL, APP_NAMESPACE, EXECUTION_LABEL, NAMESPACE_LABEL
from .docker_recovery_approval import (
    DockerRecoveryApprovalConsumption,
    DockerRecoveryApprovalError,
    SQLiteDockerRecoveryApprovalLedger,
    build_docker_recovery_approval_scope,
)
from .task_queue import QueueError, SQLiteTaskQueue


class DockerRecoveryPreflightError(RuntimeError):
    """Raised when final read-only Docker recovery checks do not match approval."""


class DockerRecoveryProbe(Protocol):
    def daemon_info(self) -> Mapping[str, object]: ...
    def inspect_container(self, container_id: str) -> Mapping[str, object]: ...


@dataclass(frozen=True)
class DockerRecoveryPreflightResult:
    daemon_id: str
    container_id: str
    task_id: str
    worker_id: str
    lease_generation: int
    worker_registration_generation: int
    current_task_generation: int
    current_worker_generation: int
    container_state: str
    approval_consumption: DockerRecoveryApprovalConsumption
    preflight_at: str
    read_only: bool = True
    docker_actions: tuple[str, ...] = ()


def _parse_docker_created(value: object) -> int:
    if not isinstance(value, str) or not value:
        raise DockerRecoveryPreflightError("Docker inspect is missing a valid Created timestamp.")
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as exc:
        raise DockerRecoveryPreflightError("Docker inspect Created timestamp is invalid.") from exc
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise DockerRecoveryPreflightError("Docker inspect Created timestamp must include a timezone.")
    return int(parsed.astimezone(timezone.utc).timestamp())


def _require_live_state(value: object) -> str:
    if not isinstance(value, str) or value not in {"created", "running", "paused", "restarting"}:
        raise DockerRecoveryPreflightError("The exact Docker container is no longer in an approved live state.")
    return str(value)


def consume_docker_recovery_preflight(
    plan: RunningContainerRecoveryPlan,
    assessment: RunningContainerAssessment,
    queue: SQLiteTaskQueue,
    probe: DockerRecoveryProbe,
    ledger: SQLiteDockerRecoveryApprovalLedger,
    *,
    actor_id: str,
    now: datetime,
    worker_stale_after_seconds: int = 90,
) -> DockerRecoveryPreflightResult:
    """Recheck exact Docker+SQLite state, then consume one exact approval.

    This is still read-only with respect to Docker. Consuming the approval is
    durable and one-time; a crash afterward requires a new human approval.
    """
    if (not isinstance(plan, RunningContainerRecoveryPlan)
            or plan.dry_run is not True or plan.actions
            or plan.requires_explicit_approval is not True):
        raise DockerRecoveryPreflightError("An action-free dry-run recovery plan is required.")
    if not isinstance(assessment, RunningContainerAssessment) or assessment not in plan.approval_required:
        raise DockerRecoveryPreflightError("Only an approval-required assessment in this plan can be preflighted.")
    if not isinstance(queue, SQLiteTaskQueue):
        raise DockerRecoveryPreflightError("An authoritative SQLiteTaskQueue is required.")
    if not isinstance(ledger, SQLiteDockerRecoveryApprovalLedger):
        raise DockerRecoveryPreflightError("A durable Docker recovery approval ledger is required.")
    if not callable(getattr(probe, "daemon_info", None)) or not callable(getattr(probe, "inspect_container", None)):
        raise DockerRecoveryPreflightError("A read-only Docker Engine probe is required.")
    if not isinstance(now, datetime) or now.tzinfo is None or now.utcoffset() is None:
        raise DockerRecoveryPreflightError("A timezone-aware preflight time is required.")
    if (not isinstance(worker_stale_after_seconds, int)
            or isinstance(worker_stale_after_seconds, bool)
            or not 15 <= worker_stale_after_seconds <= 86_400):
        raise DockerRecoveryPreflightError("Worker stale timeout is outside its permitted range.")

    moment = now.astimezone(timezone.utc)
    try:
        # Re-pin daemon identity before inspecting the exact full container ID.
        daemon = probe.daemon_info()
        if not isinstance(daemon, Mapping) or daemon.get("ID") != plan.daemon_id:
            raise DockerRecoveryPreflightError("Docker daemon identity changed since the approved plan.")
        raw = probe.inspect_container(assessment.container_id)
        if not isinstance(raw, Mapping):
            raise DockerRecoveryPreflightError("Docker inspect returned an invalid object.")
        if raw.get("Id") != assessment.container_id:
            raise DockerRecoveryPreflightError("Docker inspect returned a different container ID.")
        created_at = _parse_docker_created(raw.get("Created"))
        if created_at != assessment.created_at:
            raise DockerRecoveryPreflightError("Container creation evidence changed since approval.")
        state_obj = raw.get("State")
        if not isinstance(state_obj, Mapping):
            raise DockerRecoveryPreflightError("Docker inspect State is missing or invalid.")
        state = _require_live_state(state_obj.get("Status"))
        if state != assessment.state:
            raise DockerRecoveryPreflightError("Container state changed since the approved plan.")
        config = raw.get("Config")
        if not isinstance(config, Mapping):
            raise DockerRecoveryPreflightError("Docker inspect Config is missing or invalid.")
        labels = config.get("Labels")
        if not isinstance(labels, Mapping):
            raise DockerRecoveryPreflightError("Docker inspect labels are missing or invalid.")
        expected_labels = {
            APP_LABEL: "true",
            NAMESPACE_LABEL: APP_NAMESPACE,
            EXECUTION_LABEL: assessment.task_id,
            APP_LABEL_PREFIX + "task-id": assessment.task_id,
            APP_LABEL_PREFIX + "worker-id": assessment.worker_id,
            APP_LABEL_PREFIX + "lease-generation": str(assessment.lease_generation),
            APP_LABEL_PREFIX + "worker-registration-generation": str(assessment.worker_registration_generation),
        }
        if any(labels.get(key) != value for key, value in expected_labels.items()):
            raise DockerRecoveryPreflightError("Container ownership or execution-generation labels changed.")

        # Read task and Worker Fleet evidence in one authoritative SQLite snapshot.
        snapshot = queue.inspect_execution_ownership(assessment.task_id, assessment.worker_id)
        if not snapshot.task_exists or not snapshot.worker_exists:
            raise DockerRecoveryPreflightError("Authoritative task or worker row disappeared.")
        if snapshot.task_lease_generation != assessment.current_task_generation:
            raise DockerRecoveryPreflightError("Task lease generation changed since the approved plan.")
        if snapshot.worker_generation != assessment.current_worker_generation:
            raise DockerRecoveryPreflightError("Worker registration generation changed since the approved plan.")
        if not isinstance(snapshot.worker_state, str) or snapshot.worker_state not in {"active", "stopped", "stale"}:
            raise DockerRecoveryPreflightError("Authoritative worker state is invalid.")
        if snapshot.worker_state != assessment.current_worker_state:
            raise DockerRecoveryPreflightError("Worker registration state changed since the approved plan.")
        last_seen = _timestamp(snapshot.worker_last_seen_at)
        if last_seen > moment:
            raise DockerRecoveryPreflightError("Worker heartbeat timestamp is in the future.")
        heartbeat_fresh = last_seen > moment - timedelta(seconds=worker_stale_after_seconds)
        if heartbeat_fresh != assessment.worker_heartbeat_fresh:
            raise DockerRecoveryPreflightError("Worker heartbeat freshness changed since the approved plan.")

        if (not isinstance(snapshot.task_lease_generation, int)
                or isinstance(snapshot.task_lease_generation, bool)
                or snapshot.task_lease_generation < assessment.lease_generation):
            raise DockerRecoveryPreflightError("Container lease generation is ahead of the authoritative task.")
        if (not isinstance(snapshot.worker_generation, int)
                or isinstance(snapshot.worker_generation, bool)
                or snapshot.worker_generation < assessment.worker_registration_generation):
            raise DockerRecoveryPreflightError("Container worker generation is ahead of the authoritative registry.")
        if not isinstance(snapshot.task_status, str) or snapshot.task_status not in {"pending", "claimed", "completed", "blocked"}:
            raise DockerRecoveryPreflightError("Authoritative task status is invalid.")

        exact_claim = (
            snapshot.task_status == "claimed"
            and snapshot.task_worker_id == assessment.worker_id
            and snapshot.task_lease_generation == assessment.lease_generation
        )
        if (snapshot.task_status == "claimed"
                and snapshot.task_lease_generation == assessment.lease_generation
                and snapshot.task_worker_id != assessment.worker_id):
            raise DockerRecoveryPreflightError("Task claim has an ambiguous owner at the same generation.")
        if snapshot.task_status != "claimed" and (
            snapshot.task_worker_id is not None or snapshot.task_lease_until is not None
        ):
            raise DockerRecoveryPreflightError("Task row has inconsistent lease ownership fields.")
        if exact_claim:
            lease_until = _timestamp(snapshot.task_lease_until)
            if lease_until > moment:
                raise DockerRecoveryPreflightError("Task lease is live; recovery approval is no longer applicable.")
            # A same-generation expired lease can still have a live worker.
            # The human approval is still required, but no ownership drift is accepted.
        elif snapshot.task_status == "claimed" and snapshot.task_lease_generation < assessment.lease_generation:
            raise DockerRecoveryPreflightError("Task lease generation moved backwards.")

        scope = build_docker_recovery_approval_scope(plan, assessment)
        consumed = ledger.consume_approval(scope, actor_id, now=moment)
        return DockerRecoveryPreflightResult(
            daemon_id=plan.daemon_id,
            container_id=assessment.container_id,
            task_id=assessment.task_id,
            worker_id=assessment.worker_id,
            lease_generation=assessment.lease_generation,
            worker_registration_generation=assessment.worker_registration_generation,
            current_task_generation=snapshot.task_lease_generation,
            current_worker_generation=snapshot.worker_generation,
            container_state=state,
            approval_consumption=consumed,
            preflight_at=moment.isoformat(),
            read_only=True,
            docker_actions=(),
        )
    except DockerRecoveryPreflightError:
        raise
    except (QueueError, DockerRecoveryApprovalError, DockerExecutionReconciliationError) as exc:
        raise DockerRecoveryPreflightError(
            f"Recovery preflight failed closed: {type(exc).__name__}"
        ) from exc
    except Exception as exc:
        raise DockerRecoveryPreflightError(
            f"Recovery preflight could not establish trusted evidence: {type(exc).__name__}"
        ) from exc
