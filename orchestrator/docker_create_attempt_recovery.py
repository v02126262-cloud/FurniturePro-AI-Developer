"""Read-only resolution of ambiguous Docker create attempts.

This adapter never starts, stops, removes, or retries a container. A matched
container ID is evidence only; any later action requires a separate approval
and fresh queue/worker/daemon/container revalidation.
"""
from __future__ import annotations

from typing import Mapping

from .docker_create_attempt_journal import (
    DockerCreateAttemptError,
    DockerCreateResolution,
    SQLiteDockerCreateAttemptJournal,
)
from .docker_inventory_adapter import (
    DockerInventoryAdapterError,
    DockerInventoryProbe,
    build_docker_inventory,
)
from .docker_orphan_reconciliation import APP_LABEL, APP_NAMESPACE, NAMESPACE_LABEL, EXECUTION_LABEL

ATTEMPT_LABEL = "com.furniturepro.ai-developer.create-attempt-id"
TASK_LABEL = "com.furniturepro.ai-developer.task-id"
WORKER_LABEL = "com.furniturepro.ai-developer.worker-id"
LEASE_GENERATION_LABEL = "com.furniturepro.ai-developer.lease-generation"
WORKER_GENERATION_LABEL = "com.furniturepro.ai-developer.worker-registration-generation"


def _observed_daemon_id(probe: DockerInventoryProbe) -> str:
    try:
        info = probe.daemon_info()
    except Exception:
        return "unavailable"
    if not isinstance(info, Mapping):
        return "unavailable"
    value = info.get("ID")
    if not isinstance(value, str) or not value.strip():
        return "unavailable"
    return value.strip()


def resolve_docker_create_attempt(
    probe: DockerInventoryProbe,
    journal: SQLiteDockerCreateAttemptJournal,
    attempt_id: str,
    *,
    expected_daemon_id: str,
    now_epoch: int,
    max_inventory: int = 100,
) -> DockerCreateResolution:
    """Resolve only a single exact attempt label with complete same-daemon evidence."""
    if not isinstance(journal, SQLiteDockerCreateAttemptJournal):
        raise DockerCreateAttemptError("A durable Docker create-attempt journal is required.")
    intent = journal.get_intent(attempt_id)
    if intent is None:
        raise DockerCreateAttemptError("The durable create intent does not exist.")
    if isinstance(now_epoch, bool) or not isinstance(now_epoch, int) or now_epoch < intent.created_at:
        raise DockerCreateAttemptError("Resolution time must not precede the persisted create intent.")
    if not isinstance(expected_daemon_id, str) or not expected_daemon_id.strip():
        raise DockerCreateAttemptError("An operator-pinned daemon ID is required.")

    if expected_daemon_id.strip() != intent.daemon_id:
        return journal.record_resolution(
            attempt_id, candidate_ids=(), inventory_complete=False,
            observed_daemon_id=_observed_daemon_id(probe),
            resolved_at=now_epoch, force_ambiguous=True,
        )

    try:
        inventory = build_docker_inventory(
            probe, expected_daemon_id=expected_daemon_id,
            max_inventory=max_inventory,
        )
    except DockerInventoryAdapterError:
        # Preserve a blocked outcome without pretending that the inventory was complete.
        return journal.record_resolution(
            attempt_id, candidate_ids=(), inventory_complete=False,
            observed_daemon_id=_observed_daemon_id(probe),
            resolved_at=now_epoch, force_ambiguous=True,
        )

    matches = [
        item for item in inventory
        if item.labels.get(ATTEMPT_LABEL) == attempt_id
    ]
    candidate_ids = tuple(item.container_id for item in matches)
    if len(matches) != 1:
        return journal.record_resolution(
            attempt_id, candidate_ids=candidate_ids, inventory_complete=True,
            observed_daemon_id=expected_daemon_id, resolved_at=now_epoch,
        )

    item = matches[0]
    labels = item.labels
    expected_labels = {
        APP_LABEL: "true",
        NAMESPACE_LABEL: APP_NAMESPACE,
        EXECUTION_LABEL: intent.execution_id,
        ATTEMPT_LABEL: intent.attempt_id,
        TASK_LABEL: intent.task_id,
        WORKER_LABEL: intent.worker_id,
        LEASE_GENERATION_LABEL: str(intent.lease_generation),
        WORKER_GENERATION_LABEL: str(intent.worker_registration_generation),
    }
    ownership_matches = all(labels.get(key) == value for key, value in expected_labels.items())
    created_after_intent = item.created_at >= intent.created_at
    # A unique label match identifies the attempt, not its lifecycle state.
    # Only a container still in Docker's initial "created" state can be
    # reported as a create-only recovery match; every other state is blocked.
    if item.state != "created":
        return journal.record_resolution(
            attempt_id, candidate_ids=candidate_ids, inventory_complete=True,
            observed_daemon_id=expected_daemon_id, resolved_at=now_epoch,
            force_ambiguous=True,
        )

    if not ownership_matches or not created_after_intent or item.daemon_id != intent.daemon_id:
        return journal.record_resolution(
            attempt_id, candidate_ids=candidate_ids, inventory_complete=True,
            observed_daemon_id=expected_daemon_id, resolved_at=now_epoch,
            force_ambiguous=True,
        )

    return journal.record_resolution(
        attempt_id, candidate_ids=candidate_ids, inventory_complete=True,
        observed_daemon_id=expected_daemon_id, resolved_at=now_epoch,
    )
