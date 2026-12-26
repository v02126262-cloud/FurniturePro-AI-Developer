"""Read-only reconciliation of durable Docker create intents.

A pending/ambiguous intent is bound only after a daemon-pinned, bounded,
full-ID inventory yields exactly one container with all exact application-ownership
labels and the exact execution label.
This module never starts, stops, or removes containers. A journal-already-bound
result reports durable journal state only; it does not assert daemon presence.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Mapping

from .docker_create_intent_journal import SQLiteDockerCreateIntentJournal
from .docker_engine_probe import DockerEngineAPIProbe, DockerEngineProbeError
from .docker_orphan_reconciliation import (
    APP_LABEL, APP_NAMESPACE, EXECUTION_LABEL, NAMESPACE_LABEL,
)

_CONTAINER_ID_LENGTH = 64


@dataclass(frozen=True)
class DockerCreateIntentReconciliationResult:
    execution_id: str
    daemon_id: str
    status: str
    matching_container_ids: tuple[str, ...]
    bound_container_id: str | None


def reconcile_docker_create_intent(
    probe: DockerEngineAPIProbe,
    journal: SQLiteDockerCreateIntentJournal,
    execution_id: str,
    *,
    now_epoch: int,
    max_inventory: int = 100,
) -> DockerCreateIntentReconciliationResult:
    """Reconcile one intent using a complete, daemon-pinned read-only inventory."""
    if not isinstance(probe, DockerEngineAPIProbe):
        raise DockerEngineProbeError("A trusted Docker Engine API probe is required.")
    if not isinstance(journal, SQLiteDockerCreateIntentJournal):
        raise TypeError("A durable SQLite Docker create-intent journal is required.")
    if isinstance(now_epoch, bool) or not isinstance(now_epoch, int) or now_epoch < 0:
        raise ValueError("now_epoch must be a non-negative integer.")
    if isinstance(max_inventory, bool) or not isinstance(max_inventory, int) or not 1 <= max_inventory <= 100:
        raise ValueError("max_inventory must be an integer from 1 to 100.")

    intent = journal.get(execution_id)
    if intent.state == "bound":
        # This is deliberately a journal-only idempotency result. The operator
        # recovery scan is responsible for separately checking current daemon
        # inventory and container state; do not imply that the recorded object
        # is still present or running.
        return DockerCreateIntentReconciliationResult(
            execution_id, intent.daemon_id, "journal_already_bound", (), intent.container_id,
        )

    before = probe.daemon_info()
    daemon_id = before.get("ID") if isinstance(before, Mapping) else None
    if not isinstance(daemon_id, str) or daemon_id != intent.daemon_id:
        raise DockerEngineProbeError("Docker daemon identity differs from the create intent's pinned daemon.")

    summaries = probe.list_containers(all_containers=True, limit=max_inventory)
    if len(summaries) >= max_inventory:
        raise DockerEngineProbeError("Docker inventory reached its bound; completeness cannot be established.")

    seen_ids: set[str] = set()
    matches: list[str] = []
    for summary in summaries:
        container_id = summary.get("Id") if isinstance(summary, Mapping) else None
        if (
            not isinstance(container_id, str)
            or len(container_id) != _CONTAINER_ID_LENGTH
            or any(ch not in "0123456789abcdef" for ch in container_id)
        ):
            raise DockerEngineProbeError("Docker inventory contains a non-canonical full container ID.")
        if container_id in seen_ids:
            raise DockerEngineProbeError("Docker inventory contains a duplicate container ID.")
        seen_ids.add(container_id)

        payload = probe.inspect_container(container_id)
        if not isinstance(payload, Mapping) or payload.get("Id") != container_id:
            raise DockerEngineProbeError("Docker inspect identity differs from the listed full ID.")
        config = payload.get("Config")
        labels = config.get("Labels") if isinstance(config, Mapping) else None
        if not isinstance(labels, Mapping) or any(
            not isinstance(key, str) or not isinstance(value, str)
            for key, value in labels.items()
        ):
            raise DockerEngineProbeError("Docker inspect returned missing or malformed labels.")
        # An execution label alone is not proof of ownership: labels can be
        # supplied by any Docker client with access to the daemon. Require the
        # same managed marker and namespace used by the sandbox builder and
        # orphan planner before this intent can claim a container.
        if (
            labels.get(APP_LABEL) == "true"
            and labels.get(NAMESPACE_LABEL) == APP_NAMESPACE
            and labels.get(EXECUTION_LABEL) == execution_id
        ):
            matches.append(container_id)

    after = probe.daemon_info()
    if not isinstance(after, Mapping) or after.get("ID") != daemon_id:
        raise DockerEngineProbeError("Docker daemon identity changed during create-intent reconciliation.")

    exact_matches = tuple(matches)
    if not exact_matches:
        return DockerCreateIntentReconciliationResult(
            execution_id, daemon_id, "no_match", (), None,
        )
    if len(exact_matches) > 1:
        return DockerCreateIntentReconciliationResult(
            execution_id, daemon_id, "multiple_matches", exact_matches, None,
        )

    bound = journal.bind_container(
        execution_id, daemon_id, intent.generation, exact_matches[0],
        now_epoch=now_epoch, evidence="daemon_label_reconciliation",
    )
    return DockerCreateIntentReconciliationResult(
        execution_id, daemon_id, "bound", exact_matches, bound.container_id,
    )
