"""Fail-closed adapter from read-only Docker Engine probe to planner inventory.

The adapter verifies one pinned daemon before and after a bounded inventory,
then cross-checks each summary against an exact full-ID inspect response.
It performs no Docker mutations and does not infer task-lease ownership.
"""
from __future__ import annotations

from datetime import datetime
import re
from typing import Mapping, Protocol, Sequence

from .docker_orphan_reconciliation import (
    ContainerInventoryItem,
    DockerReconciliationPlan,
    plan_orphan_reconciliation,
)

_CONTAINER_ID = re.compile(r"^[0-9a-f]{64}$")


class DockerInventoryAdapterError(RuntimeError):
    """Raised when Docker inventory cannot be proven complete and consistent."""


class DockerInventoryProbe(Protocol):
    """Read-only subset required from a Docker Engine probe."""

    def daemon_info(self) -> Mapping[str, object]: ...
    def list_containers(
        self, *, all_containers: bool = True, limit: int = 100
    ) -> Sequence[Mapping[str, object]]: ...
    def inspect_container(self, container_id: str) -> Mapping[str, object]: ...


def _daemon_id(probe: DockerInventoryProbe, expected: str) -> str:
    try:
        info = probe.daemon_info()
    except Exception as exc:
        raise DockerInventoryAdapterError(
            "Docker daemon identity could not be read."
        ) from exc
    if not isinstance(info, Mapping):
        raise DockerInventoryAdapterError("Docker daemon info has an invalid shape.")
    actual = info.get("ID")
    if not isinstance(actual, str) or not actual.strip():
        raise DockerInventoryAdapterError("Docker daemon ID is missing.")
    if actual.strip() != expected:
        raise DockerInventoryAdapterError(
            "Docker daemon identity differs from the operator-pinned identity."
        )
    return actual.strip()


def _summary_labels(value: object) -> dict[str, str]:
    if value is None:
        return {}
    # Docker Engine API GET /containers/json returns Labels as a JSON object
    # (mapping), not the docker-CLI key=value list representation.
    if isinstance(value, Mapping):
        result: dict[str, str] = {}
        for key, label_value in value.items():
            if (not isinstance(key, str) or not key
                    or not isinstance(label_value, str) or key in result):
                raise DockerInventoryAdapterError(
                    "Container summary contains invalid or duplicate labels."
                )
            result[key] = label_value
        return result
    # Retain strict support for adapters that expose CLI-style label pairs.
    if not isinstance(value, Sequence) or isinstance(value, (str, bytes)):
        raise DockerInventoryAdapterError("Container summary labels have an invalid shape.")
    result = {}
    for entry in value:
        if not isinstance(entry, str) or "=" not in entry:
            raise DockerInventoryAdapterError("Container summary contains a malformed label.")
        key, label_value = entry.split("=", 1)
        if not key or key in result:
            raise DockerInventoryAdapterError("Container summary contains duplicate or empty labels.")
        result[key] = label_value
    return result


def _inspect_labels(value: object) -> dict[str, str]:
    if value is None:
        return {}
    if not isinstance(value, Mapping):
        raise DockerInventoryAdapterError("Container inspect labels have an invalid shape.")
    result: dict[str, str] = {}
    for key, label_value in value.items():
        if not isinstance(key, str) or not key or not isinstance(label_value, str):
            raise DockerInventoryAdapterError("Container inspect labels contain invalid values.")
        if key in result:
            raise DockerInventoryAdapterError("Container inspect labels contain duplicate keys.")
        result[key] = label_value
    return result


def _created_epoch(value: object) -> int:
    if not isinstance(value, str) or not value.strip():
        raise DockerInventoryAdapterError("Container inspect creation time is missing.")
    try:
        parsed = datetime.fromisoformat(value.strip().replace("Z", "+00:00"))
    except ValueError as exc:
        raise DockerInventoryAdapterError(
            "Container inspect creation time is invalid."
        ) from exc
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise DockerInventoryAdapterError(
            "Container inspect creation time must include a timezone."
        )
    return int(parsed.timestamp())


def build_docker_inventory(
    probe: DockerInventoryProbe,
    *,
    expected_daemon_id: str,
    max_inventory: int = 100,
) -> tuple[ContainerInventoryItem, ...]:
    """Build a consistent bounded inventory from one pinned Docker daemon.

    A result at the configured inventory ceiling is rejected because the
    adapter cannot prove that the daemon did not truncate the inventory.
    Every list summary must match a subsequent inspect of its exact full ID.
    """
    if not isinstance(expected_daemon_id, str) or not expected_daemon_id.strip():
        raise DockerInventoryAdapterError("An operator-pinned daemon ID is required.")
    if (
        isinstance(max_inventory, bool)
        or not isinstance(max_inventory, int)
        or not 1 <= max_inventory <= 100
    ):
        raise DockerInventoryAdapterError(
            "max_inventory must be an integer between 1 and 100."
        )
    for method in ("daemon_info", "list_containers", "inspect_container"):
        if not callable(getattr(probe, method, None)):
            raise DockerInventoryAdapterError("A complete read-only Docker probe is required.")

    pinned_id = expected_daemon_id.strip()
    _daemon_id(probe, pinned_id)

    try:
        summaries = probe.list_containers(all_containers=True, limit=max_inventory)
    except Exception as exc:
        raise DockerInventoryAdapterError(
            "Docker container inventory could not be listed."
        ) from exc
    if not isinstance(summaries, Sequence) or isinstance(summaries, (str, bytes)):
        raise DockerInventoryAdapterError("Docker container inventory has an invalid shape.")
    if len(summaries) > max_inventory:
        raise DockerInventoryAdapterError("Docker container inventory exceeded its bound.")
    if len(summaries) == max_inventory:
        raise DockerInventoryAdapterError(
            "Docker inventory reached its ceiling; completeness cannot be proven."
        )

    summary_by_id: dict[str, Mapping[str, object]] = {}
    for summary in summaries:
        if not isinstance(summary, Mapping):
            raise DockerInventoryAdapterError("Docker inventory contains an invalid summary.")
        container_id = summary.get("Id")
        if not isinstance(container_id, str) or not _CONTAINER_ID.fullmatch(container_id):
            raise DockerInventoryAdapterError(
                "Docker inventory contains a non-canonical full container ID."
            )
        if container_id in summary_by_id:
            raise DockerInventoryAdapterError("Docker inventory contains duplicate container IDs.")
        summary_by_id[container_id] = summary

    inventory: list[ContainerInventoryItem] = []
    for container_id, summary in summary_by_id.items():
        try:
            inspected = probe.inspect_container(container_id)
        except Exception as exc:
            raise DockerInventoryAdapterError(
                "An exact container inspection failed; inventory was discarded."
            ) from exc
        if not isinstance(inspected, Mapping):
            raise DockerInventoryAdapterError("Container inspect response has an invalid shape.")
        if inspected.get("Id") != container_id:
            raise DockerInventoryAdapterError(
                "Container inspect returned an identity different from the requested full ID."
            )

        summary_state = summary.get("State")
        inspect_state = inspected.get("State")
        if (
            not isinstance(summary_state, str)
            or not isinstance(inspect_state, Mapping)
            or inspect_state.get("Status") != summary_state
        ):
            raise DockerInventoryAdapterError(
                "Container state differs between list and inspect responses."
            )

        summary_created = summary.get("Created")
        if (
            isinstance(summary_created, bool)
            or not isinstance(summary_created, int)
            or summary_created < 0
        ):
            raise DockerInventoryAdapterError("Container summary creation time is invalid.")
        inspected_created = _created_epoch(inspected.get("Created"))
        if inspected_created != summary_created:
            raise DockerInventoryAdapterError(
                "Container creation time differs between list and inspect responses."
            )

        summary_labels = _summary_labels(summary.get("Labels"))
        config = inspected.get("Config")
        if not isinstance(config, Mapping):
            raise DockerInventoryAdapterError("Container inspect configuration is missing.")
        inspected_labels = _inspect_labels(config.get("Labels"))
        if inspected_labels != summary_labels:
            raise DockerInventoryAdapterError(
                "Container labels differ between list and inspect responses."
            )

        inventory.append(ContainerInventoryItem(
            container_id=container_id,
            labels=inspected_labels,
            state=summary_state,
            created_at=summary_created,
            daemon_id=pinned_id,
        ))

    # Revalidate after the final inspect so evidence from two daemons is never mixed.
    _daemon_id(probe, pinned_id)
    return tuple(inventory)



def build_docker_reconciliation_plan(
    probe: DockerInventoryProbe,
    *,
    expected_daemon_id: str,
    now_epoch: int,
    max_inventory: int = 100,
    stale_after_seconds: int = 3600,
    max_candidates: int = 20,
) -> DockerReconciliationPlan:
    """Compose trusted live inventory with the existing dry-run orphan planner.

    This only identifies stale, already-stopped app-owned containers. It does
    not consult the task queue/Worker Fleet lease and cannot stop or remove
    anything; callers must not interpret a candidate as cleanup authorization.
    """
    inventory = build_docker_inventory(
        probe,
        expected_daemon_id=expected_daemon_id,
        max_inventory=max_inventory,
    )
    return plan_orphan_reconciliation(
        inventory,
        expected_daemon_id=expected_daemon_id,
        now_epoch=now_epoch,
        stale_after_seconds=stale_after_seconds,
        max_inventory=max_inventory,
        max_candidates=max_candidates,
        dry_run=True,
    )
