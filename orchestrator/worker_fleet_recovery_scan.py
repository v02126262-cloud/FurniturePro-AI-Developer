"""Read-only, bounded cross-check of Worker Fleet journals and Docker state.

This is an operator-invoked inspection primitive. It never binds create intents,
claims recovery leases, resumes work, or changes Docker containers.
"""
from __future__ import annotations

import re
from typing import Mapping

from .docker_create_intent_journal import read_docker_create_intents
from .docker_create_intent_journal_verifier import verify_docker_create_intent_journal
from .docker_engine_probe import DockerEngineAPIProbe, DockerEngineProbeError
from .docker_orphan_reconciliation import (
    APP_LABEL, APP_NAMESPACE, EXECUTION_LABEL, NAMESPACE_LABEL,
)
from .recovery_coordinator import inspect_recovery_state
from .recovery_journal_verifier import verify_recovery_journal

_EXECUTION_ID = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")
_CONTAINER_ID = re.compile(r"^[0-9a-f]{64}$")


def _same_journal_snapshot(before: Mapping[str, object], after: Mapping[str, object]) -> bool:
    return (
        before.get("ok") is True
        and after.get("ok") is True
        and before.get("content_digest") == after.get("content_digest")
        and before.get("intent_count") == after.get("intent_count")
        and before.get("event_count") == after.get("event_count")
    )


def inspect_worker_fleet_recovery(
    probe: DockerEngineAPIProbe,
    *,
    create_intent_journal_path: str,
    recovery_journal_path: str,
    expected_daemon_id: str,
    now_epoch: int,
    max_intents: int = 500,
    max_recovery_items: int = 500,
    max_docker_inventory: int = 100,
) -> dict[str, object]:
    """Cross-check verified journal projections against one pinned Docker snapshot."""
    if not isinstance(probe, DockerEngineAPIProbe):
        raise DockerEngineProbeError("A trusted Docker Engine API probe is required.")
    if not isinstance(expected_daemon_id, str) or not expected_daemon_id.strip():
        raise ValueError("An operator-pinned Docker daemon ID is required.")
    if isinstance(now_epoch, bool) or not isinstance(now_epoch, int) or not 0 <= now_epoch <= 2**63 - 1:
        raise ValueError("now_epoch must be a non-negative signed 64-bit integer.")
    for name, value, maximum in (
        ("max_intents", max_intents, 1000),
        ("max_recovery_items", max_recovery_items, 1000),
        ("max_docker_inventory", max_docker_inventory, 100),
    ):
        if isinstance(value, bool) or not isinstance(value, int) or not 1 <= value <= maximum:
            raise ValueError(f"{name} must be between 1 and {maximum}.")

    create_before = verify_docker_create_intent_journal(
        create_intent_journal_path, max_rows=100_000,
    )
    if create_before.get("ok") is not True:
        return {
            "ok": False, "read_only": True, "automatic_resume": False,
            "cleanup_authorized": False, "reason": "create_intent_journal_integrity_failed",
            "create_intent_verification": create_before, "intents": [],
        }
    recovery_before = verify_recovery_journal(recovery_journal_path, max_rows=100_000)
    if recovery_before.get("ok") is not True:
        return {
            "ok": False, "read_only": True, "automatic_resume": False,
            "cleanup_authorized": False, "reason": "recovery_journal_integrity_failed",
            "recovery_journal_verification": recovery_before, "intents": [],
        }

    intents = read_docker_create_intents(
        create_intent_journal_path, limit=max_intents,
    )
    recovery_report = inspect_recovery_state(
        recovery_journal_path, now_epoch=now_epoch, max_items=max_recovery_items,
    )
    if recovery_report.get("ok") is not True or recovery_report.get("truncated") is True:
        return {
            "ok": False, "read_only": True, "automatic_resume": False,
            "cleanup_authorized": False, "reason": "recovery_inventory_incomplete",
            "recovery_report": recovery_report, "intents": [],
        }

    daemon_before = probe.daemon_info()
    daemon_id = daemon_before.get("ID") if isinstance(daemon_before, Mapping) else None
    if not isinstance(daemon_id, str) or daemon_id != expected_daemon_id:
        raise DockerEngineProbeError("Docker daemon identity differs from the operator-pinned identity.")

    summaries = probe.list_containers(
        all_containers=True, limit=max_docker_inventory + 1,
    )
    if len(summaries) > max_docker_inventory:
        raise DockerEngineProbeError(
            "Docker inventory exceeds its configured bound; completeness cannot be established."
        )

    live_by_id: dict[str, dict[str, object]] = {}
    owned_by_execution: dict[str, list[str]] = {}
    owned_without_valid_execution: list[str] = []
    for summary in summaries:
        container_id = summary.get("Id") if isinstance(summary, Mapping) else None
        if not isinstance(container_id, str) or not _CONTAINER_ID.fullmatch(container_id):
            raise DockerEngineProbeError("Docker inventory contains a non-canonical full container ID.")
        if container_id in live_by_id:
            raise DockerEngineProbeError("Docker inventory contains a duplicate container ID.")
        payload = probe.inspect_container(container_id)
        if not isinstance(payload, Mapping) or payload.get("Id") != container_id:
            raise DockerEngineProbeError("Docker inspect identity differs from the listed full ID.")
        config = payload.get("Config")
        state = payload.get("State")
        labels = config.get("Labels") if isinstance(config, Mapping) else None
        status = state.get("Status") if isinstance(state, Mapping) else None
        if not isinstance(labels, Mapping) or not isinstance(status, str):
            raise DockerEngineProbeError("Docker inspect omitted labels or container state.")
        if any(not isinstance(key, str) or not isinstance(value, str) for key, value in labels.items()):
            raise DockerEngineProbeError("Docker inspect labels must contain only strings.")
        snapshot = {
            "container_id": container_id,
            "state": status,
            "labels": dict(labels),
        }
        live_by_id[container_id] = snapshot
        if labels.get(APP_LABEL) == "true" and labels.get(NAMESPACE_LABEL) == APP_NAMESPACE:
            execution_id = labels.get(EXECUTION_LABEL)
            if isinstance(execution_id, str) and _EXECUTION_ID.fullmatch(execution_id):
                owned_by_execution.setdefault(execution_id, []).append(container_id)
            else:
                owned_without_valid_execution.append(container_id)

    daemon_after = probe.daemon_info()
    if not isinstance(daemon_after, Mapping) or daemon_after.get("ID") != daemon_id:
        raise DockerEngineProbeError("Docker daemon identity changed during recovery inspection.")

    create_after = verify_docker_create_intent_journal(
        create_intent_journal_path, max_rows=100_000,
    )
    if not _same_journal_snapshot(create_before, create_after):
        return {
            "ok": False, "read_only": True, "automatic_resume": False,
            "cleanup_authorized": False, "reason": "create_intent_journal_changed_during_scan",
            "create_intent_verification": create_after, "intents": [],
        }
    recovery_after = verify_recovery_journal(recovery_journal_path, max_rows=100_000)
    if (
        recovery_after.get("ok") is not True
        or recovery_after.get("content_digest") != recovery_before.get("content_digest")
        or recovery_after.get("execution_count") != recovery_before.get("execution_count")
        or recovery_after.get("event_count") != recovery_before.get("event_count")
    ):
        return {
            "ok": False, "read_only": True, "automatic_resume": False,
            "cleanup_authorized": False, "reason": "recovery_journal_changed_during_scan",
            "recovery_journal_verification": recovery_after, "intents": [],
        }

    recovery_by_execution = {
        item["execution_id"]: item for item in recovery_report.get("items", [])
        if isinstance(item, Mapping) and isinstance(item.get("execution_id"), str)
    }
    intent_reports: list[dict[str, object]] = []
    known_execution_ids: set[str] = set()
    for intent in intents:
        known_execution_ids.add(intent.execution_id)
        daemon_matches = intent.daemon_id == daemon_id
        matching_ids = (
            tuple(sorted(owned_by_execution.get(intent.execution_id, [])))
            if daemon_matches else ()
        )
        live_bound = live_by_id.get(intent.container_id) if intent.container_id else None
        flags: list[str] = []
        if not daemon_matches:
            classification = "intent_daemon_mismatch"
            flags.append("create_intent_daemon_mismatch")
        elif intent.state == "bound":
            if live_bound is None:
                classification = "bound_container_missing"
            else:
                labels = live_bound["labels"]
                if (
                    labels.get(APP_LABEL) == "true"
                    and labels.get(NAMESPACE_LABEL) == APP_NAMESPACE
                    and labels.get(EXECUTION_LABEL) == intent.execution_id
                ):
                    classification = "bound_container_present"
                else:
                    classification = "bound_container_ownership_mismatch"
        elif not matching_ids:
            classification = "no_container_match"
        elif len(matching_ids) == 1:
            classification = "container_present_unbound"
        else:
            classification = "multiple_containers_present"

        recovery = recovery_by_execution.get(intent.execution_id)
        if recovery is not None:
            expected_ids = (
                {intent.container_id} if intent.state == "bound" and intent.container_id
                else set(matching_ids)
            )
            if recovery.get("container_id") not in expected_ids:
                flags.append("recovery_journal_container_mismatch")
        intent_reports.append({
            "execution_id": intent.execution_id,
            "daemon_id": intent.daemon_id,
            "generation": intent.generation,
            "create_intent_state": intent.state,
            "journal_container_id": intent.container_id,
            "live_matching_container_ids": matching_ids,
            "present_bound_container_state": live_bound.get("state") if live_bound else None,
            "classification": classification,
            "recovery_journal_record": (
                {
                    "container_id": recovery.get("container_id"),
                    "status": recovery.get("status"),
                    "classification": recovery.get("classification"),
                } if recovery else None
            ),
            "flags": flags,
        })

    recovery_without_intent = [
        {
            "execution_id": item["execution_id"],
            "container_id": item["container_id"],
            "status": item["status"],
            "classification": item["classification"],
        }
        for item in recovery_by_execution.values()
        if item["execution_id"] not in known_execution_ids
    ]
    owned_without_intent = [
        {"execution_id": execution_id, "container_ids": tuple(sorted(container_ids))}
        for execution_id, container_ids in sorted(owned_by_execution.items())
        if execution_id not in known_execution_ids
    ]

    return {
        "ok": True,
        "read_only": True,
        "automatic_resume": False,
        "cleanup_authorized": False,
        "reason": "inspection_only",
        "daemon_id": daemon_id,
        "create_intent_count": len(intents),
        "recovery_execution_count": recovery_report.get("execution_count", 0),
        "docker_inventory_count": len(live_by_id),
        "intents": intent_reports,
        "owned_containers_without_create_intent": owned_without_intent,
        "owned_containers_without_valid_execution_id": tuple(sorted(owned_without_valid_execution)),
        "recovery_records_without_create_intent": recovery_without_intent,
        "truncated": False,
    }
