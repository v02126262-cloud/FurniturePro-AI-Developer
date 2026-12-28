"""Explicitly approved, revalidated cleanup of stale application-owned containers.

The planner remains read-only. This executor requires a fresh daemon-pinned
inventory check and an exact per-container approval callback before removal.
It never scans Docker itself, selects arbitrary containers, or force-removes.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
import hashlib
import json
import re
from typing import Callable, Mapping, Protocol

from .execution_recovery_journal import SQLiteDockerRecoveryJournal
from .recovery_coordinator import inspect_recovery_state
from .docker_engine_probe import DockerEngineAPIProbe, DockerEngineProbeError
from .process_supervisor import ProcessResult, supervise_process
from .docker_orphan_reconciliation import (
    APP_LABEL,
    APP_NAMESPACE,
    EXECUTION_LABEL,
    ContainerInventoryItem,
    DockerReconciliationPlan,
    ReconciliationCandidate,
)

_CONTAINER_ID = re.compile(r"^[0-9a-f]{64}$")
_EXECUTION_ID = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")


class DockerOrphanCleanupError(RuntimeError):
    """Raised when an explicitly approved orphan cleanup cannot be verified."""


class DockerOrphanCleanupBackend(Protocol):
    @property
    def daemon_id(self) -> str: ...

    def inspect(self, container_id: str) -> ContainerInventoryItem | None: ...

    def remove(self, container_id: str, timeout_seconds: float) -> None:
        """Remove this exact stopped container without force-removal semantics."""
        ...


class DockerEngineOrphanCleanupBackend:
    """Concrete pinned-socket backend for read-only inspection and non-force rm."""

    def __init__(
        self,
        probe: DockerEngineAPIProbe,
        launcher,
        *,
        timeout_seconds: float = 5.0,
        output_limit_bytes: int = 4096,
        docker_executable: str = "/usr/bin/docker",
    ) -> None:
        if not isinstance(probe, DockerEngineAPIProbe):
            raise DockerOrphanCleanupError("A trusted Docker Engine API probe is required.")
        if not callable(launcher):
            raise DockerOrphanCleanupError("A trusted Docker CLI launcher is required.")
        probe_endpoint = probe.docker_endpoint
        launcher_endpoint = getattr(launcher, "docker_endpoint", None)
        if not isinstance(launcher_endpoint, str) or launcher_endpoint != probe_endpoint:
            raise DockerOrphanCleanupError("Docker Engine probe and CLI launcher must use the same pinned socket.")
        if not isinstance(docker_executable, str) or not docker_executable.startswith("/") or "\x00" in docker_executable:
            raise DockerOrphanCleanupError("docker_executable must be an explicit absolute path.")
        allowed = getattr(launcher, "allowed_executables", None)
        if not isinstance(allowed, (tuple, list)) or docker_executable not in allowed:
            raise DockerOrphanCleanupError("docker_executable must be present in the trusted launcher's allowlist.")
        if (isinstance(timeout_seconds, bool) or not isinstance(timeout_seconds, (int, float))
                or not 0.1 <= timeout_seconds <= 30.0):
            raise DockerOrphanCleanupError("Docker CLI timeout is outside its permitted range.")
        if (isinstance(output_limit_bytes, bool) or not isinstance(output_limit_bytes, int)
                or not 1 <= output_limit_bytes <= 65536):
            raise DockerOrphanCleanupError("Docker CLI output limit is outside its permitted range.")
        self._probe = probe
        self._launcher = launcher
        self._docker_executable = docker_executable
        self._timeout = float(timeout_seconds)
        self._output_limit = output_limit_bytes
        self._pinned_daemon_id = self._read_daemon_id()

    def _read_daemon_id(self) -> str:
        try:
            info = self._probe.daemon_info()
        except DockerEngineProbeError as exc:
            raise DockerOrphanCleanupError("Could not verify the pinned Docker daemon.") from exc
        daemon_id = info.get("ID") if isinstance(info, Mapping) else None
        if not isinstance(daemon_id, str) or not daemon_id.strip():
            raise DockerOrphanCleanupError("Docker daemon info did not contain a valid ID.")
        return daemon_id

    @property
    def daemon_id(self) -> str:
        if getattr(self._launcher, "docker_endpoint", None) != self._probe.docker_endpoint:
            raise DockerOrphanCleanupError("Docker Engine and CLI socket endpoints no longer match.")
        current = self._read_daemon_id()
        if current != self._pinned_daemon_id:
            raise DockerOrphanCleanupError("Docker daemon identity changed after backend initialization.")
        return current

    def inspect(self, container_id: str) -> ContainerInventoryItem | None:
        if not isinstance(container_id, str) or not _CONTAINER_ID.fullmatch(container_id):
            raise DockerOrphanCleanupError("A canonical full container ID is required.")
        try:
            payload = self._probe.inspect_container_if_present(container_id)
            daemon_id = self.daemon_id
        except DockerEngineProbeError as exc:
            raise DockerOrphanCleanupError("Fresh Docker container inspection failed.") from exc
        if payload is None:
            return None
        if not isinstance(payload, Mapping):
            raise DockerOrphanCleanupError("Docker inspect returned an invalid object.")
        actual_id = payload.get("Id")
        config = payload.get("Config")
        state = payload.get("State")
        labels = config.get("Labels") if isinstance(config, Mapping) else None
        state_name = state.get("Status") if isinstance(state, Mapping) else None
        state_data = state if isinstance(state, Mapping) else {}
        finished_text = state_data.get("FinishedAt")
        created_text = payload.get("Created")
        if actual_id != container_id or not isinstance(labels, Mapping) or not isinstance(state_name, str):
            raise DockerOrphanCleanupError("Docker inspect identity, labels, or state are invalid.")
        if any(not isinstance(key, str) or not isinstance(value, str) for key, value in labels.items()):
            raise DockerOrphanCleanupError("Docker inspect labels must contain only strings.")
        if not isinstance(created_text, str):
            raise DockerOrphanCleanupError("Docker inspect creation timestamp is missing.")
        try:
            created = datetime.fromisoformat(created_text.replace("Z", "+00:00"))
            if created.tzinfo is None:
                raise ValueError("timezone missing")
            created_epoch = int(created.timestamp())
        except (TypeError, ValueError, OverflowError) as exc:
            raise DockerOrphanCleanupError("Docker inspect creation timestamp is invalid.") from exc
        finished_epoch = None
        if state_name in {"exited", "dead"}:
            if not isinstance(finished_text, str):
                raise DockerOrphanCleanupError("Docker inspect finish timestamp is missing.")
            try:
                finished = datetime.fromisoformat(finished_text.replace("Z", "+00:00"))
                if finished.tzinfo is None:
                    raise ValueError("timezone missing")
                finished_epoch = int(finished.timestamp())
            except (TypeError, ValueError, OverflowError) as exc:
                raise DockerOrphanCleanupError("Docker inspect finish timestamp is invalid.") from exc
        return ContainerInventoryItem(
            container_id=actual_id,
            labels=dict(labels),
            state=state_name,
            created_at=created_epoch,
            daemon_id=daemon_id,
            finished_at=finished_epoch,
        )

    def remove(self, container_id: str, timeout_seconds: float) -> None:
        """Remove one stopped container with docker rm (never --force)."""
        if not isinstance(container_id, str) or not _CONTAINER_ID.fullmatch(container_id):
            raise DockerOrphanCleanupError("A canonical full container ID is required.")
        if (isinstance(timeout_seconds, bool) or not isinstance(timeout_seconds, (int, float))
                or not 0.1 <= timeout_seconds <= 30.0):
            raise DockerOrphanCleanupError("Docker removal timeout is outside its permitted range.")
        # Re-read daemon identity at the mutation boundary. The launcher and
        # probe were bound to one exact Unix socket at construction.
        self.daemon_id
        try:
            result = supervise_process(
                (self._docker_executable, "rm", container_id),
                self._launcher,
                timeout_seconds=min(float(timeout_seconds), self._timeout),
                output_limit_bytes=self._output_limit,
                cancel_check=None,
            )
        except Exception as exc:
            raise DockerOrphanCleanupError("Non-force Docker container removal failed.") from exc
        if not isinstance(result, ProcessResult) or result.timed_out or result.output_limited or result.exit_code != 0:
            raise DockerOrphanCleanupError("Docker rm did not confirm successful non-force removal.")


@dataclass(frozen=True)
class DockerOrphanCleanupReport:
    daemon_id: str
    removed_ids: tuple[str, ...]
    skipped_ids: tuple[str, ...]
    failed_id: str | None
    reason: str


def build_recovery_journal_approval_gate(
    journal: SQLiteDockerRecoveryJournal,
    plan: DockerReconciliationPlan,
    *,
    approval_check: Callable[[ReconciliationCandidate], bool],
    now_epoch: Callable[[], int],
) -> Callable[[ReconciliationCandidate], bool]:
    """Build a fail-closed gate for the exact audited plan plus human approval.

    The gate verifies the recovery journal before each removal, binds the
    candidate to the exact plan fingerprint and daemon, requires a completed
    audit reservation, and finally delegates exact human approval validation.
    A completed audit reservation means plan evidence was persisted; it does
    not itself authorize cleanup.
    """
    if not isinstance(journal, SQLiteDockerRecoveryJournal):
        raise DockerOrphanCleanupError("A durable Docker recovery journal is required.")
    if not isinstance(plan, DockerReconciliationPlan) or plan.dry_run is not True or plan.actions:
        raise DockerOrphanCleanupError("An action-free dry-run plan is required.")
    if not callable(approval_check) or not callable(now_epoch):
        raise DockerOrphanCleanupError("Approval and clock callbacks are required.")

    canonical = {
        "daemon_id": plan.daemon_id,
        "candidates": [
            {"container_id": item.container_id, "execution_id": item.execution_id,
             "age_seconds": item.age_seconds, "reason": item.reason}
            for item in plan.candidates
        ],
        "rejected": [
            {"container_id": item.container_id, "reason": item.reason}
            for item in plan.rejected
        ],
    }
    fingerprint = hashlib.sha256(json.dumps(
        canonical, sort_keys=True, separators=(",", ":"), ensure_ascii=True,
    ).encode("utf-8")).hexdigest()
    exact_candidates = {item.execution_id: item for item in plan.candidates}

    def gate(candidate: ReconciliationCandidate) -> bool:
        try:
            if exact_candidates.get(candidate.execution_id) != candidate:
                return False
            moment = now_epoch()
            if isinstance(moment, bool) or not isinstance(moment, int) or moment < 0:
                return False
            report = inspect_recovery_state(journal.db_path, now_epoch=moment)
            if report.get("ok") is not True:
                return False
            rows = report.get("items")
            if not isinstance(rows, list):
                return False
            record = next((
                item for item in rows
                if item.get("execution_id") == candidate.execution_id
            ), None)
            if (
                record is None
                or record.get("container_id") != candidate.container_id
                or record.get("status") != "completed"
                or record.get("classification") != "terminal"
            ):
                return False
            events = journal.events(candidate.execution_id)
            has_exact_candidate_event = any(
                event.event_type == "candidate_recorded"
                and event.container_id == candidate.container_id
                and event.payload.get("daemon_id") == plan.daemon_id
                and event.payload.get("plan_fingerprint") == fingerprint
                for event in events
            )
            has_completed_event = any(
                event.event_type == "completed"
                and event.container_id == candidate.container_id
                for event in events
            )
            if not has_exact_candidate_event or not has_completed_event:
                return False
            return approval_check(candidate) is True
        except Exception:
            return False

    return gate


def execute_approved_orphan_cleanup(
    plan: DockerReconciliationPlan,
    backend: DockerOrphanCleanupBackend,
    *,
    approved_container_ids: tuple[str, ...] | list[str],
    before_remove: Callable[[ReconciliationCandidate], bool],
    after_remove: Callable[[ReconciliationCandidate], bool],
    now_epoch: int,
    stale_after_seconds: int = 3600,
    timeout_seconds: float = 10.0,
) -> DockerOrphanCleanupReport:
    """Remove only exact, approved, still-stale containers from a verified plan.

    The caller's before_remove callback must revalidate the human approval and
    the durable execution/recovery journal for this exact candidate. It is
    called after fresh inspection and immediately before the single remove.
    after_remove must persist the confirmed result to a durable audit sink.
    A callback result other than literal True prevents mutation or leaves the
    confirmed physical removal explicitly marked as an audit failure.
    """
    if not isinstance(plan, DockerReconciliationPlan) or plan.dry_run is not True:
        raise DockerOrphanCleanupError("A read-only orphan reconciliation plan is required.")
    if plan.actions:
        raise DockerOrphanCleanupError("The supplied plan contains unexpected pre-authorized actions.")
    daemon_id = getattr(backend, "daemon_id", None)
    if not isinstance(daemon_id, str) or not daemon_id.strip() or daemon_id != plan.daemon_id:
        raise DockerOrphanCleanupError("Pinned Docker daemon identity does not match the plan.")
    if not callable(getattr(backend, "inspect", None)) or not callable(getattr(backend, "remove", None)):
        raise DockerOrphanCleanupError("A complete inspect/remove cleanup backend is required.")
    if not callable(before_remove):
        raise DockerOrphanCleanupError("An exact-scope approval and recovery recheck is required.")
    if not callable(after_remove):
        raise DockerOrphanCleanupError("A durable post-removal audit callback is required.")
    if isinstance(now_epoch, bool) or not isinstance(now_epoch, int) or now_epoch < 0:
        raise DockerOrphanCleanupError("now_epoch must be a non-negative integer.")
    if (isinstance(stale_after_seconds, bool) or not isinstance(stale_after_seconds, int)
            or not 60 <= stale_after_seconds <= 30 * 24 * 3600):
        raise DockerOrphanCleanupError("stale_after_seconds is outside its permitted range.")
    if (isinstance(timeout_seconds, bool) or not isinstance(timeout_seconds, (int, float))
            or not 0.1 <= timeout_seconds <= 30.0):
        raise DockerOrphanCleanupError("timeout_seconds is outside its permitted range.")
    if not isinstance(approved_container_ids, (tuple, list)) or not approved_container_ids:
        raise DockerOrphanCleanupError("At least one exact container ID must be approved.")
    approved = tuple(approved_container_ids)
    if any(not isinstance(value, str) or not _CONTAINER_ID.fullmatch(value) for value in approved):
        raise DockerOrphanCleanupError("Approved container IDs must be canonical IDs.")
    if len(approved) != len(set(approved)):
        raise DockerOrphanCleanupError("Approved container IDs must be unique.")

    candidates = {}
    execution_ids = set()
    for candidate in plan.candidates:
        if not isinstance(candidate, ReconciliationCandidate):
            raise DockerOrphanCleanupError("Plan contains an unsupported candidate record.")
        if (not isinstance(candidate.container_id, str)
                or not _CONTAINER_ID.fullmatch(candidate.container_id)
                or not isinstance(candidate.execution_id, str)
                or not _EXECUTION_ID.fullmatch(candidate.execution_id)
                or isinstance(candidate.age_seconds, bool)
                or not isinstance(candidate.age_seconds, int)
                or candidate.age_seconds < stale_after_seconds):
            raise DockerOrphanCleanupError("Plan contains a malformed or non-stale candidate.")
        if candidate.container_id in candidates:
            raise DockerOrphanCleanupError("Plan contains duplicate container IDs.")
        if candidate.execution_id in execution_ids:
            raise DockerOrphanCleanupError("Plan contains duplicate execution IDs.")
        candidates[candidate.container_id] = candidate
        execution_ids.add(candidate.execution_id)
    if not set(approved).issubset(candidates):
        raise DockerOrphanCleanupError("Approval includes a container outside the reviewed plan.")

    removed: list[str] = []
    skipped: list[str] = []
    for container_id in approved:
        candidate = candidates[container_id]
        try:
            fresh = backend.inspect(container_id)
        except Exception as exc:
            return DockerOrphanCleanupReport(
                daemon_id, tuple(removed), tuple(skipped), container_id,
                "fresh_inventory_failed:" + type(exc).__name__,
            )
        if not isinstance(fresh, ContainerInventoryItem):
            skipped.append(container_id)
            return DockerOrphanCleanupReport(
                daemon_id, tuple(removed), tuple(skipped), None, "container_missing_or_uninspectable",
            )
        def still_matches(item: ContainerInventoryItem | None) -> bool:
            if not isinstance(item, ContainerInventoryItem):
                return False
            labels = item.labels
            return (
                item.container_id == container_id
                and item.daemon_id == daemon_id
                and isinstance(labels, Mapping)
                and labels.get(APP_LABEL) == "true"
                and labels.get("com.furniturepro.ai-developer.namespace") == APP_NAMESPACE
                and labels.get(EXECUTION_LABEL) == candidate.execution_id
                and isinstance(item.state, str)
                and item.state in {"exited", "dead"}
                and not isinstance(item.finished_at, bool)
                and isinstance(item.finished_at, int)
                and 0 <= item.finished_at <= now_epoch - stale_after_seconds
            )

        if not still_matches(fresh):
            skipped.append(container_id)
            return DockerOrphanCleanupReport(
                daemon_id, tuple(removed), tuple(skipped), None, "fresh_inventory_no_longer_matches_plan",
            )
        try:
            approved_now = before_remove(candidate)
        except Exception as exc:
            return DockerOrphanCleanupReport(
                daemon_id, tuple(removed), tuple(skipped), container_id,
                "approval_recheck_failed:" + type(exc).__name__,
            )
        if approved_now is not True:
            skipped.append(container_id)
            return DockerOrphanCleanupReport(
                daemon_id, tuple(removed), tuple(skipped), None, "exact_approval_not_confirmed",
            )
        if getattr(backend, "daemon_id", None) != daemon_id:
            return DockerOrphanCleanupReport(
                daemon_id, tuple(removed), tuple(skipped), container_id, "daemon_identity_changed_before_remove",
            )
        try:
            # Approval/journal verification may take time. Re-inspect after it,
            # immediately before mutation, to reject state or label changes.
            latest = backend.inspect(container_id)
        except Exception as exc:
            return DockerOrphanCleanupReport(
                daemon_id, tuple(removed), tuple(skipped), container_id,
                "pre_remove_recheck_failed:" + type(exc).__name__,
            )
        if not still_matches(latest):
            skipped.append(container_id)
            return DockerOrphanCleanupReport(
                daemon_id, tuple(removed), tuple(skipped), None, "inventory_changed_before_remove",
            )
        if getattr(backend, "daemon_id", None) != daemon_id:
            return DockerOrphanCleanupReport(
                daemon_id, tuple(removed), tuple(skipped), container_id,
                "daemon_identity_changed_immediately_before_remove",
            )
        try:
            backend.remove(container_id, float(timeout_seconds))
            remaining = backend.inspect(container_id)
        except Exception as exc:
            return DockerOrphanCleanupReport(
                daemon_id, tuple(removed), tuple(skipped), container_id,
                "remove_or_confirmation_failed:" + type(exc).__name__,
            )
        if remaining is not None:
            return DockerOrphanCleanupReport(
                daemon_id, tuple(removed), tuple(skipped), container_id,
                "removal_not_confirmed",
            )
        removed.append(container_id)
        try:
            audit_recorded = after_remove(candidate)
        except Exception as exc:
            return DockerOrphanCleanupReport(
                daemon_id, tuple(removed), tuple(skipped), container_id,
                "removal_confirmed_but_audit_failed:" + type(exc).__name__,
            )
        if audit_recorded is not True:
            return DockerOrphanCleanupReport(
                daemon_id, tuple(removed), tuple(skipped), container_id,
                "removal_confirmed_but_audit_not_confirmed",
            )

    return DockerOrphanCleanupReport(
        daemon_id, tuple(removed), tuple(skipped), None, "approved_cleanup_confirmed",
    )
