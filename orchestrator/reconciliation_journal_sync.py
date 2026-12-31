"""Bridge dry-run Docker reconciliation plans into the durable audit journal.

No Docker calls are made here. Candidates and rejections are recorded exactly
once; a completed journal entry means "audit decision persisted", not "cleaned".
"""
from __future__ import annotations

from dataclasses import dataclass
import hashlib
import json
import re

from orchestrator.docker_orphan_reconciliation import DockerReconciliationPlan
from orchestrator.execution_recovery_journal import (
    RecoveryJournalError, SQLiteDockerRecoveryJournal,
)


@dataclass(frozen=True)
class JournalSyncResult:
    recorded_candidates: tuple[str, ...]
    recorded_rejections: tuple[str, ...]
    skipped: tuple[str, ...]
    blocked: tuple[str, ...]
    plan_fingerprint: str


def journal_reconciliation_plan(
    journal: SQLiteDockerRecoveryJournal,
    plan: DockerReconciliationPlan,
    *,
    worker_id: str,
    now_epoch: int,
    lease_seconds: int = 300,
) -> JournalSyncResult:
    """Persist plan evidence under exclusive, durable per-execution claims."""
    if not isinstance(journal, SQLiteDockerRecoveryJournal):
        raise RecoveryJournalError("A SQLite recovery journal is required.")
    if not isinstance(plan, DockerReconciliationPlan) or plan.dry_run is not True or plan.actions:
        raise RecoveryJournalError("Only an action-free dry-run reconciliation plan can be journaled.")
    canonical = {
        "daemon_id": plan.daemon_id,
        "candidates": [
            {"container_id": x.container_id, "execution_id": x.execution_id,
             "age_seconds": x.age_seconds, "reason": x.reason}
            for x in plan.candidates
        ],
        "rejected": [
            {"container_id": x.container_id, "reason": x.reason}
            for x in plan.rejected
        ],
    }
    fingerprint = hashlib.sha256(json.dumps(
        canonical, sort_keys=True, separators=(",", ":"), ensure_ascii=True,
    ).encode("utf-8")).hexdigest()
    recorded_candidates: list[str] = []
    recorded_rejections: list[str] = []
    skipped: list[str] = []
    blocked: list[str] = []

    records = [
        (candidate.execution_id, candidate.container_id, "candidate_recorded",
         {"daemon_id": plan.daemon_id, "plan_fingerprint": fingerprint,
          "age_seconds": candidate.age_seconds, "reason": candidate.reason})
        for candidate in plan.candidates
    ]
    for rejection in plan.rejected:
        # Rejections have no trusted execution label; derive an isolated stable
        # audit identity from daemon + full container ID + rejection reason.
        raw_container_id = rejection.container_id
        synthetic_id = "rejected-" + hashlib.sha256(
            f"{plan.daemon_id}:{raw_container_id}:{rejection.reason}".encode()
        ).hexdigest()
        # The journal schema deliberately accepts only canonical Docker IDs.
        # For malformed/untrusted IDs, use a deterministic surrogate as the
        # journal key and preserve the original value only as bounded evidence.
        journal_container_id = (
            raw_container_id
            if isinstance(raw_container_id, str)
            and re.fullmatch(r"[0-9a-f]{64}", raw_container_id)
            else hashlib.sha256(
                ("untrusted-container-id:" + repr(raw_container_id)).encode("utf-8")
            ).hexdigest()
        )
        records.append((
            synthetic_id, journal_container_id, "rejected_recorded",
            {"daemon_id": plan.daemon_id, "plan_fingerprint": fingerprint,
             "reported_container_id": str(raw_container_id)[:256],
             "reason": rejection.reason},
        ))

    for execution_id, container_id, event_type, payload in records:
        claim = None
        try:
            claim = journal.claim(
                execution_id, container_id, worker_id,
                now_epoch=now_epoch, lease_seconds=lease_seconds,
            )
            if claim is None:
                execution = journal.get_execution(execution_id)
                if execution is None or execution.container_id != container_id:
                    blocked.append(execution_id)
                    continue
                if execution.status == "blocked":
                    blocked.append(execution_id)
                    continue
                if execution.status == "completed":
                    history = journal.events(execution_id)
                    evidence = next(
                        (event for event in reversed(history)
                         if event.event_type == event_type),
                        None,
                    )
                    completion = history[-1] if history else None
                    expected_evidence_key = journal._event_key(
                        execution_id, execution.generation, event_type,
                    )
                    expected_completion_key = journal._event_key(
                        execution_id, execution.generation, "completed",
                    )
                    if (
                        completion is not None
                        and completion.event_type == "completed"
                        and completion.idempotency_key == expected_completion_key
                        and completion.container_id == container_id
                        and completion.payload.get("generation") == execution.generation
                        and evidence is not None
                        and evidence.idempotency_key == expected_evidence_key
                        and evidence.container_id == container_id
                        and evidence.payload == payload
                    ):
                        skipped.append(execution_id)
                    else:
                        blocked.append(execution_id)
                    continue
                if (execution.status == "reserved"
                        and execution.lease_until is not None
                        and execution.lease_until > now_epoch):
                    skipped.append(execution_id)
                    continue
                blocked.append(execution_id)
                continue
            journal.record(claim, event_type, payload=payload, now_epoch=now_epoch)
            journal.finish(claim, outcome="completed", now_epoch=now_epoch,
                           reason="dry-run reconciliation evidence persisted")
            if event_type == "candidate_recorded":
                recorded_candidates.append(execution_id)
            else:
                recorded_rejections.append(payload["reported_container_id"])
        except Exception:
            blocked.append(execution_id)
            if claim is not None:
                try:
                    journal.finish(claim, outcome="blocked", now_epoch=now_epoch,
                                   reason="journal synchronization failed")
                except Exception:
                    pass
    return JournalSyncResult(
        tuple(recorded_candidates), tuple(recorded_rejections),
        tuple(skipped), tuple(blocked), fingerprint,
    )

def journal_docker_lease_reconciliation_plan(
    journal: SQLiteDockerRecoveryJournal,
    plan,
    *,
    worker_id: str,
    now_epoch: int,
    lease_seconds: int = 300,
) -> JournalSyncResult:
    """Persist queue-correlated Docker dry-run evidence under generation keys.

    The journal execution key is derived from task ID, worker ID, and both
    execution generations. This avoids conflating a reclaimed task's old
    stopped container with a later attempt that reuses the same task ID.
    """
    from orchestrator.docker_execution_reconciliation import (
        DockerLeaseReconciliationPlan,
    )

    if not isinstance(journal, SQLiteDockerRecoveryJournal):
        raise RecoveryJournalError("A SQLite recovery journal is required.")
    if (not isinstance(plan, DockerLeaseReconciliationPlan)
            or plan.dry_run is not True or plan.actions):
        raise RecoveryJournalError("Only an action-free queue-correlated dry-run plan can be journaled.")
    if not isinstance(plan.plan_fingerprint, str) or not re.fullmatch(r"[0-9a-f]{64}", plan.plan_fingerprint):
        raise RecoveryJournalError("A canonical reconciliation plan fingerprint is required.")
    if not isinstance(now_epoch, int) or isinstance(now_epoch, bool) or now_epoch < 0:
        raise RecoveryJournalError("now_epoch must be a non-negative integer.")
    if not isinstance(lease_seconds, int) or isinstance(lease_seconds, bool) or not 30 <= lease_seconds <= 3600:
        raise RecoveryJournalError("lease_seconds must be between 30 and 3600.")

    recorded_candidates: list[str] = []
    recorded_rejections: list[str] = []
    skipped: list[str] = []
    blocked: list[str] = []

    records = []
    for candidate in plan.candidates:
        identity = (
            f"{candidate.task_id}\0{candidate.worker_id}\0"
            f"{candidate.lease_generation}\0{candidate.worker_registration_generation}"
        )
        execution_key = "docker-" + hashlib.sha256(identity.encode("utf-8")).hexdigest()
        payload = {
            "daemon_id": plan.daemon_id,
            "plan_fingerprint": plan.plan_fingerprint,
            "container_id": candidate.container_id,
            "container_created_at": candidate.created_at,
            "container_age_seconds": candidate.age_seconds,
            "task_id": candidate.task_id,
            "worker_id": candidate.worker_id,
            "container_lease_generation": candidate.lease_generation,
            "container_worker_registration_generation": candidate.worker_registration_generation,
            "current_task_generation": candidate.current_task_generation,
            "current_worker_generation": candidate.current_worker_generation,
            "current_worker_state": candidate.current_worker_state,
            "worker_heartbeat_fresh": candidate.worker_heartbeat_fresh,
            "reason": candidate.reason,
        }
        records.append((execution_key, candidate.container_id, "candidate_recorded", payload, candidate.task_id))

    for rejection in plan.rejected:
        raw_id = rejection.container_id
        safe_id = (
            raw_id if isinstance(raw_id, str) and re.fullmatch(r"[0-9a-f]{64}", raw_id)
            else hashlib.sha256(("untrusted-container-id:" + repr(raw_id)).encode("utf-8")).hexdigest()
        )
        execution_key = "rejected-" + hashlib.sha256(
            f"{plan.daemon_id}:{raw_id}:{rejection.reason}:{plan.plan_fingerprint}".encode("utf-8")
        ).hexdigest()
        payload = {
            "daemon_id": plan.daemon_id,
            "plan_fingerprint": plan.plan_fingerprint,
            "reported_container_id": str(raw_id)[:256],
            "reason": rejection.reason,
        }
        records.append((execution_key, safe_id, "rejected_recorded", payload, str(raw_id)[:256]))

    for execution_key, container_id, event_type, payload, reported_id in records:
        claim = None
        try:
            claim = journal.claim(
                execution_key, container_id, worker_id,
                now_epoch=now_epoch, lease_seconds=lease_seconds,
            )
            if claim is None:
                # A missing claim can mean an active reservation, a completed
                # replay, or a previously blocked execution. Distinguish them
                # from the append-only evidence instead of treating every case
                # as an idempotent success.
                execution = journal.get_execution(execution_key)
                if execution is None:
                    blocked.append(execution_key)
                    continue
                if execution.status == "blocked":
                    blocked.append(execution_key)
                    continue
                if execution.status == "completed":
                    history = journal.events(execution_key)
                    matching_evidence = next(
                        (event for event in reversed(history)
                         if event.event_type == event_type),
                        None,
                    )
                    completed_event = history[-1] if history else None
                    expected_evidence_key = journal._event_key(
                        execution_key, execution.generation, event_type,
                    )
                    expected_completion_key = journal._event_key(
                        execution_key, execution.generation, "completed",
                    )
                    if (
                        completed_event is not None
                        and completed_event.event_type == "completed"
                        and completed_event.idempotency_key == expected_completion_key
                        and completed_event.container_id == container_id
                        and completed_event.payload.get("generation") == execution.generation
                        and matching_evidence is not None
                        and matching_evidence.idempotency_key == expected_evidence_key
                        and matching_evidence.container_id == container_id
                        and matching_evidence.payload == payload
                    ):
                        skipped.append(execution_key)
                    else:
                        # Same generation identity but different or incomplete
                        # terminal evidence is a conflict, not a harmless replay.
                        blocked.append(execution_key)
                    continue
                if (execution.status == "reserved"
                        and execution.lease_until is not None
                        and execution.lease_until > now_epoch):
                    # Another writer still owns a live reservation. Do not
                    # write concurrently or claim that its work is complete.
                    skipped.append(execution_key)
                    continue
                # An expired reservation should have been reclaimable. If the
                # claim was unavailable, fail closed rather than assume safety.
                blocked.append(execution_key)
                continue
            journal.record(claim, event_type, payload=payload, now_epoch=now_epoch)
            journal.finish(
                claim, outcome="completed", now_epoch=now_epoch,
                reason="queue-correlated dry-run evidence persisted",
            )
            if event_type == "candidate_recorded":
                recorded_candidates.append(reported_id)
            else:
                recorded_rejections.append(reported_id)
        except Exception:
            blocked.append(execution_key)
            if claim is not None:
                try:
                    journal.finish(
                        claim, outcome="blocked", now_epoch=now_epoch,
                        reason="queue-correlated journal synchronization failed",
                    )
                except Exception:
                    pass

    return JournalSyncResult(
        tuple(recorded_candidates), tuple(recorded_rejections),
        tuple(skipped), tuple(blocked), plan.plan_fingerprint,
    )

