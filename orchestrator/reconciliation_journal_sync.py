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

_WORKER_ID = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$")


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
    # Validate caller metadata even for an empty plan. Without this guard, no
    # per-record journal.claim() call occurs and malformed worker/time/lease
    # values would be silently accepted as a successful no-op.
    if not isinstance(worker_id, str) or not _WORKER_ID.fullmatch(worker_id):
        raise RecoveryJournalError("Invalid recovery worker ID.")
    if (isinstance(now_epoch, bool) or not isinstance(now_epoch, int)
            or not 0 <= now_epoch <= 2**63 - 1):
        raise RecoveryJournalError("now_epoch must be a non-negative signed 64-bit integer.")
    if (isinstance(lease_seconds, bool) or not isinstance(lease_seconds, int)
            or not 30 <= lease_seconds <= 3600):
        raise RecoveryJournalError("lease_seconds must be between 30 and 3600.")
    if not isinstance(plan.daemon_id, str) or not plan.daemon_id.strip():
        raise RecoveryJournalError("A pinned Docker daemon identity is required.")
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
                skipped.append(execution_id)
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
