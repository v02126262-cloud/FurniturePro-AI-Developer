"""Read-only diagnostic comparison of Docker recovery journals.

This is an audit aid only. It never writes either database and never grants
Docker lifecycle authorization. The two SQLite files do not share a snapshot.
"""
from __future__ import annotations

from contextlib import ExitStack
from dataclasses import dataclass

from .docker_create_attempt_journal import (
    DockerCreateAttemptError,
    SQLiteDockerCreateAttemptJournal,
)
from .docker_create_attempt_observations import (
    DockerCreateObservationError,
    SQLiteDockerCreateObservationJournal,
)


@dataclass(frozen=True)
class DockerJournalAuditIssue:
    code: str
    attempt_id: str
    detail: str


@dataclass(frozen=True)
class DockerJournalAuditReport:
    intent_count: int
    resolution_count: int
    observation_count: int
    issues: tuple[DockerJournalAuditIssue, ...]
    diagnostic_only: bool = True
    cross_database_atomicity: bool = False


def audit_docker_recovery_journals(
    base: SQLiteDockerCreateAttemptJournal,
    observations: SQLiteDockerCreateObservationJournal,
) -> DockerJournalAuditReport:
    """Compare journals using independent SELECT-only transactions.

    The caller must provide exclusive use of both journal connections for the
    full duration of this call. Each journal owns its own read-only snapshot;
    the two databases do not share an atomic snapshot.
    """
    if not isinstance(base, SQLiteDockerCreateAttemptJournal):
        raise TypeError("base must be a SQLiteDockerCreateAttemptJournal")
    if not isinstance(observations, SQLiteDockerCreateObservationJournal):
        raise TypeError("observations must be a SQLiteDockerCreateObservationJournal")

    # ExitStack guarantees that a successfully opened first snapshot is closed
    # if opening the second fails, and attempts both cleanups if either fails.
    with ExitStack() as snapshots:
        snapshots.enter_context(base.audit_snapshot())
        snapshots.enter_context(observations.audit_snapshot())
        return _audit_journal_snapshots(base, observations)


def _audit_journal_snapshots(
    base: SQLiteDockerCreateAttemptJournal,
    observations: SQLiteDockerCreateObservationJournal,
) -> DockerJournalAuditReport:
    """Compare records while both journal-owned read snapshots are active."""
    issues: list[DockerJournalAuditIssue] = [
        DockerJournalAuditIssue(
            "cross_database_snapshot_inconclusive",
            "<all>",
            "The journals were read in independent SQLite snapshots; cross-database atomic consistency cannot be established.",
        )
    ]
    intent_ids = base.list_intent_ids_for_audit()
    resolution_ids = base.list_resolution_ids_for_audit()
    observation_entries = observations.read_all_for_audit()

    intents: dict[str, object] = {}
    for attempt_id in intent_ids:
        try:
            intent = base.get_intent(attempt_id)
            if intent is None:
                raise DockerCreateAttemptError("intent disappeared during audit")
            intents[attempt_id] = intent
        except (DockerCreateAttemptError, ValueError, TypeError) as exc:
            issues.append(DockerJournalAuditIssue(
                "corrupt_intent",
                attempt_id if isinstance(attempt_id, str) else "<invalid>",
                str(exc)[:512],
            ))

    resolutions: set[str] = set()
    for attempt_id in resolution_ids:
        if not isinstance(attempt_id, str):
            issues.append(DockerJournalAuditIssue(
                "corrupt_resolution", "<invalid>", "Invalid attempt ID"
            ))
            continue
        resolutions.add(attempt_id)
        try:
            if attempt_id not in intents:
                raise DockerCreateAttemptError("resolution has no valid base intent")
            if base.get_resolution(attempt_id) is None:
                raise DockerCreateAttemptError("resolution disappeared during audit")
        except (DockerCreateAttemptError, ValueError, TypeError) as exc:
            issues.append(DockerJournalAuditIssue(
                "corrupt_resolution", attempt_id, str(exc)[:512]
            ))

    valid_observation_attempts: set[str] = set()
    valid_observation_count = 0
    for raw_attempt_id, item, validation_error in observation_entries:
        attempt_id = raw_attempt_id if isinstance(raw_attempt_id, str) else "<invalid>"
        try:
            if item is None:
                raise DockerCreateObservationError(validation_error or "Invalid observation.")
            valid_observation_count += 1
            valid_observation_attempts.add(item.attempt_id)
            intent = intents.get(item.attempt_id)
            if intent is None:
                issues.append(DockerJournalAuditIssue(
                    "orphan_observation", item.attempt_id,
                    "Observation has no valid corresponding base create intent.",
                ))
            elif item.observed_at < intent.created_at:
                issues.append(DockerJournalAuditIssue(
                    "timestamp_before_intent", item.attempt_id,
                    "Observation timestamp predates immutable create intent.",
                ))
        except (DockerCreateObservationError, ValueError, TypeError, KeyError) as exc:
            issues.append(DockerJournalAuditIssue(
                "corrupt_observation", attempt_id, str(exc)[:512]
            ))

    for attempt_id in sorted(resolutions):
        if attempt_id in valid_observation_attempts:
            issues.append(DockerJournalAuditIssue(
                "resolution_observation_unverified", attempt_id,
                "A valid observation exists for this attempt, but the journals have no stable event reference; semantic correlation cannot be proven.",
            ))
        else:
            issues.append(DockerJournalAuditIssue(
                "resolution_without_observation", attempt_id,
                "No valid observation exists for this attempt; older resolutions may predate the supplemental journal.",
            ))

    return DockerJournalAuditReport(
        intent_count=len(intent_ids),
        resolution_count=len(resolution_ids),
        observation_count=valid_observation_count,
        issues=tuple(issues),
    )
