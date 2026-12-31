"""Read-only diagnostic comparison of Docker recovery journals.

This is an audit aid only. It never writes either database and never grants
Docker lifecycle authorization. The two SQLite files do not share a snapshot.
"""
from __future__ import annotations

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


def _restore_audit_connection_state(
    base_db: object,
    observations_db: object,
    base_query_only: int,
    observations_query_only: int,
    *,
    rollback_base: bool = False,
    rollback_observations: bool = False,
) -> None:
    """Close audit-owned transactions and attempt both setting restores."""
    try:
        if rollback_observations and observations_db.in_transaction:
            observations_db.rollback()
    finally:
        try:
            if rollback_base and base_db.in_transaction:
                base_db.rollback()
        finally:
            try:
                observations_db.execute(
                    f"PRAGMA query_only={int(bool(observations_query_only))}"
                )
            finally:
                base_db.execute(f"PRAGMA query_only={int(bool(base_query_only))}")


def audit_docker_recovery_journals(
    base: SQLiteDockerCreateAttemptJournal,
    observations: SQLiteDockerCreateObservationJournal,
) -> DockerJournalAuditReport:
    """Compare journals using independent SELECT-only transactions.

    The caller must provide exclusive use of both journal connections for the
    full duration of this call. The idle-transaction preflight is fail-closed,
    but it is not a cross-thread lock and cannot prevent another user of the
    same connection from racing the audit's PRAGMA/BEGIN/cleanup sequence.
    """
    if not isinstance(base, SQLiteDockerCreateAttemptJournal):
        raise TypeError("base must be a SQLiteDockerCreateAttemptJournal")
    if not isinstance(observations, SQLiteDockerCreateObservationJournal):
        raise TypeError("observations must be a SQLiteDockerCreateObservationJournal")

    # This function temporarily owns both connections. Never interfere with
    # a caller transaction already in progress.
    if base._db.in_transaction or observations._db.in_transaction:
        raise RuntimeError("recovery journal audit requires idle SQLite connections")

    # Enforce SQLite query-only mode for the duration of this audit. Preserve
    # caller settings and use independent snapshots (not a shared DB snapshot).
    base_query_only = base._db.execute("PRAGMA query_only").fetchone()[0]
    observations_query_only = observations._db.execute("PRAGMA query_only").fetchone()[0]
    try:
        base._db.execute("PRAGMA query_only=ON")
        observations._db.execute("PRAGMA query_only=ON")
    except Exception:
        _restore_audit_connection_state(
            base._db, observations._db, base_query_only, observations_query_only
        )
        raise

    # Deferred read transactions provide stable per-file reads, not a shared
    # cross-database snapshot. Always close owned transactions and restore
    # both connection settings, even if one cleanup operation itself fails.
    base_transaction_owned = False
    observations_transaction_owned = False
    try:
        base._db.execute("BEGIN")
        base_transaction_owned = True
        observations._db.execute("BEGIN")
        observations_transaction_owned = True
    except Exception:
        _restore_audit_connection_state(
            base._db, observations._db, base_query_only, observations_query_only,
            rollback_base=base_transaction_owned,
            rollback_observations=observations_transaction_owned,
        )
        raise

    try:
        issues: list[DockerJournalAuditIssue] = []
        intent_rows = base._db.execute(
            "SELECT attempt_id FROM docker_create_attempts ORDER BY attempt_id"
        ).fetchall()
        resolution_rows = base._db.execute(
            "SELECT attempt_id FROM docker_create_attempt_resolutions ORDER BY attempt_id"
        ).fetchall()
        observation_rows = observations._db.execute(
            "SELECT * FROM docker_create_attempt_observations ORDER BY observed_at, observation_id"
        ).fetchall()

        intents: dict[str, object] = {}
        for row in intent_rows:
            attempt_id = row["attempt_id"]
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
        for row in resolution_rows:
            attempt_id = row["attempt_id"]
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
        for row in observation_rows:
            raw_attempt_id = row["attempt_id"]
            attempt_id = raw_attempt_id if isinstance(raw_attempt_id, str) else "<invalid>"
            try:
                item = observations._from_row(row)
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

        for attempt_id in sorted(resolutions - valid_observation_attempts):
            issues.append(DockerJournalAuditIssue(
                "resolution_without_observation", attempt_id,
                "Audit gap only: older resolutions may predate the supplemental observation journal.",
            ))

        return DockerJournalAuditReport(
            intent_count=len(intent_rows),
            resolution_count=len(resolution_rows),
            observation_count=valid_observation_count,
            issues=tuple(issues),
        )
    finally:
        _restore_audit_connection_state(
            base._db, observations._db, base_query_only, observations_query_only,
            rollback_base=base_transaction_owned,
            rollback_observations=observations_transaction_owned,
        )
