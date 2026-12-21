"""Idempotently ingest validated GitHub issue tasks into an explicit SQLite queue.

This module does not claim issues, change GitHub state, or execute tasks.
"""
from __future__ import annotations

from dataclasses import dataclass
import hashlib
import re

from .github_issue_source import IssueBatch, IssueTask, RejectedIssue
from .task_contract import TaskSpec
from .task_queue import QueueError, SQLiteTaskQueue

DEFAULT_REPOSITORY = "v02126262-cloud/FurniturePro-AI-Developer"
_REPOSITORY = re.compile(r"^[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+$")


@dataclass(frozen=True)
class IngestionConflict:
    issue_number: int
    reason: str


@dataclass(frozen=True)
class IngestionReport:
    added: tuple[int, ...]
    already_present: tuple[int, ...]
    conflicts: tuple[IngestionConflict, ...]
    rejected: tuple[RejectedIssue, ...]


def repository_task_id(repository: str, issue_number: int) -> str:
    """Return the deterministic repository-scoped GitHub issue task ID."""
    if not isinstance(repository, str) or not _REPOSITORY.fullmatch(repository):
        raise ValueError("repository must be a plain owner/name identifier.")
    if (not isinstance(issue_number, int) or isinstance(issue_number, bool)
            or issue_number < 1):
        raise ValueError("issue_number must be a positive integer.")
    digest = hashlib.sha256(repository.lower().encode("utf-8")).hexdigest()[:12]
    return f"gh-{digest}-{issue_number}"


def ingest_issue_batch(
    batch: IssueBatch,
    queue: SQLiteTaskQueue,
    repository: str = DEFAULT_REPOSITORY,
) -> IngestionReport:
    """Insert valid issues once, scoped to their repository.

    The default repository retains its historical gh-<number> IDs so an
    existing local queue remains usable. Other repositories receive stable
    namespaced IDs matching the PostgreSQL identity algorithm. A legacy
    unscoped collision is reported for manual review rather than guessed.
    """
    if not isinstance(batch, IssueBatch):
        raise TypeError("batch must be an IssueBatch.")
    if not isinstance(queue, SQLiteTaskQueue):
        raise TypeError("queue must be an SQLiteTaskQueue.")
    if not isinstance(repository, str) or not _REPOSITORY.fullmatch(repository):
        raise ValueError("repository must be a plain owner/name identifier.")

    is_default_repository = repository.lower() == DEFAULT_REPOSITORY.lower()
    added: list[int] = []
    present: list[int] = []
    conflicts: list[IngestionConflict] = []

    for issue in batch.accepted:
        if (
            not isinstance(issue, IssueTask)
            or not isinstance(issue.issue_number, int)
            or isinstance(issue.issue_number, bool)
            or issue.issue_number < 1
            or not isinstance(issue.title, str)
            or not isinstance(issue.task, TaskSpec)
            or not isinstance(issue.html_url, str)
            or issue.html_url != (
                f"https://github.com/{repository}/issues/{issue.issue_number}"
            )
        ):
            issue_number = (
                issue.issue_number
                if isinstance(issue, IssueTask)
                and isinstance(issue.issue_number, int)
                and not isinstance(issue.issue_number, bool)
                else 0
            )
            conflicts.append(IngestionConflict(
                issue_number,
                "Issue identity or URL does not match the configured repository.",
            ))
            continue

        legacy_task_id = f"gh-{issue.issue_number}"
        task_id = (
            legacy_task_id
            if is_default_repository
            else repository_task_id(repository, issue.issue_number)
        )

        existing = queue.get(task_id)
        if existing is None and not is_default_repository:
            legacy = queue.get(legacy_task_id)
            if legacy is not None:
                conflicts.append(IngestionConflict(
                    issue.issue_number,
                    "An unscoped legacy task ID already exists; its source repository cannot be proven. Manual review is required.",
                ))
                continue

        if existing is not None:
            if existing.spec == issue.task:
                present.append(issue.issue_number)
            else:
                conflicts.append(IngestionConflict(
                    issue.issue_number,
                    "Stored task differs from the current issue body; manual review is required.",
                ))
            continue

        try:
            queue.enqueue(task_id, {
                "project": issue.task.project,
                "task": issue.task.task,
                "allowed_paths": list(issue.task.allowed_paths),
                "required_capabilities": list(issue.task.required_capabilities),
                "required_roles": list(issue.task.required_roles),
                "priority": issue.task.priority,
            })
        except QueueError as exc:
            # Concurrent intake can observe no row before one process wins
            # the unique-key insert. Re-read the winner instead of reporting
            # an identical payload as a false conflict.
            try:
                winner = queue.get(task_id)
            except QueueError:
                winner = None
            if winner is not None and winner.spec == issue.task:
                present.append(issue.issue_number)
            else:
                conflicts.append(IngestionConflict(issue.issue_number, str(exc)))
        else:
            added.append(issue.issue_number)

    return IngestionReport(
        added=tuple(added),
        already_present=tuple(present),
        conflicts=tuple(conflicts),
        rejected=batch.rejected,
    )
