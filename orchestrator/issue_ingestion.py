"""Idempotently ingest validated GitHub issue tasks into an explicit SQLite queue.

This module does not claim issues, change GitHub state, or execute tasks.
"""
from __future__ import annotations

from dataclasses import dataclass

from .github_issue_source import IssueBatch, RejectedIssue
from .task_queue import QueueError, SQLiteTaskQueue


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


def ingest_issue_batch(batch: IssueBatch, queue: SQLiteTaskQueue) -> IngestionReport:
    """Insert valid issues once; never rewrite a task already stored under its issue ID."""
    if not isinstance(batch, IssueBatch):
        raise TypeError("batch must be an IssueBatch.")
    if not isinstance(queue, SQLiteTaskQueue):
        raise TypeError("queue must be an SQLiteTaskQueue.")

    added: list[int] = []
    present: list[int] = []
    conflicts: list[IngestionConflict] = []
    for issue in batch.accepted:
        task_id = f"gh-{issue.issue_number}"
        existing = queue.get(task_id)
        if existing is not None:
            expected = issue.task
            actual = existing.spec
            if actual == expected:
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
            })
        except QueueError as exc:
            conflicts.append(IngestionConflict(issue.issue_number, str(exc)))
        else:
            added.append(issue.issue_number)

    return IngestionReport(
        added=tuple(added),
        already_present=tuple(present),
        conflicts=tuple(conflicts),
        rejected=batch.rejected,
    )
