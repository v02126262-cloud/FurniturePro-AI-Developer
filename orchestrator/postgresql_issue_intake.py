"""Transactional, idempotent GitHub issue intake for PostgreSQL.

The normalized task digest, source identity, queue row, and enqueue event are
committed together. This module never claims tasks or invokes a provider.
"""
from __future__ import annotations

from datetime import datetime
import hashlib
import json
import re
from typing import Any, Callable

from .github_issue_source import IssueBatch, IssueTask
from .issue_ingestion import IngestionConflict, IngestionReport, repository_task_id
from .postgresql_task_queue import PostgreSQLTaskQueue, _utc
from .task_queue import QueueError, _encode_spec
from .task_contract import TaskSpec, parse_task

_REPOSITORY = re.compile(r"^[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+$")


class PostgreSQLIssueIntakeError(RuntimeError):
    """Raised when durable source identity or queue state is inconsistent."""


class PostgreSQLIssueIntake:
    """Persist validated issue identity and its queue task atomically."""

    def __init__(self, connection_factory: Callable[[], Any]):
        if not callable(connection_factory):
            raise PostgreSQLIssueIntakeError(
                "An explicit PostgreSQL connection factory is required."
            )
        self._connection_factory = connection_factory

    @staticmethod
    def _identity(repository: str, issue_number: int) -> str:
        return repository_task_id(repository, issue_number)

    @staticmethod
    def _digest(spec) -> tuple[str, str]:
        encoded = _encode_spec(spec)
        return encoded, hashlib.sha256(encoded.encode("utf-8")).hexdigest()

    def ingest(self, batch: IssueBatch, repository: str, *,
               now: datetime | None = None) -> IngestionReport:
        if not isinstance(batch, IssueBatch):
            raise TypeError("batch must be an IssueBatch.")
        if not isinstance(repository, str) or not _REPOSITORY.fullmatch(repository):
            raise PostgreSQLIssueIntakeError(
                "repository must be a plain owner/name identifier."
            )
        stamp = _utc(now)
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

            task_id = self._identity(repository, issue.issue_number)
            encoded, digest = self._digest(issue.task)
            connection = None
            try:
                connection = self._connection_factory()
                if not callable(getattr(connection, "cursor", None)):
                    raise PostgreSQLIssueIntakeError(
                        "Connection factory must return a DB-API connection."
                    )
                if getattr(connection, "autocommit", False):
                    raise PostgreSQLIssueIntakeError(
                        "PostgreSQL issue-intake connections must have autocommit disabled."
                    )
                cursor = connection.cursor()
                cursor.execute(
                    """INSERT INTO github_issue_intake(
                           repository,issue_number,content_sha256,task_id,
                           issue_title,issue_url,accepted_at
                       ) VALUES (%s,%s,%s,%s,%s,%s,%s)
                       ON CONFLICT DO NOTHING
                       RETURNING task_id,content_sha256""",
                    (repository, issue.issue_number, digest, task_id,
                     issue.title[:200], issue.html_url, stamp),
                )
                inserted = cursor.fetchone()

                if inserted is None:
                    cursor.execute(
                        """SELECT content_sha256,task_id FROM github_issue_intake
                           WHERE repository=%s AND issue_number=%s FOR UPDATE""",
                        (repository, issue.issue_number),
                    )
                    existing = cursor.fetchone()
                    if existing is None:
                        # DO NOTHING may have been triggered by the independent
                        # UNIQUE(task_id) constraint rather than the source key.
                        # That is a real identity collision, not a lost issue row.
                        connection.rollback()
                        conflicts.append(IngestionConflict(
                            issue.issue_number,
                            "The deterministic task ID is already bound to another intake source; manual review is required.",
                        ))
                        continue
                    if existing[0].strip() != digest:
                        connection.rollback()
                        conflicts.append(IngestionConflict(
                            issue.issue_number,
                            "Stored issue task differs from the current normalized body; manual review is required.",
                        ))
                        continue
                    cursor.execute(
                        "SELECT spec_json FROM queued_tasks WHERE task_id=%s",
                        (existing[1],),
                    )
                    queued = cursor.fetchone()
                    if queued is None or parse_task(json.loads(queued[0])) != issue.task:
                        raise PostgreSQLIssueIntakeError(
                            "Issue intake ledger and queue task are inconsistent; refusing silent repair."
                        )
                    connection.commit()
                    present.append(issue.issue_number)
                    continue

                cursor.execute(
                    """INSERT INTO queued_tasks(
                           task_id,spec_json,status,created_at,updated_at,
                           worker_id,lease_until,attempts,lease_generation,next_attempt_at
                       ) VALUES (%s,%s,'pending',%s,%s,NULL,NULL,0,0,NULL)""",
                    (task_id, encoded, stamp, stamp),
                )
                PostgreSQLTaskQueue._append_event(
                    cursor, task_id, "enqueued", "github-issue-intake",
                    stamp, None, "pending", 0, 0,
                )
                connection.commit()
                added.append(issue.issue_number)
            except Exception as exc:
                if connection is not None:
                    try:
                        connection.rollback()
                    except Exception:
                        pass
                if getattr(exc, "sqlstate", None) == "23505":
                    conflicts.append(IngestionConflict(
                        issue.issue_number,
                        "A queue task ID already exists outside this issue-intake record; manual review is required.",
                    ))
                    continue
                if isinstance(exc, PostgreSQLIssueIntakeError):
                    raise
                raise PostgreSQLIssueIntakeError(
                    f"Could not atomically ingest GitHub issue {issue.issue_number}: {type(exc).__name__}"
                ) from exc
            finally:
                if connection is not None:
                    connection.close()

        return IngestionReport(
            added=tuple(added),
            already_present=tuple(present),
            conflicts=tuple(conflicts),
            rejected=batch.rejected,
        )
