"""PostgreSQL atomic run persistence fenced by the current queue generation."""
from __future__ import annotations

from datetime import datetime, timezone
import json
from typing import Any, Callable

from .agents import Phase, ROLE_CATALOG, Role, WorkflowState
from .dispatcher import Artifact, Assignment, TaskRun, validate_run_snapshot
from .storage import (
    RunStoreError, _artifact_data, _assignments_data, _json,
    _spec_data, _stored_spec_matches, _workflow_data,
)
from .task_contract import TaskSpec
from .storage_interfaces import FencedRunStore


def _utc(value: datetime | None) -> datetime:
    moment = value or datetime.now(timezone.utc)
    if not isinstance(moment, datetime) or moment.tzinfo is None:
        raise RunStoreError("Lease verification time must be timezone-aware.")
    return moment.astimezone(timezone.utc)


def _claim_fields(claim: Any) -> tuple[str, str, int]:
    task_id = getattr(claim, "task_id", None)
    worker_id = getattr(claim, "worker_id", None)
    generation = getattr(claim, "lease_generation", None)
    expiry = getattr(claim, "lease_until", None)
    if (not isinstance(task_id, str) or not task_id.strip()
            or not isinstance(worker_id, str) or not worker_id.strip()
            or not isinstance(generation, int) or isinstance(generation, bool)
            or generation < 1 or not isinstance(expiry, str) or not expiry.strip()):
        raise RunStoreError("A valid portable claim identity is required.")
    try:
        parsed = datetime.fromisoformat(expiry)
    except ValueError as exc:
        raise RunStoreError("Claim expiry must be an ISO-8601 timestamp.") from exc
    if parsed.tzinfo is None:
        raise RunStoreError("Claim expiry must be timezone-aware.")
    return task_id, worker_id, generation


class PostgreSQLFencedRunStore:
    """Persist run snapshots/artifacts only under a live exact-generation claim.

    The caller supplies a DB-API connection factory. Queue-row locking, immutable
    artifact checks, and run writes all occur on the same connection/transaction.
    """

    def __init__(self, connection_factory: Callable[[], Any]):
        if not callable(connection_factory):
            raise RunStoreError("An explicit PostgreSQL connection factory is required.")
        self._connection_factory = connection_factory

    def _connect(self):
        try:
            connection = self._connection_factory()
        except Exception as exc:
            raise RunStoreError(
                f"Could not connect to PostgreSQL run store: {type(exc).__name__}"
            ) from exc

        def close_after_validation_failure():
            try:
                close = getattr(connection, "close", None)
                if callable(close):
                    close()
            except Exception:
                pass

        try:
            cursor_factory = getattr(connection, "cursor", None)
            autocommit = getattr(connection, "autocommit", False)
        except Exception as exc:
            close_after_validation_failure()
            raise RunStoreError(
                f"Could not validate PostgreSQL run-store connection: {type(exc).__name__}"
            ) from exc
        if not callable(cursor_factory):
            close_after_validation_failure()
            raise RunStoreError("Connection factory must return a DB-API connection.")
        if autocommit:
            close_after_validation_failure()
            raise RunStoreError(
                "PostgreSQL fenced run-store connections must have autocommit disabled."
            )
        return connection

    def load(self, task_id: str) -> TaskRun | None:
        """Load and validate a durable run snapshot and its immutable artifacts."""
        if not isinstance(task_id, str) or not task_id.strip():
            raise RunStoreError("A non-empty task ID is required.")
        connection = None
        cursor = None
        try:
            connection = self._connect()
            cursor = connection.cursor()
            # Both reads must observe one MVCC snapshot. Under READ COMMITTED a
            # writer committing between these SELECTs could mix an old run row
            # with a newer artifact set and produce an impossible TaskRun.
            cursor.execute(
                "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY"
            )
            cursor.execute(
                "SELECT task_id,spec_json,workflow_json,assignments_json "
                "FROM task_runs WHERE task_id=%s",
                (task_id,),
            )
            row = cursor.fetchone()
            if row is None:
                connection.commit()
                return None
            spec_data = json.loads(row[1])
            workflow_data = json.loads(row[2])
            assignments_data = json.loads(row[3])
            cursor.execute(
                "SELECT artifact_id,task_id,role,kind,content,phase "
                "FROM artifacts WHERE task_id=%s ORDER BY artifact_id",
                (task_id,),
            )
            artifact_rows = cursor.fetchall()
            artifacts = tuple(
                Artifact(
                    artifact_id=item[0], task_id=item[1], role=Role(item[2]),
                    kind=item[3], content=item[4], phase=Phase(item[5]),
                )
                for item in artifact_rows
            )
            # SQL row order is not the in-memory append order. Reconstruct the
            # canonical role/output order so a durable round-trip is identical.
            role_order = {item.role: index for index, item in enumerate(ROLE_CATALOG)}
            output_order = {
                item.role: {kind: index for index, kind in enumerate(item.required_outputs)}
                for item in ROLE_CATALOG
            }
            artifacts = tuple(sorted(
                artifacts,
                key=lambda item: (
                    role_order[item.role], output_order[item.role][item.kind],
                ),
            ))
            run = TaskRun(
                task_id=row[0],
                spec=TaskSpec(
                    task=spec_data["task"], project=spec_data["project"],
                    allowed_paths=tuple(spec_data["allowed_paths"]),
                    required_capabilities=tuple(spec_data.get("required_capabilities", ())),
                    required_roles=tuple(spec_data.get("required_roles", ())),
                    priority=spec_data.get("priority", 0),
                ),
                workflow=WorkflowState(
                    phase=Phase(workflow_data["phase"]),
                    human_plan_approved=workflow_data["human_plan_approved"],
                    human_implementation_approved=workflow_data["human_implementation_approved"],
                    qa_passed=workflow_data["qa_passed"],
                    independent_review_passed=workflow_data["independent_review_passed"],
                    human_final_accepted=workflow_data["human_final_accepted"],
                    history=tuple(workflow_data["history"]),
                ),
                assignments=tuple(
                    Assignment(Role(item["role"]), Phase(item["phase"]))
                    for item in assignments_data
                ),
                artifacts=artifacts,
            )
            validate_run_snapshot(run)
            connection.commit()
            return run
        except RunStoreError:
            if connection is not None:
                try:
                    connection.rollback()
                except Exception:
                    pass
            raise
        except Exception as exc:
            if connection is not None:
                try:
                    connection.rollback()
                except Exception:
                    pass
            raise RunStoreError(
                f"Could not load PostgreSQL task run: {type(exc).__name__}"
            ) from exc
        finally:
            if cursor is not None:
                try:
                    cursor.close()
                except Exception:
                    pass
            if connection is not None:
                connection.close()

    def save_if_claim_owned(self, run: TaskRun, claim, *, now: datetime | None = None) -> None:
        if not isinstance(run, TaskRun):
            raise RunStoreError("save_if_claim_owned() requires a TaskRun.")
        try:
            validate_run_snapshot(run)
        except Exception as exc:
            raise RunStoreError("TaskRun failed persistence-boundary validation.") from exc
        task_id, worker_id, generation = _claim_fields(claim)
        if task_id != run.task_id:
            raise RunStoreError("Lease claim task ID does not match the run.")
        requested = _utc(now) if now is not None else None

        spec_json = _json(_spec_data(run.spec))
        workflow_json = _json(_workflow_data(run.workflow))
        assignments_json = _json(_assignments_data(run.assignments))
        incoming = {item["artifact_id"]: item for item in
                    (_artifact_data(item) for item in run.artifacts)}
        if len(incoming) != len(run.artifacts):
            raise RunStoreError("A task run contains duplicate artifact IDs.")

        connection = None
        cursor = None
        try:
            connection = self._connect()
            cursor = connection.cursor()
            cursor.execute(
                """SELECT status,worker_id,lease_until,lease_generation
                   FROM queued_tasks WHERE task_id=%s FOR UPDATE""",
                (task_id,),
            )
            queue_row = cursor.fetchone()
            if (queue_row is None or queue_row[0] != "claimed"
                    or queue_row[1] != worker_id or queue_row[3] != generation):
                raise RunStoreError(
                    "The exact lease generation is no longer current; run state was not saved."
                )
            if requested is None:
                # The queue row is locked; use the authoritative database clock
                # rather than the worker's potentially skewed local clock.
                cursor.execute(
                    """SELECT lease_until > clock_timestamp()
                       FROM queued_tasks WHERE task_id=%s AND status='claimed'
                         AND worker_id=%s AND lease_generation=%s""",
                    (task_id, worker_id, generation),
                )
                lease_live = cursor.fetchone()
                if lease_live is None or lease_live[0] is not True:
                    raise RunStoreError(
                        "The queue lease expired; run state was not saved."
                    )
            else:
                lease_until = queue_row[2]
                if isinstance(lease_until, str):
                    lease_until = datetime.fromisoformat(lease_until)
                if (not isinstance(lease_until, datetime) or lease_until.tzinfo is None
                        or lease_until.astimezone(timezone.utc) <= requested):
                    raise RunStoreError("The queue lease expired; run state was not saved.")

            cursor.execute(
                "SELECT spec_json,assignments_json FROM task_runs WHERE task_id=%s FOR UPDATE",
                (task_id,),
            )
            existing = cursor.fetchone()
            if existing is None:
                cursor.execute(
                    "INSERT INTO task_runs(task_id,spec_json,workflow_json,assignments_json) "
                    "VALUES(%s,%s,%s,%s)",
                    (task_id, spec_json, workflow_json, assignments_json),
                )
            else:
                if not _stored_spec_matches(existing[0], run.spec) or existing[1] != assignments_json:
                    raise RunStoreError(
                        "A saved task's specification and assignments are immutable."
                    )
                cursor.execute(
                    "UPDATE task_runs SET workflow_json=%s WHERE task_id=%s",
                    (workflow_json, task_id),
                )

            cursor.execute(
                """SELECT artifact_id,task_id,role,kind,content,phase
                   FROM artifacts WHERE task_id=%s ORDER BY artifact_id""",
                (task_id,),
            )
            stored_rows = cursor.fetchall()
            stored = {
                row[0]: {
                    "artifact_id": row[0], "task_id": row[1], "role": row[2],
                    "kind": row[3], "content": row[4], "phase": row[5],
                }
                for row in stored_rows
            }
            if not set(stored).issubset(incoming):
                raise RunStoreError("Saved artifacts cannot be removed from a task run.")
            for artifact_id, data in stored.items():
                if incoming[artifact_id] != data:
                    raise RunStoreError(f"Saved artifact {artifact_id} is immutable.")
            for artifact_id, data in incoming.items():
                if artifact_id not in stored:
                    cursor.execute(
                        """INSERT INTO artifacts(
                               artifact_id,task_id,role,kind,content,phase
                           ) VALUES(%s,%s,%s,%s,%s,%s)""",
                        (data["artifact_id"], data["task_id"], data["role"],
                         data["kind"], data["content"], data["phase"]),
                    )
            # Recheck with the database clock immediately before commit. The
            # queue row remains locked, so a reclaim cannot pass this writer.
            cursor.execute(
                """SELECT lease_until > clock_timestamp()
                   FROM queued_tasks WHERE task_id=%s AND status='claimed'
                     AND worker_id=%s AND lease_generation=%s""",
                (task_id, worker_id, generation),
            )
            lease_live = cursor.fetchone()
            if lease_live is None or lease_live[0] is not True:
                raise RunStoreError(
                    "The queue lease expired during persistence; run state was rolled back."
                )
            connection.commit()
        except Exception as exc:
            if connection is not None:
                try:
                    connection.rollback()
                except Exception:
                    pass
            if isinstance(exc, RunStoreError):
                raise
            raise RunStoreError(
                f"Could not atomically save PostgreSQL task run: {type(exc).__name__}"
            ) from exc
        finally:
            if cursor is not None:
                try:
                    cursor.close()
                except Exception:
                    pass
            if connection is not None:
                connection.close()
