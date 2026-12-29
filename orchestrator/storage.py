"""Explicit SQLite persistence for task runs and append-only artifacts.

Nothing opens a database automatically. Callers must construct SQLiteRunStore
with an explicit path and close it when finished.
"""
from __future__ import annotations

from pathlib import Path
from datetime import datetime, timedelta, timezone
import json
import sqlite3
import uuid
from typing import Any

from .agents import Phase, Role, WorkflowState
from .dispatcher import Artifact, Assignment, TaskRun
from .task_contract import TaskSpec

SCHEMA_VERSION = 4


class RunStoreError(ValueError):
    """Raised when persisted run history is invalid or would be overwritten."""


def _json(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def _spec_data(spec: TaskSpec) -> dict[str, Any]:
    return {"task": spec.task, "project": spec.project, "allowed_paths": list(spec.allowed_paths)}


def _workflow_data(state: WorkflowState) -> dict[str, Any]:
    return {
        "phase": state.phase.value,
        "human_plan_approved": state.human_plan_approved,
        "human_implementation_approved": state.human_implementation_approved,
        "qa_passed": state.qa_passed,
        "independent_review_passed": state.independent_review_passed,
        "human_final_accepted": state.human_final_accepted,
        "history": list(state.history),
    }


def _assignments_data(assignments: tuple[Assignment, ...]) -> list[dict[str, str]]:
    return [{"role": item.role.value, "phase": item.phase.value} for item in assignments]


def _artifact_data(item: Artifact) -> dict[str, str | None]:
    return {
        "artifact_id": item.artifact_id,
        "task_id": item.task_id,
        "role": item.role.value,
        "kind": item.kind,
        "content": item.content,
        "phase": item.phase.value,
        "execution_id": item.execution_id,
        "request_revision": item.request_revision,
        "attempt_id": item.attempt_id,
        "provider_id": item.provider_id,
        "model_id": item.model_id,
    }


class SQLiteRunStore:
    """Small local run-history store with transactional, append-only artifacts."""

    def __init__(self, db_path: str | Path):
        if not isinstance(db_path, (str, Path)) or not str(db_path).strip():
            raise RunStoreError("An explicit non-empty SQLite database path is required.")
        self.db_path = str(db_path)
        try:
            self._connection = sqlite3.connect(self.db_path)
            self._connection.row_factory = sqlite3.Row
            self._connection.execute("PRAGMA foreign_keys = ON")
            self._connection.execute("PRAGMA busy_timeout = 5000")
            self._initialize()
        except (sqlite3.Error, OSError) as exc:
            raise RunStoreError(f"Could not open run history database: {exc}") from exc

    def _initialize(self) -> None:
        version = self._connection.execute("PRAGMA user_version").fetchone()[0]
        if version > SCHEMA_VERSION:
            raise RunStoreError(
                f"Database schema {version} is newer than supported schema {SCHEMA_VERSION}."
            )
        if version == 0:
            self._connection.executescript(
                """
                CREATE TABLE task_runs (
                    task_id TEXT PRIMARY KEY,
                    spec_json TEXT NOT NULL,
                    workflow_json TEXT NOT NULL,
                    assignments_json TEXT NOT NULL
                );
                CREATE TABLE artifacts (
                    artifact_id TEXT PRIMARY KEY,
                    task_id TEXT NOT NULL REFERENCES task_runs(task_id) ON DELETE RESTRICT,
                    role TEXT NOT NULL,
                    kind TEXT NOT NULL,
                    content TEXT NOT NULL,
                    phase TEXT NOT NULL
                );
                CREATE INDEX artifacts_task_id_idx ON artifacts(task_id);
                CREATE UNIQUE INDEX artifacts_task_role_kind_uq
                    ON artifacts(task_id, role, kind);
                CREATE TRIGGER artifacts_no_update
                BEFORE UPDATE ON artifacts
                BEGIN
                    SELECT RAISE(ABORT, 'saved artifacts are immutable');
                END;
                CREATE TRIGGER artifacts_no_delete
                BEFORE DELETE ON artifacts
                BEGIN
                    SELECT RAISE(ABORT, 'saved artifacts are immutable');
                END;
                PRAGMA user_version = 2;
                """
            )
        elif version == 1:
            # Upgrade existing run stores in place; conflicting legacy identities
            # abort the migration rather than silently discarding artifacts.
            try:
                with self._connection:
                    self._connection.execute(
                        "CREATE UNIQUE INDEX artifacts_task_role_kind_uq "
                        "ON artifacts(task_id, role, kind)"
                    )
                    self._connection.executescript(
                        """
                        CREATE TRIGGER artifacts_no_update
                        BEFORE UPDATE ON artifacts
                        BEGIN
                            SELECT RAISE(ABORT, 'saved artifacts are immutable');
                        END;
                        CREATE TRIGGER artifacts_no_delete
                        BEFORE DELETE ON artifacts
                        BEGIN
                            SELECT RAISE(ABORT, 'saved artifacts are immutable');
                        END;
                        """
                    )
                    self._connection.execute("PRAGMA user_version = 2")
            except sqlite3.IntegrityError as exc:
                raise RunStoreError(
                    "Legacy artifacts contain duplicate task/role/kind identities; migration stopped."
                ) from exc

        # Schema v3 adds durable execution lineage. Historical rows are
        # deliberately left without identities; only newly inserted runs get one.
        version = self._connection.execute("PRAGMA user_version").fetchone()[0]
        if version == 2:
            try:
                with self._connection:
                    # DDL must participate in one explicit transaction so a
                    # trigger/index failure cannot leave a partial v3 schema.
                    self._connection.execute("BEGIN IMMEDIATE")
                    self._connection.execute("""
                        CREATE TABLE task_run_execution_identity (
                            task_id TEXT PRIMARY KEY
                                REFERENCES task_runs(task_id) ON DELETE RESTRICT,
                            execution_id TEXT NOT NULL UNIQUE,
                            created_at TEXT NOT NULL,
                            identity_version INTEGER NOT NULL CHECK(identity_version = 1)
                        )
                    """)
                    self._connection.execute("""
                        CREATE TRIGGER task_run_execution_identity_no_update
                        BEFORE UPDATE ON task_run_execution_identity
                        BEGIN
                            SELECT RAISE(ABORT, 'task run execution identities are immutable');
                        END
                    """)
                    self._connection.execute("""
                        CREATE TRIGGER task_run_execution_identity_no_delete
                        BEFORE DELETE ON task_run_execution_identity
                        BEGIN
                            SELECT RAISE(ABORT, 'task run execution identities are immutable');
                        END
                    """)
                    self._connection.execute("PRAGMA user_version = 3")
            except sqlite3.Error as exc:
                raise RunStoreError(
                    f"Could not migrate run history schema from v2 to v3: {type(exc).__name__}"
                ) from exc

        version = self._connection.execute("PRAGMA user_version").fetchone()[0]
        if version == 3:
            try:
                with self._connection:
                    self._connection.execute("BEGIN IMMEDIATE")
                    columns = {
                        row["name"] for row in self._connection.execute(
                            "PRAGMA table_info(artifacts)"
                        )
                    }
                    for name in (
                        "execution_id", "request_revision", "attempt_id",
                        "provider_id", "model_id",
                    ):
                        if name not in columns:
                            self._connection.execute(
                                f"ALTER TABLE artifacts ADD COLUMN {name} TEXT"
                            )
                    self._connection.execute("PRAGMA user_version = 4")
            except sqlite3.Error as exc:
                raise RunStoreError(
                    f"Could not migrate run history schema from v3 to v4: {type(exc).__name__}"
                ) from exc

    def save(self, run: TaskRun) -> None:
        """Atomically persist state; existing artifact rows can never be changed or removed."""
        if not isinstance(run, TaskRun):
            raise RunStoreError("save() requires a TaskRun.")
        spec_json = _json(_spec_data(run.spec))
        assignments_json = _json(_assignments_data(run.assignments))
        workflow_json = _json(_workflow_data(run.workflow))
        incoming = {item.artifact_id: _artifact_data(item) for item in run.artifacts}
        if len(incoming) != len(run.artifacts):
            raise RunStoreError("A task run contains duplicate artifact IDs.")

        try:
            with self._connection:
                existing = self._connection.execute(
                    "SELECT spec_json, assignments_json FROM task_runs WHERE task_id = ?",
                    (run.task_id,),
                ).fetchone()
                if existing is None:
                    self._connection.execute(
                        "INSERT INTO task_runs VALUES (?, ?, ?, ?)",
                        (run.task_id, spec_json, workflow_json, assignments_json),
                    )
                    execution_id = uuid.uuid4().hex
                    created_at = datetime.now(timezone.utc).isoformat()
                    self._connection.execute(
                        "INSERT INTO task_run_execution_identity "
                        "(task_id, execution_id, created_at, identity_version) VALUES (?, ?, ?, 1)",
                        (run.task_id, execution_id, created_at),
                    )
                    identity = self._connection.execute(
                        "SELECT execution_id FROM task_run_execution_identity WHERE task_id = ?",
                        (run.task_id,),
                    ).fetchone()
                    if identity is None or identity["execution_id"] != execution_id:
                        raise RunStoreError("Execution identity read-back verification failed.")
                else:
                    if existing["spec_json"] != spec_json or existing["assignments_json"] != assignments_json:
                        raise RunStoreError("A saved task's specification and assignments are immutable.")
                    self._connection.execute(
                        "UPDATE task_runs SET workflow_json = ? WHERE task_id = ?",
                        (workflow_json, run.task_id),
                    )

                stored_rows = self._connection.execute(
                    "SELECT artifact_id, task_id, role, kind, content, phase, execution_id, request_revision, attempt_id, provider_id, model_id FROM artifacts WHERE task_id = ?",
                    (run.task_id,),
                ).fetchall()
                stored = {
                    row["artifact_id"]: {
                        "artifact_id": row["artifact_id"], "task_id": row["task_id"],
                        "role": row["role"], "kind": row["kind"],
                        "content": row["content"], "phase": row["phase"],
                        "execution_id": row["execution_id"],
                        "request_revision": row["request_revision"],
                        "attempt_id": row["attempt_id"],
                        "provider_id": row["provider_id"], "model_id": row["model_id"],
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
                        self._connection.execute(
                            """INSERT INTO artifacts
                            (artifact_id,task_id,role,kind,content,phase,execution_id,
                             request_revision,attempt_id,provider_id,model_id)
                            VALUES (?,?,?,?,?,?,?,?,?,?,?)""",
                            (data["artifact_id"], data["task_id"], data["role"],
                             data["kind"], data["content"], data["phase"],
                             data["execution_id"], data["request_revision"],
                             data["attempt_id"], data["provider_id"], data["model_id"]),
                        )
        except sqlite3.Error as exc:
            raise RunStoreError(f"Could not save task run: {exc}") from exc

    def save_if_claim_owned(
        self, run: TaskRun, queue_database: str | Path, claim, *,
        now: datetime | None = None, worker_registration=None,
        worker_stale_after_seconds: int | None = None,
    ) -> None:
        """Atomically persist only while the exact lease and optional worker generation remain current."""
        from .task_queue import LeaseClaim
        if not isinstance(run, TaskRun) or not isinstance(claim, LeaseClaim):
            raise RunStoreError("A TaskRun and LeaseClaim are required.")
        if claim.task_id != run.task_id:
            raise RunStoreError("Lease claim task ID does not match the run.")
        if Path(self.db_path).expanduser().resolve() != Path(queue_database).expanduser().resolve():
            raise RunStoreError("Queue and run stores must share the same SQLite database for atomic lease fencing.")
        moment = now or datetime.now(timezone.utc)
        if not isinstance(moment, datetime) or moment.tzinfo is None:
            raise RunStoreError("Lease verification time must be timezone-aware.")
        stamp = moment.astimezone(timezone.utc)
        try:
            self._connection.execute("BEGIN IMMEDIATE")
            row = self._connection.execute(
                "SELECT status,worker_id,lease_until,lease_generation FROM queued_tasks WHERE task_id=?",
                (run.task_id,),
            ).fetchone()
            if row is None or row["status"] != "claimed" or row["worker_id"] != claim.worker_id or row["lease_generation"] != claim.lease_generation:
                raise RunStoreError("The exact lease generation is no longer current; run state was not saved.")
            try:
                lease = datetime.fromisoformat(row["lease_until"]) if row["lease_until"] else None
            except (TypeError, ValueError) as exc:
                raise RunStoreError("The queue lease timestamp is invalid; run state was not saved.") from exc
            if lease is None or lease.tzinfo is None or lease.astimezone(timezone.utc) <= stamp:
                raise RunStoreError("The queue lease expired; run state was not saved.")
            if worker_registration is not None:
                worker_id = getattr(worker_registration, "worker_id", None)
                generation = getattr(worker_registration, "generation", None)
                if (worker_id != claim.worker_id
                        or not isinstance(generation, int)
                        or isinstance(generation, bool) or generation < 1
                        or not isinstance(worker_stale_after_seconds, int)
                        or isinstance(worker_stale_after_seconds, bool)
                        or not 15 <= worker_stale_after_seconds <= 86_400):
                    raise RunStoreError("A valid Worker Fleet registration and stale timeout are required for fenced persistence.")
                presence = self._connection.execute(
                    "SELECT generation,state,last_seen_at FROM worker_presence WHERE worker_id=?",
                    (worker_id,),
                ).fetchone()
                cutoff = (
                    datetime.now(timezone.utc)
                    - timedelta(seconds=worker_stale_after_seconds)
                ).isoformat()
                if (presence is None or presence["generation"] != generation
                        or presence["state"] != "active"
                        or presence["last_seen_at"] <= cutoff):
                    raise RunStoreError(
                        "Worker Fleet registration was superseded or stale; run state was not saved."
                    )
            self.save(run)
        except RunStoreError:
            if self._connection.in_transaction:
                self._connection.rollback()
            raise
        except sqlite3.Error as exc:
            if self._connection.in_transaction:
                self._connection.rollback()
            raise RunStoreError(
                f"Could not persist task run under its fenced lease: {type(exc).__name__}"
            ) from exc
        except Exception:
            if self._connection.in_transaction:
                self._connection.rollback()
            raise

    def save_if_lease_owned(
        self, run: TaskRun, queue_database: str | Path, worker_id: str,
        *, now: datetime | None = None,
    ) -> None:
        """Atomically verify a live queue claim and persist run state in the same SQLite file."""
        if not isinstance(run, TaskRun):
            raise RunStoreError("save_if_lease_owned() requires a TaskRun.")
        if not isinstance(worker_id, str) or not worker_id.strip():
            raise RunStoreError("A non-empty worker ID is required for fenced persistence.")
        if not isinstance(queue_database, (str, Path)) or not str(queue_database).strip():
            raise RunStoreError("An explicit queue database path is required for fenced persistence.")
        if Path(self.db_path).expanduser().resolve() != Path(queue_database).expanduser().resolve():
            raise RunStoreError("Queue and run stores must share the same SQLite database for atomic lease fencing.")
        moment = now or datetime.now(timezone.utc)
        if not isinstance(moment, datetime) or moment.tzinfo is None:
            raise RunStoreError("Lease verification time must be timezone-aware.")
        stamp = moment.astimezone(timezone.utc)
        try:
            self._connection.execute("BEGIN IMMEDIATE")
            row = self._connection.execute(
                "SELECT status,worker_id,lease_until FROM queued_tasks WHERE task_id=?",
                (run.task_id,),
            ).fetchone()
            if row is None:
                raise RunStoreError("The queue claim does not exist in the shared database.")
            if row["status"] != "claimed" or row["worker_id"] != worker_id:
                raise RunStoreError("The worker no longer owns the queue claim; run state was not saved.")
            try:
                lease = datetime.fromisoformat(row["lease_until"]) if row["lease_until"] else None
            except (TypeError, ValueError) as exc:
                raise RunStoreError("The queue lease timestamp is invalid; run state was not saved.") from exc
            if lease is None or lease.tzinfo is None or lease.astimezone(timezone.utc) <= stamp:
                raise RunStoreError("The queue lease expired; run state was not saved.")
            # save() uses this same connection. Its transaction commits the claim
            # check and run/artifact writes together under the IMMEDIATE lock.
            self.save(run)
        except RunStoreError:
            if self._connection.in_transaction:
                self._connection.rollback()
            raise
        except sqlite3.Error as exc:
            if self._connection.in_transaction:
                self._connection.rollback()
            raise RunStoreError(
                f"Could not persist task run under its lease: {type(exc).__name__}"
            ) from exc
        except Exception:
            if self._connection.in_transaction:
                self._connection.rollback()
            raise

    def get_execution_id(self, task_id: str) -> str | None:
        """Return the persisted lineage ID, or None for a legacy unidentified run."""
        try:
            row = self._connection.execute(
                "SELECT execution_id FROM task_run_execution_identity WHERE task_id = ?",
                (task_id,),
            ).fetchone()
            return None if row is None else row["execution_id"]
        except sqlite3.Error as exc:
            raise RunStoreError(
                f"Could not read task execution identity: {type(exc).__name__}"
            ) from exc

    def load(self, task_id: str) -> TaskRun | None:
        """Load a run and its artifacts, returning None when the ID is unknown."""
        try:
            row = self._connection.execute(
                "SELECT * FROM task_runs WHERE task_id = ?", (task_id,)
            ).fetchone()
            if row is None:
                return None
            spec_data = json.loads(row["spec_json"])
            workflow_data = json.loads(row["workflow_json"])
            assignments_data = json.loads(row["assignments_json"])
            artifact_rows = self._connection.execute(
                "SELECT * FROM artifacts WHERE task_id = ? ORDER BY rowid", (task_id,)
            ).fetchall()
            spec = TaskSpec(
                task=spec_data["task"], project=spec_data["project"],
                allowed_paths=tuple(spec_data["allowed_paths"]),
            )
            workflow = WorkflowState(
                phase=Phase(workflow_data["phase"]),
                human_plan_approved=workflow_data["human_plan_approved"],
                human_implementation_approved=workflow_data["human_implementation_approved"],
                qa_passed=workflow_data["qa_passed"],
                independent_review_passed=workflow_data["independent_review_passed"],
                human_final_accepted=workflow_data["human_final_accepted"],
                history=tuple(workflow_data["history"]),
            )
            assignments = tuple(
                Assignment(Role(item["role"]), Phase(item["phase"]))
                for item in assignments_data
            )
            artifacts = tuple(
                Artifact(
                    artifact_id=item["artifact_id"], task_id=item["task_id"],
                    role=Role(item["role"]), kind=item["kind"], content=item["content"],
                    phase=Phase(item["phase"]),
                    execution_id=item["execution_id"],
                    request_revision=item["request_revision"],
                    attempt_id=item["attempt_id"],
                    provider_id=item["provider_id"],
                    model_id=item["model_id"],
                )
                for item in artifact_rows
            )
            return TaskRun(task_id, spec, workflow, assignments, artifacts)
        except (sqlite3.Error, ValueError, KeyError, TypeError, json.JSONDecodeError) as exc:
            raise RunStoreError(f"Could not load task run: {exc}") from exc

    def close(self) -> None:
        self._connection.close()

    def __enter__(self) -> "SQLiteRunStore":
        return self

    def __exit__(self, exc_type: Any, exc: Any, traceback: Any) -> None:
        self.close()
