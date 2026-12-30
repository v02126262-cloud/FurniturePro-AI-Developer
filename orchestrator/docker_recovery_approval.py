"""Exact-target, expiring approval evidence for Docker recovery.

This module records human decisions only. It has no Docker backend and cannot
stop or remove containers.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import re
import sqlite3
import time

from .docker_execution_reconciliation import (
    RunningContainerAssessment,
    RunningContainerRecoveryPlan,
)

_CONTAINER_ID = re.compile(r"^[0-9a-f]{64}$")
_TASK_ID = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")
_WORKER_ID = re.compile(r"^[!-~]{1,100}$")
_DIGEST = re.compile(r"^[0-9a-f]{64}$")
_ACTOR_ID = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,99}$")



def _enable_wal_with_retry(connection: sqlite3.Connection, *, timeout_seconds: float = 10.0) -> None:
    """Retry SQLite's brief lock window while concurrent connections enable WAL."""
    deadline = time.monotonic() + timeout_seconds
    while True:
        try:
            connection.execute("PRAGMA journal_mode=WAL")
            return
        except sqlite3.OperationalError as exc:
            message = str(exc).lower()
            if not any(token in message for token in ("locked", "busy")) or time.monotonic() >= deadline:
                raise
            time.sleep(0.025)


class DockerRecoveryApprovalError(RuntimeError):
    """Raised when exact-target Docker recovery approval is invalid or absent."""


@dataclass(frozen=True)
class DockerRecoveryApprovalScope:
    daemon_id: str
    container_id: str
    task_id: str
    worker_id: str
    lease_generation: int
    worker_registration_generation: int
    plan_fingerprint: str
    container_state: str
    action: str
    scope_digest: str


@dataclass(frozen=True)
class DockerRecoveryApprovalRecord:
    approval_id: int
    scope_digest: str
    actor_id: str
    approved: bool
    decided_at: int
    expires_at: int


@dataclass(frozen=True)
class DockerRecoveryApprovalConsumption:
    approval_id: int
    scope_digest: str
    actor_id: str
    consumed_at: int


def _scope_payload(scope: DockerRecoveryApprovalScope) -> dict[str, object]:
    return {
        "daemon_id": scope.daemon_id,
        "container_id": scope.container_id,
        "task_id": scope.task_id,
        "worker_id": scope.worker_id,
        "lease_generation": scope.lease_generation,
        "worker_registration_generation": scope.worker_registration_generation,
        "plan_fingerprint": scope.plan_fingerprint,
        "container_state": scope.container_state,
        "action": scope.action,
    }


def _validate_scope(scope: DockerRecoveryApprovalScope) -> None:
    if not isinstance(scope, DockerRecoveryApprovalScope):
        raise DockerRecoveryApprovalError("An exact DockerRecoveryApprovalScope is required.")
    if (not isinstance(scope.daemon_id, str) or not scope.daemon_id.strip()
            or len(scope.daemon_id) > 256
            or any(ord(ch) < 33 or ord(ch) > 126 for ch in scope.daemon_id)):
        raise DockerRecoveryApprovalError("A canonical daemon identity is required.")
    if not isinstance(scope.container_id, str) or not _CONTAINER_ID.fullmatch(scope.container_id):
        raise DockerRecoveryApprovalError("A canonical full container ID is required.")
    if (not isinstance(scope.task_id, str) or not _TASK_ID.fullmatch(scope.task_id)
            or not isinstance(scope.worker_id, str) or not _WORKER_ID.fullmatch(scope.worker_id)):
        raise DockerRecoveryApprovalError("Canonical task and worker identities are required.")
    for name, value in (("lease_generation", scope.lease_generation),
                        ("worker_registration_generation", scope.worker_registration_generation)):
        if not isinstance(value, int) or isinstance(value, bool) or value < 1:
            raise DockerRecoveryApprovalError(f"{name} must be a positive integer.")
    if not isinstance(scope.plan_fingerprint, str) or not _DIGEST.fullmatch(scope.plan_fingerprint):
        raise DockerRecoveryApprovalError("A canonical recovery plan fingerprint is required.")
    if scope.container_state not in {"created", "running", "paused", "restarting"}:
        raise DockerRecoveryApprovalError("The recovery target is not in a supported live state.")
    if scope.action != "stop_remove":
        raise DockerRecoveryApprovalError("Only stop_remove approval scopes are supported.")
    expected = hashlib.sha256(json.dumps(
        _scope_payload(scope), sort_keys=True, separators=(",", ":"), ensure_ascii=True,
    ).encode("utf-8")).hexdigest()
    if scope.scope_digest != expected:
        raise DockerRecoveryApprovalError("Approval scope digest does not match its exact target fields.")


def build_docker_recovery_approval_scope(
    plan: RunningContainerRecoveryPlan,
    assessment: RunningContainerAssessment,
    *,
    action: str = "stop_remove",
) -> DockerRecoveryApprovalScope:
    """Bind a human decision to one approval-required target and exact plan."""
    if (not isinstance(plan, RunningContainerRecoveryPlan)
            or plan.dry_run is not True or plan.actions
            or plan.requires_explicit_approval is not True):
        raise DockerRecoveryApprovalError("An action-free approval-required recovery plan is required.")
    if not isinstance(assessment, RunningContainerAssessment) or assessment not in plan.approval_required:
        raise DockerRecoveryApprovalError("Only a recommendation present in this plan can be approved.")
    if action != "stop_remove":
        raise DockerRecoveryApprovalError("Only the separately reviewed stop_remove action is supported.")
    if (not isinstance(plan.daemon_id, str) or not plan.daemon_id.strip()
            or len(plan.daemon_id) > 256
            or any(ord(ch) < 33 or ord(ch) > 126 for ch in plan.daemon_id)):
        raise DockerRecoveryApprovalError("A canonical daemon identity is required.")
    if not _CONTAINER_ID.fullmatch(assessment.container_id):
        raise DockerRecoveryApprovalError("A canonical full container ID is required.")
    if not _TASK_ID.fullmatch(assessment.task_id) or not _WORKER_ID.fullmatch(assessment.worker_id):
        raise DockerRecoveryApprovalError("Canonical task and worker identities are required.")
    for name, value in (
        ("lease_generation", assessment.lease_generation),
        ("worker_registration_generation", assessment.worker_registration_generation),
    ):
        if not isinstance(value, int) or isinstance(value, bool) or value < 1:
            raise DockerRecoveryApprovalError(f"{name} must be a positive integer.")
    if not isinstance(plan.plan_fingerprint, str) or not _DIGEST.fullmatch(plan.plan_fingerprint):
        raise DockerRecoveryApprovalError("A canonical recovery plan fingerprint is required.")
    payload = {
        "daemon_id": plan.daemon_id,
        "container_id": assessment.container_id,
        "task_id": assessment.task_id,
        "worker_id": assessment.worker_id,
        "lease_generation": assessment.lease_generation,
        "worker_registration_generation": assessment.worker_registration_generation,
        "plan_fingerprint": plan.plan_fingerprint,
        "container_state": assessment.state,
        "action": action,
    }
    digest = hashlib.sha256(json.dumps(
        payload, sort_keys=True, separators=(",", ":"), ensure_ascii=True,
    ).encode("utf-8")).hexdigest()
    return DockerRecoveryApprovalScope(
        daemon_id=plan.daemon_id,
        container_id=assessment.container_id,
        task_id=assessment.task_id,
        worker_id=assessment.worker_id,
        lease_generation=assessment.lease_generation,
        worker_registration_generation=assessment.worker_registration_generation,
        plan_fingerprint=plan.plan_fingerprint,
        container_state=assessment.state,
        action=action,
        scope_digest=digest,
    )


def _epoch(value: datetime | None = None) -> int:
    moment = value or datetime.now(timezone.utc)
    if not isinstance(moment, datetime) or moment.tzinfo is None or moment.utcoffset() is None:
        raise DockerRecoveryApprovalError("Approval timestamps must be timezone-aware.")
    return int(moment.astimezone(timezone.utc).timestamp())


class SQLiteDockerRecoveryApprovalLedger:
    """Append-only exact-target approval decisions with bounded expiry."""

    def __init__(self, db_path: str | Path):
        if not isinstance(db_path, (str, Path)) or not str(db_path).strip():
            raise DockerRecoveryApprovalError("An explicit approval database path is required.")
        self.db_path = str(db_path)
        database_path = Path(db_path)
        preexisting_nonempty_file = (
            database_path.exists() and database_path.stat().st_size > 0
        )
        try:
            self._db = sqlite3.connect(self.db_path, timeout=10)
            self._db.row_factory = sqlite3.Row
            self._db.execute("PRAGMA busy_timeout=10000")
            _enable_wal_with_retry(self._db)
            self._db.execute("BEGIN IMMEDIATE")
            existing_objects = {
                row["name"] for row in self._db.execute(
                    "SELECT name FROM sqlite_master WHERE name NOT LIKE 'sqlite_%'"
                )
            }
            required_objects = {
                "docker_recovery_approval_events",
                "docker_recovery_approval_consumptions",
                "docker_recovery_approval_lookup_idx",
                "docker_recovery_approval_no_update",
                "docker_recovery_approval_no_delete",
                "docker_recovery_consumptions_no_update",
                "docker_recovery_consumptions_no_delete",
            }
            if preexisting_nonempty_file and not required_objects.issubset(existing_objects):
                raise DockerRecoveryApprovalError(
                    "Existing Docker recovery approval ledger has missing schema objects."
                )
            self._db.execute("""
                CREATE TABLE IF NOT EXISTS docker_recovery_approval_events (
                    approval_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    scope_digest TEXT NOT NULL,
                    daemon_id TEXT NOT NULL,
                    container_id TEXT NOT NULL,
                    task_id TEXT NOT NULL,
                    worker_id TEXT NOT NULL,
                    lease_generation INTEGER NOT NULL CHECK(lease_generation >= 1),
                    worker_registration_generation INTEGER NOT NULL CHECK(worker_registration_generation >= 1),
                    plan_fingerprint TEXT NOT NULL,
                    container_state TEXT NOT NULL,
                    action TEXT NOT NULL CHECK(action='stop_remove'),
                    actor_id TEXT NOT NULL,
                    approved INTEGER NOT NULL CHECK(approved IN (0,1)),
                    decided_at INTEGER NOT NULL,
                    expires_at INTEGER NOT NULL
                )
            """)
            self._db.execute(
                "CREATE INDEX IF NOT EXISTS docker_recovery_approval_lookup_idx "
                "ON docker_recovery_approval_events(scope_digest,approval_id)"
            )
            self._db.execute("""
                CREATE TABLE IF NOT EXISTS docker_recovery_approval_consumptions (
                    approval_id INTEGER PRIMARY KEY,
                    scope_digest TEXT NOT NULL,
                    actor_id TEXT NOT NULL,
                    consumed_at INTEGER NOT NULL
                )
            """)
            self._db.execute("""
                CREATE TRIGGER IF NOT EXISTS docker_recovery_consumptions_no_update
                BEFORE UPDATE ON docker_recovery_approval_consumptions
                BEGIN SELECT RAISE(ABORT, 'Docker recovery approval consumption is append-only'); END
            """)
            self._db.execute("""
                CREATE TRIGGER IF NOT EXISTS docker_recovery_consumptions_no_delete
                BEFORE DELETE ON docker_recovery_approval_consumptions
                BEGIN SELECT RAISE(ABORT, 'Docker recovery approval consumption is append-only'); END
            """)
            self._db.execute("""
                CREATE TRIGGER IF NOT EXISTS docker_recovery_approval_no_update
                BEFORE UPDATE ON docker_recovery_approval_events
                BEGIN SELECT RAISE(ABORT, 'Docker recovery approval ledger is append-only'); END
            """)
            self._db.execute("""
                CREATE TRIGGER IF NOT EXISTS docker_recovery_approval_no_delete
                BEFORE DELETE ON docker_recovery_approval_events
                BEGIN SELECT RAISE(ABORT, 'Docker recovery approval ledger is append-only'); END
            """)
            self._verify_schema()
            self._db.commit()
        except DockerRecoveryApprovalError:
            connection = getattr(self, "_db", None)
            if connection is not None:
                connection.rollback()
                connection.close()
            raise
        except (sqlite3.Error, OSError) as exc:
            connection = getattr(self, "_db", None)
            if connection is not None:
                connection.rollback()
                connection.close()
            raise DockerRecoveryApprovalError(
                f"Could not initialize Docker recovery approval ledger: {type(exc).__name__}"
            ) from exc


    @staticmethod
    def _normalize_schema_sql(sql: str | None) -> str:
        return " ".join((sql or "").lower().split()).rstrip(";")

    def _verify_schema(self) -> None:
        """Reject same-named SQLite objects whose definitions were weakened."""
        expected = {
            "docker_recovery_approval_events": """
                CREATE TABLE docker_recovery_approval_events (
                    approval_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    scope_digest TEXT NOT NULL,
                    daemon_id TEXT NOT NULL,
                    container_id TEXT NOT NULL,
                    task_id TEXT NOT NULL,
                    worker_id TEXT NOT NULL,
                    lease_generation INTEGER NOT NULL CHECK(lease_generation >= 1),
                    worker_registration_generation INTEGER NOT NULL CHECK(worker_registration_generation >= 1),
                    plan_fingerprint TEXT NOT NULL,
                    container_state TEXT NOT NULL,
                    action TEXT NOT NULL CHECK(action='stop_remove'),
                    actor_id TEXT NOT NULL,
                    approved INTEGER NOT NULL CHECK(approved IN (0,1)),
                    decided_at INTEGER NOT NULL,
                    expires_at INTEGER NOT NULL
                )
            """,
            "docker_recovery_approval_consumptions": """
                CREATE TABLE docker_recovery_approval_consumptions (
                    approval_id INTEGER PRIMARY KEY,
                    scope_digest TEXT NOT NULL,
                    actor_id TEXT NOT NULL,
                    consumed_at INTEGER NOT NULL
                )
            """,
            "docker_recovery_approval_lookup_idx": """
                CREATE INDEX docker_recovery_approval_lookup_idx
                ON docker_recovery_approval_events(scope_digest,approval_id)
            """,
            "docker_recovery_consumptions_no_update": """
                CREATE TRIGGER docker_recovery_consumptions_no_update
                BEFORE UPDATE ON docker_recovery_approval_consumptions
                BEGIN SELECT RAISE(ABORT, 'Docker recovery approval consumption is append-only'); END
            """,
            "docker_recovery_consumptions_no_delete": """
                CREATE TRIGGER docker_recovery_consumptions_no_delete
                BEFORE DELETE ON docker_recovery_approval_consumptions
                BEGIN SELECT RAISE(ABORT, 'Docker recovery approval consumption is append-only'); END
            """,
            "docker_recovery_approval_no_update": """
                CREATE TRIGGER docker_recovery_approval_no_update
                BEFORE UPDATE ON docker_recovery_approval_events
                BEGIN SELECT RAISE(ABORT, 'Docker recovery approval ledger is append-only'); END
            """,
            "docker_recovery_approval_no_delete": """
                CREATE TRIGGER docker_recovery_approval_no_delete
                BEFORE DELETE ON docker_recovery_approval_events
                BEGIN SELECT RAISE(ABORT, 'Docker recovery approval ledger is append-only'); END
            """,
        }
        rows = self._db.execute(
            "SELECT name,sql FROM sqlite_master WHERE name NOT LIKE 'sqlite_%'"
        ).fetchall()
        actual = {row["name"]: row["sql"] for row in rows}
        if set(actual) != set(expected):
            raise DockerRecoveryApprovalError(
                "Existing Docker recovery approval ledger has unexpected schema objects."
            )
        for name, expected_sql in expected.items():
            if self._normalize_schema_sql(actual[name]) != self._normalize_schema_sql(expected_sql):
                raise DockerRecoveryApprovalError(
                    f"Existing Docker recovery approval ledger has an incompatible definition: {name}."
                )

    def record_decision(
        self,
        scope: DockerRecoveryApprovalScope,
        actor_id: str,
        approved: bool,
        *,
        now: datetime | None = None,
        validity_seconds: int = 300,
    ) -> DockerRecoveryApprovalRecord:
        _validate_scope(scope)
        if not isinstance(actor_id, str) or not _ACTOR_ID.fullmatch(actor_id):
            raise DockerRecoveryApprovalError("A canonical approval actor ID is required.")
        if not isinstance(approved, bool):
            raise DockerRecoveryApprovalError("approved must be a boolean.")
        if (not isinstance(validity_seconds, int) or isinstance(validity_seconds, bool)
                or not 30 <= validity_seconds <= 900):
            raise DockerRecoveryApprovalError("Approval validity must be between 30 and 900 seconds.")
        decided_at = _epoch(now)
        expires_at = decided_at + validity_seconds if approved else decided_at
        try:
            with self._db:
                cursor = self._db.execute(
                    """INSERT INTO docker_recovery_approval_events(
                        scope_digest,daemon_id,container_id,task_id,worker_id,
                        lease_generation,worker_registration_generation,
                        plan_fingerprint,container_state,action,actor_id,approved,
                        decided_at,expires_at
                    ) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                    (
                        scope.scope_digest, scope.daemon_id, scope.container_id,
                        scope.task_id, scope.worker_id, scope.lease_generation,
                        scope.worker_registration_generation, scope.plan_fingerprint,
                        scope.container_state, scope.action, actor_id, int(approved),
                        decided_at, expires_at,
                    ),
                )
                row = self._db.execute(
                    "SELECT * FROM docker_recovery_approval_events WHERE approval_id=?",
                    (cursor.lastrowid,),
                ).fetchone()
            return self._record(row)
        except sqlite3.Error as exc:
            raise DockerRecoveryApprovalError(
                f"Could not persist Docker recovery approval: {type(exc).__name__}"
            ) from exc

    @staticmethod
    def _record(row: sqlite3.Row) -> DockerRecoveryApprovalRecord:
        return DockerRecoveryApprovalRecord(
            approval_id=row["approval_id"], scope_digest=row["scope_digest"],
            actor_id=row["actor_id"], approved=bool(row["approved"]),
            decided_at=row["decided_at"], expires_at=row["expires_at"],
        )

    def latest(self, scope: DockerRecoveryApprovalScope) -> DockerRecoveryApprovalRecord | None:
        _validate_scope(scope)
        try:
            row = self._db.execute(
                "SELECT * FROM docker_recovery_approval_events WHERE scope_digest=? "
                "ORDER BY approval_id DESC LIMIT 1", (scope.scope_digest,),
            ).fetchone()
            if row is None:
                return None
            expected_fields = (
                row["daemon_id"] == scope.daemon_id
                and row["container_id"] == scope.container_id
                and row["task_id"] == scope.task_id
                and row["worker_id"] == scope.worker_id
                and row["lease_generation"] == scope.lease_generation
                and row["worker_registration_generation"] == scope.worker_registration_generation
                and row["plan_fingerprint"] == scope.plan_fingerprint
                and row["container_state"] == scope.container_state
                and row["action"] == scope.action
            )
            if not expected_fields:
                raise DockerRecoveryApprovalError("Stored approval fields differ from the requested exact scope.")
            return self._record(row)
        except sqlite3.Error as exc:
            raise DockerRecoveryApprovalError(
                f"Could not read Docker recovery approval: {type(exc).__name__}"
            ) from exc

    def require_approved(
        self, scope: DockerRecoveryApprovalScope, *, now: datetime | None = None,
    ) -> DockerRecoveryApprovalRecord:
        record = self.latest(scope)
        moment = _epoch(now)
        if (record is None or not record.approved or record.expires_at <= moment):
            raise DockerRecoveryApprovalError(
                "A current, unexpired human approval for this exact daemon/container/generation scope is required."
            )
        consumed = self._db.execute(
            "SELECT 1 FROM docker_recovery_approval_consumptions WHERE approval_id=?",
            (record.approval_id,),
        ).fetchone()
        if consumed is not None:
            raise DockerRecoveryApprovalError("This approval has already been consumed.")
        return record

    def consume_approval(
        self, scope: DockerRecoveryApprovalScope, actor_id: str,
        *, now: datetime | None = None,
    ) -> DockerRecoveryApprovalConsumption:
        """Consume the latest exact approval once before a future action attempt.

        This is a durable one-time reservation only. It does not call Docker.
        If the process crashes after consumption, a fresh human approval is
        required rather than replaying the old decision.
        """
        _validate_scope(scope)
        if not isinstance(actor_id, str) or not _ACTOR_ID.fullmatch(actor_id):
            raise DockerRecoveryApprovalError("A canonical action actor ID is required.")
        moment = _epoch(now)
        try:
            self._db.execute("BEGIN IMMEDIATE")
            row = self._db.execute(
                "SELECT * FROM docker_recovery_approval_events WHERE scope_digest=? "
                "ORDER BY approval_id DESC LIMIT 1", (scope.scope_digest,),
            ).fetchone()
            if row is None:
                raise DockerRecoveryApprovalError("No approval exists for this exact recovery scope.")
            fields_match = (
                row["daemon_id"] == scope.daemon_id
                and row["container_id"] == scope.container_id
                and row["task_id"] == scope.task_id
                and row["worker_id"] == scope.worker_id
                and row["lease_generation"] == scope.lease_generation
                and row["worker_registration_generation"] == scope.worker_registration_generation
                and row["plan_fingerprint"] == scope.plan_fingerprint
                and row["container_state"] == scope.container_state
                and row["action"] == scope.action
            )
            if not fields_match:
                raise DockerRecoveryApprovalError("Stored approval differs from the exact requested target.")
            if not row["approved"] or row["expires_at"] <= moment:
                raise DockerRecoveryApprovalError("A current unexpired approval is required for this recovery scope.")
            existing = self._db.execute(
                "SELECT 1 FROM docker_recovery_approval_consumptions WHERE approval_id=?",
                (row["approval_id"],),
            ).fetchone()
            if existing is not None:
                raise DockerRecoveryApprovalError("This approval has already been consumed.")
            self._db.execute(
                "INSERT INTO docker_recovery_approval_consumptions(approval_id,scope_digest,actor_id,consumed_at) "
                "VALUES(?,?,?,?)",
                (row["approval_id"], scope.scope_digest, actor_id, moment),
            )
            self._db.commit()
            return DockerRecoveryApprovalConsumption(
                approval_id=row["approval_id"], scope_digest=scope.scope_digest,
                actor_id=actor_id, consumed_at=moment,
            )
        except DockerRecoveryApprovalError:
            self._db.rollback()
            raise
        except sqlite3.Error as exc:
            self._db.rollback()
            raise DockerRecoveryApprovalError(
                f"Could not consume Docker recovery approval: {type(exc).__name__}"
            ) from exc

    def close(self) -> None:
        self._db.close()

    def __enter__(self) -> "SQLiteDockerRecoveryApprovalLedger":
        return self

    def __exit__(self, exc_type, exc, traceback) -> None:
        self.close()
