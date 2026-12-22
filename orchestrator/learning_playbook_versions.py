"""Immutable, human-approved learning playbook releases with rollback-by-new-version.

This layer snapshots only lessons currently exposed by SQLiteLearningLedger's
safe approved view. Publishing and rollback create new immutable versions;
neither operation mutates prior releases or automatically changes model policy.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from enum import Enum
import hashlib
import json
import re
import sqlite3

from .learning import CandidateLesson, LearningError, SQLiteLearningLedger

_SCOPE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:/-]{0,199}$")
_DIGEST = re.compile(r"^[0-9a-f]{64}$")


class PlaybookError(RuntimeError):
    """Raised when a playbook proposal, approval, or release is invalid."""


class ReleaseDecision(str, Enum):
    APPROVE = "approve"
    REJECT = "reject"


@dataclass(frozen=True)
class PlaybookProposal:
    scope: str
    proposal_kind: str
    snapshot_digest: str
    entries_json: str
    source_version_id: int | None


@dataclass(frozen=True)
class PlaybookVersion:
    version_id: int
    scope: str
    revision: int
    snapshot_digest: str
    entries: tuple[dict[str, object], ...]
    actor_id: str
    created_at: str
    source_version_id: int | None


def _now(value: datetime | None) -> str:
    moment = value or datetime.now(timezone.utc)
    if not isinstance(moment, datetime) or moment.tzinfo is None:
        raise PlaybookError("Timestamps must be timezone-aware.")
    return moment.astimezone(timezone.utc).isoformat()


def _scope(value: str) -> str:
    if not isinstance(value, str) or not _SCOPE.fullmatch(value):
        raise PlaybookError("scope must be a bounded safe identifier.")
    return value


def _actor(value: str) -> str:
    if not isinstance(value, str) or not value.strip() or len(value) > 100:
        raise PlaybookError("actor_id must be non-empty text within 100 characters.")
    return value.strip()


def _canonical(value: object) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def _lesson_entry(item: CandidateLesson) -> dict[str, object]:
    return {
        "lesson_id": item.lesson_id,
        "lesson_digest": item.lesson_digest,
        "scope": item.scope,
        "lesson": item.lesson,
        "confidence": item.confidence,
        "evidence_ids": list(item.evidence_ids),
        "created_at": item.created_at,
    }


class SQLiteLearningPlaybookStore:
    """Versioned release store sharing the learning ledger's SQLite transaction."""

    def __init__(self, ledger: SQLiteLearningLedger):
        if not isinstance(ledger, SQLiteLearningLedger):
            raise PlaybookError("An explicit SQLiteLearningLedger is required.")
        self.ledger = ledger
        self._connection = ledger._connection
        try:
            self._connection.executescript(
                """
                CREATE TABLE IF NOT EXISTS learning_playbook_heads (
                    scope TEXT PRIMARY KEY,
                    version_id INTEGER NOT NULL,
                    revision INTEGER NOT NULL CHECK(revision >= 1),
                    FOREIGN KEY(version_id) REFERENCES learning_playbook_versions(version_id)
                );
                CREATE TABLE IF NOT EXISTS learning_playbook_versions (
                    version_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    scope TEXT NOT NULL,
                    revision INTEGER NOT NULL CHECK(revision >= 1),
                    snapshot_digest TEXT NOT NULL CHECK(length(snapshot_digest)=64),
                    entries_json TEXT NOT NULL,
                    actor_id TEXT NOT NULL,
                    created_at TEXT NOT NULL,
                    source_version_id INTEGER,
                    UNIQUE(scope, revision),
                    FOREIGN KEY(source_version_id) REFERENCES learning_playbook_versions(version_id)
                );
                CREATE TABLE IF NOT EXISTS learning_playbook_approvals (
                    approval_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    scope TEXT NOT NULL,
                    proposal_kind TEXT NOT NULL CHECK(proposal_kind IN ('publish','rollback')),
                    snapshot_digest TEXT NOT NULL CHECK(length(snapshot_digest)=64),
                    source_version_id INTEGER,
                    actor_id TEXT NOT NULL,
                    decision TEXT NOT NULL CHECK(decision IN ('approve','reject')),
                    rationale TEXT NOT NULL,
                    decided_at TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS learning_playbook_approvals_lookup_idx
                    ON learning_playbook_approvals(scope, proposal_kind, snapshot_digest, approval_id);
                CREATE TABLE IF NOT EXISTS learning_playbook_events (
                    event_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    scope TEXT NOT NULL,
                    event_type TEXT NOT NULL CHECK(event_type IN ('publish','rollback')),
                    from_version_id INTEGER,
                    to_version_id INTEGER NOT NULL REFERENCES learning_playbook_versions(version_id),
                    actor_id TEXT NOT NULL,
                    occurred_at TEXT NOT NULL,
                    snapshot_digest TEXT NOT NULL CHECK(length(snapshot_digest)=64),
                    idempotency_key TEXT NOT NULL UNIQUE
                );
                CREATE INDEX IF NOT EXISTS learning_playbook_events_scope_idx
                    ON learning_playbook_events(scope, event_id);
                CREATE TRIGGER IF NOT EXISTS learning_playbook_versions_no_update
                BEFORE UPDATE ON learning_playbook_versions BEGIN
                    SELECT RAISE(ABORT, 'playbook versions are immutable');
                END;
                CREATE TRIGGER IF NOT EXISTS learning_playbook_versions_no_delete
                BEFORE DELETE ON learning_playbook_versions BEGIN
                    SELECT RAISE(ABORT, 'playbook versions are immutable');
                END;
                CREATE TRIGGER IF NOT EXISTS learning_playbook_approvals_no_update
                BEFORE UPDATE ON learning_playbook_approvals BEGIN
                    SELECT RAISE(ABORT, 'playbook approvals are append-only');
                END;
                CREATE TRIGGER IF NOT EXISTS learning_playbook_approvals_no_delete
                BEFORE DELETE ON learning_playbook_approvals BEGIN
                    SELECT RAISE(ABORT, 'playbook approvals are append-only');
                END;
                CREATE TRIGGER IF NOT EXISTS learning_playbook_events_no_update
                BEFORE UPDATE ON learning_playbook_events BEGIN
                    SELECT RAISE(ABORT, 'playbook events are append-only');
                END;
                CREATE TRIGGER IF NOT EXISTS learning_playbook_events_no_delete
                BEFORE DELETE ON learning_playbook_events BEGIN
                    SELECT RAISE(ABORT, 'playbook events are append-only');
                END;
                CREATE TRIGGER IF NOT EXISTS learning_playbook_head_revision_guard
                BEFORE UPDATE ON learning_playbook_heads
                WHEN NEW.scope != OLD.scope OR NEW.revision != OLD.revision + 1
                BEGIN
                    SELECT RAISE(ABORT, 'playbook head revision must advance exactly once');
                END;
                """
            )
        except sqlite3.Error as exc:
            raise PlaybookError(f"Could not initialize playbook store: {type(exc).__name__}") from exc

    @staticmethod
    def _entries_json(entries: tuple[dict[str, object], ...]) -> str:
        return _canonical(list(entries))

    @staticmethod
    def _digest(entries_json: str) -> str:
        return hashlib.sha256(entries_json.encode("utf-8")).hexdigest()

    def prepare_release(self, scope: str) -> PlaybookProposal:
        scope = _scope(scope)
        try:
            lessons = self.ledger.approved_lessons(scope)
            entries = tuple(_lesson_entry(item) for item in lessons)
            if not entries:
                raise PlaybookError("No safe, human-approved lessons are available for this scope.")
            raw = self._entries_json(entries)
            return PlaybookProposal(scope, "publish", self._digest(raw), raw, None)
        except LearningError as exc:
            raise PlaybookError("Could not build a release from the safe approved lesson view.") from exc

    def prepare_rollback(self, scope: str, target_version_id: int) -> PlaybookProposal:
        scope = _scope(scope)
        if isinstance(target_version_id, bool) or not isinstance(target_version_id, int) or target_version_id < 1:
            raise PlaybookError("target_version_id must be a positive integer.")
        row = self._connection.execute(
            "SELECT scope,snapshot_digest,entries_json FROM learning_playbook_versions WHERE version_id=?",
            (target_version_id,),
        ).fetchone()
        if row is None or row["scope"] != scope:
            raise PlaybookError("Rollback target does not exist in the requested scope.")
        raw = row["entries_json"]
        if self._digest(raw) != row["snapshot_digest"]:
            raise PlaybookError("Rollback target snapshot failed its digest check.")
        self._assert_entries_still_approved(scope, raw)
        return PlaybookProposal(scope, "rollback", row["snapshot_digest"], raw, target_version_id)

    def _assert_entries_still_approved(self, scope: str, entries_json: str) -> None:
        try:
            entries = json.loads(entries_json)
            current = {
                item.lesson_id: item.lesson_digest
                for item in self.ledger.approved_lessons(scope)
            }
        except (LearningError, ValueError, TypeError) as exc:
            raise PlaybookError("Could not verify the current safe approved lesson set.") from exc
        for entry in entries:
            if not isinstance(entry, dict) or current.get(entry.get("lesson_id")) != entry.get("lesson_digest"):
                raise PlaybookError(
                    "A lesson in this snapshot is no longer approved or safe; release it again instead."
                )

    def record_decision(
        self, proposal: PlaybookProposal, actor_id: str, decision: ReleaseDecision,
        rationale: str, *, decided_at: datetime | None = None,
    ) -> int:
        self._validate_proposal(proposal)
        actor = _actor(actor_id)
        if not isinstance(decision, ReleaseDecision):
            raise PlaybookError("An explicit release decision is required.")
        if not isinstance(rationale, str) or not rationale.strip() or len(rationale) > 1000:
            raise PlaybookError("rationale must be non-empty text within 1,000 characters.")
        try:
            cursor = self._connection.execute(
                """INSERT INTO learning_playbook_approvals(
                       scope,proposal_kind,snapshot_digest,source_version_id,
                       actor_id,decision,rationale,decided_at
                   ) VALUES(?,?,?,?,?,?,?,?)""",
                (proposal.scope, proposal.proposal_kind, proposal.snapshot_digest,
                 proposal.source_version_id, actor, decision.value, rationale.strip(), _now(decided_at)),
            )
            self._connection.commit()
            return int(cursor.lastrowid)
        except sqlite3.Error as exc:
            self._connection.rollback()
            raise PlaybookError(f"Could not record release decision: {type(exc).__name__}") from exc

    def _validate_proposal(self, proposal: PlaybookProposal) -> None:
        if not isinstance(proposal, PlaybookProposal):
            raise PlaybookError("A PlaybookProposal is required.")
        _scope(proposal.scope)
        if proposal.proposal_kind not in {"publish", "rollback"}:
            raise PlaybookError("Unsupported playbook proposal kind.")
        if not isinstance(proposal.snapshot_digest, str) or not _DIGEST.fullmatch(proposal.snapshot_digest):
            raise PlaybookError("snapshot_digest must be a lowercase SHA-256 digest.")
        if not isinstance(proposal.entries_json, str) or self._digest(proposal.entries_json) != proposal.snapshot_digest:
            raise PlaybookError("Proposal entries do not match their snapshot digest.")
        try:
            entries = json.loads(proposal.entries_json)
        except json.JSONDecodeError as exc:
            raise PlaybookError("Proposal entries are not valid JSON.") from exc
        if not isinstance(entries, list) or not entries:
            raise PlaybookError("A playbook release must contain at least one lesson.")
        if proposal.proposal_kind == "publish" and proposal.source_version_id is not None:
            raise PlaybookError("A publish proposal cannot reference a rollback source.")
        if proposal.proposal_kind == "rollback" and (
            isinstance(proposal.source_version_id, bool)
            or not isinstance(proposal.source_version_id, int)
            or proposal.source_version_id < 1
        ):
            raise PlaybookError("A rollback proposal must identify its source version.")

    def publish(
        self, proposal: PlaybookProposal, *, expected_revision: int,
        actor_id: str, idempotency_key: str, now: datetime | None = None,
    ) -> PlaybookVersion:
        self._validate_proposal(proposal)
        actor, stamp = _actor(actor_id), _now(now)
        if isinstance(expected_revision, bool) or not isinstance(expected_revision, int) or expected_revision < 0:
            raise PlaybookError("expected_revision must be a non-negative integer.")
        if not isinstance(idempotency_key, str) or not idempotency_key.strip() or len(idempotency_key) > 200:
            raise PlaybookError("A bounded idempotency key is required.")
        connection = self._connection
        try:
            connection.execute("BEGIN IMMEDIATE")
            replay = connection.execute(
                "SELECT scope,event_type,snapshot_digest,to_version_id FROM learning_playbook_events WHERE idempotency_key=?",
                (idempotency_key,),
            ).fetchone()
            if replay is not None:
                if (replay["scope"] != proposal.scope or replay["event_type"] != proposal.proposal_kind
                        or replay["snapshot_digest"] != proposal.snapshot_digest):
                    raise PlaybookError("Idempotency key was reused for a different playbook release.")
                version = self._version_row(connection.execute(
                    "SELECT * FROM learning_playbook_versions WHERE version_id=?",
                    (replay["to_version_id"],),
                ).fetchone())
                if version.source_version_id != proposal.source_version_id:
                    raise PlaybookError(
                        "Idempotency key was reused for a different rollback source."
                    )
                connection.commit()
                return version

            approval = connection.execute(
                """SELECT decision FROM learning_playbook_approvals
                   WHERE scope=? AND proposal_kind=? AND snapshot_digest=?
                     AND source_version_id IS ?
                   ORDER BY approval_id DESC LIMIT 1""",
                (proposal.scope, proposal.proposal_kind, proposal.snapshot_digest, proposal.source_version_id),
            ).fetchone()
            if approval is None or approval["decision"] != ReleaseDecision.APPROVE.value:
                raise PlaybookError("The latest explicit human approval for this exact release is required.")

            if proposal.proposal_kind == "publish":
                current = self.prepare_release(proposal.scope)
                if current != proposal:
                    raise PlaybookError("Approved lesson set changed; prepare and approve a fresh release.")
            else:
                target = self.prepare_rollback(proposal.scope, proposal.source_version_id)
                if target != proposal:
                    raise PlaybookError("Rollback source changed or failed snapshot verification.")

            head = connection.execute(
                "SELECT version_id,revision FROM learning_playbook_heads WHERE scope=?",
                (proposal.scope,),
            ).fetchone()
            current_revision = 0 if head is None else int(head["revision"])
            if current_revision != expected_revision:
                raise PlaybookError("Playbook head revision changed; reload before publishing.")
            next_revision = current_revision + 1
            cursor = connection.execute(
                """INSERT INTO learning_playbook_versions(
                       scope,revision,snapshot_digest,entries_json,actor_id,created_at,source_version_id
                   ) VALUES(?,?,?,?,?,?,?)""",
                (proposal.scope, next_revision, proposal.snapshot_digest,
                 proposal.entries_json, actor, stamp, proposal.source_version_id),
            )
            version_id = int(cursor.lastrowid)
            connection.execute(
                """INSERT INTO learning_playbook_events(
                       scope,event_type,from_version_id,to_version_id,actor_id,
                       occurred_at,snapshot_digest,idempotency_key
                   ) VALUES(?,?,?,?,?,?,?,?)""",
                (proposal.scope, proposal.proposal_kind,
                 None if head is None else int(head["version_id"]),
                 version_id, actor, stamp, proposal.snapshot_digest, idempotency_key),
            )
            if head is None:
                connection.execute(
                    "INSERT INTO learning_playbook_heads(scope,version_id,revision) VALUES(?,?,?)",
                    (proposal.scope, version_id, next_revision),
                )
            else:
                changed = connection.execute(
                    """UPDATE learning_playbook_heads SET version_id=?,revision=?
                       WHERE scope=? AND revision=?""",
                    (version_id, next_revision, proposal.scope, current_revision),
                ).rowcount
                if changed != 1:
                    raise PlaybookError("Playbook head compare-and-set failed.")
            version = self._version_row(connection.execute(
                "SELECT * FROM learning_playbook_versions WHERE version_id=?", (version_id,),
            ).fetchone())
            connection.commit()
            return version
        except PlaybookError:
            connection.rollback()
            raise
        except sqlite3.Error as exc:
            connection.rollback()
            raise PlaybookError(f"Could not publish playbook version: {type(exc).__name__}") from exc

    @staticmethod
    def _version_row(row: sqlite3.Row | None) -> PlaybookVersion:
        if row is None:
            raise PlaybookError("Playbook version is missing.")
        try:
            entries = json.loads(row["entries_json"])
            if not isinstance(entries, list):
                raise ValueError("invalid entries")
            digest = hashlib.sha256(row["entries_json"].encode("utf-8")).hexdigest()
            if digest != row["snapshot_digest"]:
                raise ValueError("snapshot digest mismatch")
            return PlaybookVersion(
                int(row["version_id"]), row["scope"], int(row["revision"]),
                row["snapshot_digest"], tuple(entries), row["actor_id"],
                row["created_at"], row["source_version_id"],
            )
        except (ValueError, TypeError, json.JSONDecodeError) as exc:
            raise PlaybookError("Persisted playbook version failed integrity validation.") from exc

    def active(self, scope: str) -> PlaybookVersion | None:
        scope = _scope(scope)
        row = self._connection.execute(
            """SELECT v.* FROM learning_playbook_heads h
               JOIN learning_playbook_versions v ON v.version_id=h.version_id
               WHERE h.scope=?""",
            (scope,),
        ).fetchone()
        if row is None:
            return None
        version = self._version_row(row)
        self._assert_entries_still_approved(scope, _canonical(list(version.entries)))
        return version

    def version(self, version_id: int) -> PlaybookVersion:
        if isinstance(version_id, bool) or not isinstance(version_id, int) or version_id < 1:
            raise PlaybookError("version_id must be a positive integer.")
        row = self._connection.execute(
            "SELECT * FROM learning_playbook_versions WHERE version_id=?", (version_id,),
        ).fetchone()
        return self._version_row(row)

    def events(self, scope: str) -> tuple[dict[str, object], ...]:
        scope = _scope(scope)
        rows = self._connection.execute(
            "SELECT * FROM learning_playbook_events WHERE scope=? ORDER BY event_id",
            (scope,),
        ).fetchall()
        return tuple(dict(row) for row in rows)
