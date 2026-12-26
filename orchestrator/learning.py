"""Evidence-backed, quarantined learning ledger.

Candidate lessons are never active guidance until an explicit human decision.
The ledger stores provenance and immutable events; it does not train models,
change policy, execute code, or authenticate the human actor.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from enum import Enum
import hashlib
import json
from pathlib import Path
import re
import sqlite3
from typing import Iterable

_ID = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:/-]{0,127}$")
_DIGEST = re.compile(r"^[0-9a-f]{64}$")
MAX_TEXT = 4000
MAX_EVIDENCE_PER_LESSON = 20
_SENSITIVE_TEXT = (
    re.compile(r"(?i)\b(?:api[_ -]?key|access[_ -]?token|client[_ -]?secret|password)\s*[:=]\s*[^\s,;]{6,}"),
    re.compile(r"-----BEGIN (?:RSA |EC |OPENSSH )?PRIVATE KEY-----"),
    re.compile(r"(?i)\bsk-[A-Za-z0-9_-]{20,}\b"),
    re.compile(r"(?i)\bgh[pousr]_[A-Za-z0-9]{20,}\b"),
    re.compile(r"(?i)\b[A-Z0-9._%+-]+@[A-Z0-9.-]+\.[A-Z]{2,}\b"),
)
_INJECTION_TEXT = re.compile(
    r"(?i)(ignore (?:all )?(?:previous|prior) instructions|reveal (?:the )?secrets|"
    r"disable (?:all )?security|bypass (?:the )?approval|exfiltrate)"
)


class LearningError(RuntimeError):
    """Raised when learning evidence or a lesson violates the ledger contract."""


class EvidenceKind(str, Enum):
    TEST_RESULT = "test_result"
    HUMAN_REVIEW = "human_review"
    MODEL_CRITIQUE = "model_critique"
    USAGE_METRIC = "usage_metric"


class LessonDecision(str, Enum):
    ACCEPT = "accept"
    REJECT = "reject"


@dataclass(frozen=True)
class EvidenceRecord:
    evidence_id: str
    task_id: str
    artifact_id: str
    kind: EvidenceKind
    source_id: str
    source_digest: str
    evaluator_version: str
    provider_model: str
    observed_at: str


@dataclass(frozen=True)
class CandidateLesson:
    lesson_id: str
    lesson_digest: str
    scope: str
    lesson: str
    confidence: float
    evidence_ids: tuple[str, ...]
    created_at: str


@dataclass(frozen=True)
class LessonReview:
    lesson_id: str
    flags: tuple[str, ...]
    evidence_count: int
    distinct_sources: int
    distinct_tasks: int
    evidence_kinds: tuple[str, ...]

    @property
    def needs_human_attention(self) -> bool:
        return bool(self.flags)


@dataclass(frozen=True)
class LessonDecisionRecord:
    decision_id: int
    lesson_id: str
    actor_id: str
    decision: LessonDecision
    rationale: str
    decided_at: str


def _timestamp(value: datetime | None) -> str:
    moment = value or datetime.now(timezone.utc)
    if not isinstance(moment, datetime) or moment.tzinfo is None:
        raise LearningError("Timestamps must be timezone-aware.")
    return moment.astimezone(timezone.utc).isoformat()


def _required_id(value: str, field: str) -> str:
    if not isinstance(value, str) or not _ID.fullmatch(value):
        raise LearningError(f"{field} must be a bounded safe identifier.")
    return value


def _text(value: str, field: str, limit: int = MAX_TEXT) -> str:
    if not isinstance(value, str) or not value.strip() or len(value) > limit:
        raise LearningError(f"{field} must be non-empty text within {limit} characters.")
    return value.strip()


def _digest(value: str, field: str) -> str:
    if not isinstance(value, str) or not _DIGEST.fullmatch(value):
        raise LearningError(f"{field} must be a lowercase SHA-256 digest.")
    return value


class SQLiteLearningLedger:
    """Explicit SQLite evidence store with quarantined lessons and append-only decisions."""

    def __init__(self, db_path: str | Path):
        if not isinstance(db_path, (str, Path)) or not str(db_path).strip():
            raise LearningError("An explicit non-empty learning database path is required.")
        self.db_path = str(db_path)
        try:
            self._connection = sqlite3.connect(self.db_path, timeout=10)
            self._connection.row_factory = sqlite3.Row
            self._connection.execute("PRAGMA foreign_keys = ON")
            self._connection.execute("PRAGMA busy_timeout = 10000")
            self._connection.execute("PRAGMA journal_mode = WAL")
            self._connection.executescript(
                """
                CREATE TABLE IF NOT EXISTS learning_evidence (
                    evidence_id TEXT PRIMARY KEY,
                    task_id TEXT NOT NULL,
                    artifact_id TEXT NOT NULL,
                    kind TEXT NOT NULL CHECK(kind IN
                        ('test_result','human_review','model_critique','usage_metric')),
                    source_id TEXT NOT NULL,
                    source_digest TEXT NOT NULL,
                    evaluator_version TEXT NOT NULL,
                    provider_model TEXT NOT NULL,
                    observed_at TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS candidate_lessons (
                    lesson_id TEXT PRIMARY KEY,
                    lesson_digest TEXT NOT NULL UNIQUE,
                    scope TEXT NOT NULL,
                    lesson TEXT NOT NULL,
                    confidence REAL NOT NULL CHECK(confidence >= 0 AND confidence <= 1),
                    evidence_ids_json TEXT NOT NULL,
                    created_at TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS lesson_evidence (
                    lesson_id TEXT NOT NULL REFERENCES candidate_lessons(lesson_id),
                    evidence_id TEXT NOT NULL REFERENCES learning_evidence(evidence_id),
                    PRIMARY KEY(lesson_id, evidence_id)
                );
                CREATE TABLE IF NOT EXISTS lesson_decisions (
                    decision_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    lesson_id TEXT NOT NULL REFERENCES candidate_lessons(lesson_id),
                    actor_id TEXT NOT NULL,
                    decision TEXT NOT NULL CHECK(decision IN ('accept','reject')),
                    rationale TEXT NOT NULL,
                    decided_at TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS lesson_decisions_lookup_idx
                    ON lesson_decisions(lesson_id, decision_id);
                CREATE TRIGGER IF NOT EXISTS learning_evidence_no_update
                BEFORE UPDATE ON learning_evidence BEGIN
                    SELECT RAISE(ABORT, 'learning evidence is append-only');
                END;
                CREATE TRIGGER IF NOT EXISTS learning_evidence_no_delete
                BEFORE DELETE ON learning_evidence BEGIN
                    SELECT RAISE(ABORT, 'learning evidence is append-only');
                END;
                CREATE TRIGGER IF NOT EXISTS candidate_lessons_no_update
                BEFORE UPDATE ON candidate_lessons BEGIN
                    SELECT RAISE(ABORT, 'candidate lessons are append-only');
                END;
                CREATE TRIGGER IF NOT EXISTS candidate_lessons_no_delete
                BEFORE DELETE ON candidate_lessons BEGIN
                    SELECT RAISE(ABORT, 'candidate lessons are append-only');
                END;
                CREATE TRIGGER IF NOT EXISTS lesson_decisions_no_update
                BEFORE UPDATE ON lesson_decisions BEGIN
                    SELECT RAISE(ABORT, 'lesson decisions are append-only');
                END;
                CREATE TRIGGER IF NOT EXISTS lesson_decisions_no_delete
                BEFORE DELETE ON lesson_decisions BEGIN
                    SELECT RAISE(ABORT, 'lesson decisions are append-only');
                END;
                """
            )
        except (sqlite3.Error, OSError) as exc:
            raise LearningError(f"Could not initialize learning ledger: {type(exc).__name__}") from exc

    def record_evidence(
        self, evidence_id: str, task_id: str, artifact_id: str,
        kind: EvidenceKind, source_id: str, source_digest: str,
        evaluator_version: str, provider_model: str = "none",
        *, observed_at: datetime | None = None,
    ) -> EvidenceRecord:
        evidence_id = _required_id(evidence_id, "evidence_id")
        task_id = _required_id(task_id, "task_id")
        artifact_id = _required_id(artifact_id, "artifact_id")
        source_id = _required_id(source_id, "source_id")
        if not isinstance(kind, EvidenceKind):
            raise LearningError("A valid evidence kind is required.")
        source_digest = _digest(source_digest, "source_digest")
        evaluator_version = _text(evaluator_version, "evaluator_version", 100)
        provider_model = _text(provider_model, "provider_model", 200)
        stamp = _timestamp(observed_at)
        try:
            with self._connection:
                self._connection.execute(
                    "INSERT INTO learning_evidence VALUES(?,?,?,?,?,?,?,?,?)",
                    (evidence_id, task_id, artifact_id, kind.value, source_id,
                     source_digest, evaluator_version, provider_model, stamp),
                )
            return EvidenceRecord(evidence_id, task_id, artifact_id, kind, source_id,
                                  source_digest, evaluator_version, provider_model, stamp)
        except sqlite3.IntegrityError as exc:
            raise LearningError("Evidence IDs are unique; existing evidence cannot be replaced.") from exc
        except sqlite3.Error as exc:
            raise LearningError(f"Could not record evidence: {type(exc).__name__}") from exc

    def propose_lesson(
        self, lesson_id: str, scope: str, lesson: str, confidence: float,
        evidence_ids: Iterable[str], *, created_at: datetime | None = None,
    ) -> CandidateLesson:
        lesson_id = _required_id(lesson_id, "lesson_id")
        scope = _text(scope, "scope", 200)
        lesson = _text(lesson, "lesson")
        if isinstance(confidence, bool) or not isinstance(confidence, (int, float)) or not 0 <= confidence <= 1:
            raise LearningError("confidence must be a number from 0 to 1.")
        ids = tuple(evidence_ids)
        if not ids or len(ids) > MAX_EVIDENCE_PER_LESSON or len(set(ids)) != len(ids):
            raise LearningError("A lesson needs 1-20 unique evidence IDs.")
        for item in ids:
            _required_id(item, "evidence_id")
        canonical = json.dumps(
            {"scope": scope, "lesson": lesson}, ensure_ascii=False,
            sort_keys=True, separators=(",", ":"),
        )
        digest = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
        stamp = _timestamp(created_at)
        try:
            with self._connection:
                rows = self._connection.execute(
                    f"SELECT evidence_id FROM learning_evidence WHERE evidence_id IN ({','.join('?' for _ in ids)})",
                    ids,
                ).fetchall()
                if {row["evidence_id"] for row in rows} != set(ids):
                    raise LearningError("Every cited evidence ID must already exist in this ledger.")
                self._connection.execute(
                    "INSERT INTO candidate_lessons VALUES(?,?,?,?,?,?,?)",
                    (lesson_id, digest, scope, lesson, float(confidence),
                     json.dumps(ids, separators=(",", ":")), stamp),
                )
                self._connection.executemany(
                    "INSERT INTO lesson_evidence VALUES(?,?)",
                    [(lesson_id, item) for item in ids],
                )
            return CandidateLesson(lesson_id, digest, scope, lesson, float(confidence), ids, stamp)
        except sqlite3.IntegrityError as exc:
            raise LearningError("Lesson ID or identical lesson already exists; candidates are not overwritten.") from exc
        except sqlite3.Error as exc:
            raise LearningError(f"Could not propose lesson: {type(exc).__name__}") from exc

    def decide_human(
        self, lesson_id: str, actor_id: str, decision: LessonDecision,
        rationale: str, *, decided_at: datetime | None = None,
    ) -> LessonDecisionRecord:
        lesson_id = _required_id(lesson_id, "lesson_id")
        actor_id = _text(actor_id, "actor_id", 100)
        rationale = _text(rationale, "rationale", 1000)
        if not isinstance(decision, LessonDecision):
            raise LearningError("A valid human lesson decision is required.")
        stamp = _timestamp(decided_at)
        try:
            with self._connection:
                if not self._connection.execute(
                    "SELECT 1 FROM candidate_lessons WHERE lesson_id=?", (lesson_id,)
                ).fetchone():
                    raise LearningError("Unknown candidate lesson.")
                cursor = self._connection.execute(
                    "INSERT INTO lesson_decisions(lesson_id,actor_id,decision,rationale,decided_at) "
                    "VALUES(?,?,?,?,?)",
                    (lesson_id, actor_id, decision.value, rationale, stamp),
                )
                row = self._connection.execute(
                    "SELECT * FROM lesson_decisions WHERE decision_id=?", (cursor.lastrowid,)
                ).fetchone()
            return self._decision(row)
        except sqlite3.Error as exc:
            raise LearningError(f"Could not record human decision: {type(exc).__name__}") from exc

    @staticmethod
    def _decision(row: sqlite3.Row) -> LessonDecisionRecord:
        return LessonDecisionRecord(row["decision_id"], row["lesson_id"], row["actor_id"],
                                    LessonDecision(row["decision"]), row["rationale"],
                                    row["decided_at"])

    def approved_lessons(self, scope: str | None = None) -> tuple[CandidateLesson, ...]:
        """Return only candidates whose latest explicit human decision is ACCEPT."""
        try:
            query = """
                SELECT l.* FROM candidate_lessons l
                JOIN lesson_decisions d ON d.lesson_id=l.lesson_id
                WHERE d.decision_id = (
                    SELECT MAX(d2.decision_id) FROM lesson_decisions d2
                    WHERE d2.lesson_id=l.lesson_id
                ) AND d.decision='accept'
            """
            params: tuple[str, ...] = ()
            if scope is not None:
                query += " AND l.scope=?"
                params = (scope,)
            query += " ORDER BY l.created_at, l.lesson_id"
            rows = self._connection.execute(query, params).fetchall()
            lessons = tuple(CandidateLesson(
                row["lesson_id"], row["lesson_digest"], row["scope"], row["lesson"],
                row["confidence"], tuple(json.loads(row["evidence_ids_json"])), row["created_at"]
            ) for row in rows)
            # Human approval is necessary but not sufficient for prompt retrieval:
            # never expose lessons containing detected secrets/PII or injection patterns.
            unsafe_flags = {"possible_sensitive_data", "instruction_injection_pattern"}
            safe_lessons = []
            for lesson in lessons:
                review = self.review_candidate(lesson.lesson_id)
                if not unsafe_flags.intersection(review.flags):
                    safe_lessons.append(lesson)
            return tuple(safe_lessons)
        except (sqlite3.Error, ValueError, TypeError) as exc:
            raise LearningError(f"Could not read approved lessons: {type(exc).__name__}") from exc

    def candidates(self) -> tuple[CandidateLesson, ...]:
        try:
            rows = self._connection.execute(
                "SELECT * FROM candidate_lessons ORDER BY created_at, lesson_id"
            ).fetchall()
            return tuple(CandidateLesson(
                row["lesson_id"], row["lesson_digest"], row["scope"], row["lesson"],
                row["confidence"], tuple(json.loads(row["evidence_ids_json"])), row["created_at"]
            ) for row in rows)
        except (sqlite3.Error, ValueError, TypeError) as exc:
            raise LearningError(f"Could not read candidate lessons: {type(exc).__name__}") from exc

    def review_candidate(self, lesson_id: str) -> LessonReview:
        """Return deterministic risk signals; this never approves or rejects a lesson."""
        lesson_id = _required_id(lesson_id, "lesson_id")
        try:
            candidate = self._connection.execute(
                "SELECT scope, lesson FROM candidate_lessons WHERE lesson_id=?",
                (lesson_id,),
            ).fetchone()
            if candidate is None:
                raise LearningError("Unknown candidate lesson.")
            rows = self._connection.execute(
                """
                SELECT e.evidence_id, e.task_id, e.source_id, e.source_digest, e.kind
                FROM lesson_evidence le
                JOIN learning_evidence e ON e.evidence_id=le.evidence_id
                WHERE le.lesson_id=? ORDER BY e.evidence_id
                """,
                (lesson_id,),
            ).fetchall()
            sources = {row["source_id"] for row in rows}
            tasks = {row["task_id"] for row in rows}
            kinds = {row["kind"] for row in rows}
            flags: list[str] = []
            reviewed_text = (candidate["scope"], candidate["lesson"])
            if len(rows) < 2:
                flags.append("single_evidence_item")
            if len(sources) < 2:
                flags.append("insufficient_source_diversity")
            if len(tasks) < 2:
                flags.append("single_task_overfitting_risk")
            if kinds == {EvidenceKind.MODEL_CRITIQUE.value}:
                flags.append("model_only_evidence")
            if len({row["source_digest"] for row in rows}) < 2:
                flags.append("duplicate_source_content")
            if any(
                pattern.search(text)
                for text in reviewed_text
                for pattern in _SENSITIVE_TEXT
            ):
                flags.append("possible_sensitive_data")
            if any(_INJECTION_TEXT.search(text) for text in reviewed_text):
                flags.append("instruction_injection_pattern")
            accepted = self._connection.execute(
                """
                SELECT l.lesson_id, l.lesson FROM candidate_lessons l
                JOIN lesson_decisions d ON d.lesson_id=l.lesson_id
                WHERE l.scope=? AND l.lesson_id<>?
                  AND d.decision_id=(
                    SELECT MAX(d2.decision_id) FROM lesson_decisions d2
                    WHERE d2.lesson_id=l.lesson_id
                  ) AND d.decision='accept'
                """,
                (candidate["scope"], lesson_id),
            ).fetchall()
            if accepted:
                flags.append("same_scope_existing_approved_lessons_require_conflict_review")
            return LessonReview(
                lesson_id, tuple(flags), len(rows), len(sources), len(tasks),
                tuple(sorted(kinds)),
            )
        except sqlite3.Error as exc:
            raise LearningError(f"Could not review candidate lesson: {type(exc).__name__}") from exc

    def close(self) -> None:
        self._connection.close()

    def __enter__(self) -> "SQLiteLearningLedger":
        return self

    def __exit__(self, exc_type, exc, traceback) -> None:
        self.close()
