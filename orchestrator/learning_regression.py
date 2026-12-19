"""Deterministic, data-only regression cases from human-approved lessons.

The exported dataset contains no executable code. It is an evaluation fixture
for a future evaluator; it does not prove that an agent follows a lesson.
"""
from __future__ import annotations

from dataclasses import asdict, dataclass
import hashlib
import json

from orchestrator.learning import CandidateLesson, SQLiteLearningLedger

FORMAT_VERSION = 1


@dataclass(frozen=True)
class LessonRegressionCase:
    case_id: str
    scope: str
    expected_lesson: str
    lesson_digest: str
    evidence_ids: tuple[str, ...]


@dataclass(frozen=True)
class LessonRegressionDataset:
    format_version: int
    cases: tuple[LessonRegressionCase, ...]
    dataset_digest: str


def _case(lesson: CandidateLesson) -> LessonRegressionCase:
    return LessonRegressionCase(
        case_id="lesson-" + lesson.lesson_digest[:24],
        scope=lesson.scope,
        expected_lesson=lesson.lesson,
        lesson_digest=lesson.lesson_digest,
        evidence_ids=lesson.evidence_ids,
    )


def build_approved_lesson_dataset(
    ledger: SQLiteLearningLedger, scope: str | None = None,
) -> LessonRegressionDataset:
    """Build a stable dataset using only lessons whose latest human decision is ACCEPT."""
    cases = tuple(_case(item) for item in ledger.approved_lessons(scope))
    payload = {
        "format_version": FORMAT_VERSION,
        "cases": [asdict(item) for item in cases],
    }
    canonical = json.dumps(payload, ensure_ascii=False, sort_keys=True,
                           separators=(",", ":"))
    digest = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
    return LessonRegressionDataset(FORMAT_VERSION, cases, digest)


def dataset_to_json(dataset: LessonRegressionDataset) -> str:
    """Serialize a dataset deterministically for version control and review."""
    payload = {
        "format_version": dataset.format_version,
        "cases": [asdict(item) for item in dataset.cases],
        "dataset_digest": dataset.dataset_digest,
    }
    return json.dumps(payload, ensure_ascii=False, sort_keys=True, indent=2) + "\n"
