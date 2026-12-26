"""Deterministic, data-only check of declared lesson use in agent artifacts.

The evaluator searches the bounded text of persisted role outputs for approved
lesson digests. A match proves only that the artifact cites a digest, not that
the lesson was understood, correctly applied, or reflected in behavior.
"""
from __future__ import annotations

from dataclasses import asdict, dataclass
import hashlib
import json

from orchestrator.learning_regression import LessonRegressionDataset

EVALUATOR_VERSION = "declared-lesson-use-v2"
MAX_OUTPUT_BYTES = 256_000


@dataclass(frozen=True)
class LessonCheck:
    case_id: str
    expected_digest: str
    declared: bool


@dataclass(frozen=True)
class LessonEvaluationReport:
    evaluator_version: str
    dataset_digest: str
    output_digest: str
    total_cases: int
    declared_cases: int
    declaration_rate: float
    checks: tuple[LessonCheck, ...]
    interpretation: str = (
        "Digest citation coverage only; this is not semantic or behavioral proof."
    )


def evaluate_declared_lesson_use(
    dataset: LessonRegressionDataset, agent_artifact_text: str,
) -> LessonEvaluationReport:
    """Check whether persisted agent artifact text cites approved lesson digests."""
    if not isinstance(agent_artifact_text, str):
        raise ValueError("Agent artifact must be text.")
    encoded = agent_artifact_text.encode("utf-8")
    if len(encoded) > MAX_OUTPUT_BYTES:
        raise ValueError("Agent artifact exceeds the configured byte limit.")
    checks = tuple(
        LessonCheck(case.case_id, case.lesson_digest,
                    case.lesson_digest in agent_artifact_text)
        for case in dataset.cases
    )
    total = len(checks)
    matched = sum(check.declared for check in checks)
    return LessonEvaluationReport(
        evaluator_version=EVALUATOR_VERSION,
        dataset_digest=dataset.dataset_digest,
        output_digest=hashlib.sha256(encoded).hexdigest(),
        total_cases=total,
        declared_cases=matched,
        declaration_rate=(matched / total if total else 1.0),
        checks=checks,
    )


def report_to_json(report: LessonEvaluationReport) -> str:
    """Serialize a report deterministically; it remains a claim-check, not proof."""
    payload = asdict(report)
    payload["checks"] = [asdict(check) for check in report.checks]
    return json.dumps(payload, ensure_ascii=False, sort_keys=True, indent=2) + "\n"
