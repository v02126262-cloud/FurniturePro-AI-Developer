"""Deterministic, data-only check of declared lesson use in agent artifacts.

This evaluator measures explicit references to approved lesson digests. It does
not establish semantic understanding, correctness, or actual behavioral adherence.
"""
from __future__ import annotations

from dataclasses import asdict, dataclass
import hashlib
import json

from orchestrator.learning_regression import LessonRegressionDataset

EVALUATOR_VERSION = "declared-lesson-use-v1"
MAX_OUTPUT_BYTES = 256_000
MAX_DECLARATIONS = 500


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
        "Declaration coverage only; this is not semantic or behavioral proof."
    )


def evaluate_declared_lesson_use(
    dataset: LessonRegressionDataset, agent_output_json: str,
) -> LessonEvaluationReport:
    """Check whether structured output explicitly declares each expected lesson digest.

    Required output shape: {"applied_lessons": [{"lesson_digest": "<sha256>"}]}.
    Extra object keys are permitted; duplicate declarations are harmless.
    """
    if not isinstance(agent_output_json, str):
        raise ValueError("Agent output must be JSON text.")
    encoded = agent_output_json.encode("utf-8")
    if len(encoded) > MAX_OUTPUT_BYTES:
        raise ValueError("Agent output exceeds the configured byte limit.")
    try:
        payload = json.loads(agent_output_json)
    except (json.JSONDecodeError, UnicodeError) as exc:
        raise ValueError("Agent output must be valid JSON.") from exc
    if not isinstance(payload, dict):
        raise ValueError("Agent output must be a JSON object.")
    declarations = payload.get("applied_lessons")
    if not isinstance(declarations, list) or len(declarations) > MAX_DECLARATIONS:
        raise ValueError("applied_lessons must be a bounded JSON array.")
    declared_digests: set[str] = set()
    for item in declarations:
        if not isinstance(item, dict):
            raise ValueError("Each applied_lessons entry must be an object.")
        digest = item.get("lesson_digest")
        if not isinstance(digest, str) or len(digest) != 64 or any(
            char not in "0123456789abcdef" for char in digest
        ):
            raise ValueError("Each declaration requires a lowercase SHA-256 lesson_digest.")
        declared_digests.add(digest)

    checks = tuple(
        LessonCheck(case.case_id, case.lesson_digest,
                    case.lesson_digest in declared_digests)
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
