"""Human-attributed weighted scoring for the furniture engineering benchmark.

Data-only: scores are supplied by reviewers, never generated or inferred here.
"""
from __future__ import annotations

from dataclasses import asdict, dataclass
import json

from orchestrator.engineering_benchmark import BENCHMARK_TASKS, BENCHMARK_VERSION, EngineeringBenchmarkTask


@dataclass(frozen=True)
class CriterionScore:
    criterion_id: str
    score: int


@dataclass(frozen=True)
class HumanBenchmarkReview:
    benchmark_version: str
    task_id: str
    task_digest: str
    provider_id: str
    model_id: str
    output_digest: str
    reviewer_id: str
    scores: tuple[CriterionScore, ...]
    weighted_score: float


def score_review(
    task: EngineeringBenchmarkTask,
    *,
    provider_id: str,
    model_id: str,
    output_digest: str,
    reviewer_id: str,
    scores: tuple[CriterionScore, ...],
) -> HumanBenchmarkReview:
    """Validate a complete rubric and calculate a 0..100 weighted human score."""
    if task not in BENCHMARK_TASKS:
        raise ValueError("Task must belong to the registered benchmark suite.")
    for name, value in (("provider_id", provider_id), ("model_id", model_id),
                        ("output_digest", output_digest), ("reviewer_id", reviewer_id)):
        if not isinstance(value, str) or not value.strip():
            raise ValueError(f"{name} must be non-empty text.")
    if not isinstance(scores, tuple) or any(not isinstance(s, CriterionScore) for s in scores):
        raise ValueError("scores must be a tuple of CriterionScore values.")
    expected = {item.criterion_id: item.weight for item in task.rubric}
    supplied = [item.criterion_id for item in scores]
    if len(supplied) != len(set(supplied)) or set(supplied) != set(expected):
        raise ValueError("Exactly one score is required for every rubric criterion.")
    weighted = 0.0
    for item in scores:
        if not isinstance(item.score, int) or isinstance(item.score, bool) or not 0 <= item.score <= 5:
            raise ValueError("Criterion scores must be integers from 0 to 5.")
        weighted += expected[item.criterion_id] * item.score / 5
    return HumanBenchmarkReview(
        benchmark_version=BENCHMARK_VERSION,
        task_id=task.task_id,
        task_digest=task.task_digest,
        provider_id=provider_id,
        model_id=model_id,
        output_digest=output_digest,
        reviewer_id=reviewer_id,
        scores=tuple(sorted(scores, key=lambda item: item.criterion_id)),
        weighted_score=round(weighted, 2),
    )


def review_to_json(review: HumanBenchmarkReview) -> str:
    """Serialize review metadata and scores without storing the model output."""
    return json.dumps(asdict(review), ensure_ascii=False, sort_keys=True, indent=2) + "\\n"
