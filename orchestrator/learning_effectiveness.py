"""Paired, human-scored behavioral evaluation for candidate learning changes.

This evaluator compares the same benchmark task, model identity and independent
reviewer panel before and after a lesson is introduced. It is data-only: it does
not call providers, approve lessons, or claim statistical significance.
"""
from __future__ import annotations

from dataclasses import dataclass
import math
import re
from typing import Iterable

from orchestrator.benchmark_scoring import HumanBenchmarkReview

EVALUATOR_VERSION = "paired-learning-effectiveness-v1"
_DIGEST = re.compile(r"^[0-9a-f]{64}$")


@dataclass(frozen=True)
class LearningEffectivenessReport:
    evaluator_version: str
    benchmark_version: str
    task_id: str
    task_digest: str
    provider_id: str
    model_id: str
    baseline_output_digest: str
    candidate_output_digest: str
    reviewer_count: int
    baseline_average: float
    candidate_average: float
    improvement_points: float
    minimum_improvement_points: float
    improved: bool
    interpretation: str = (
        "Paired human-score comparison only; reviewer identities are not authenticated "
        "and this is not a statistical significance test or automatic promotion."
    )


def evaluate_learning_effectiveness(
    baseline_reviews: Iterable[HumanBenchmarkReview],
    candidate_reviews: Iterable[HumanBenchmarkReview],
    *,
    minimum_reviewers: int = 2,
    minimum_improvement_points: float = 2.0,
) -> LearningEffectivenessReport:
    """Compare one exact benchmark task before/after using the same reviewer panel."""
    baseline = tuple(baseline_reviews)
    candidate = tuple(candidate_reviews)
    if not baseline or not candidate:
        raise ValueError("Both baseline and candidate review sets are required.")
    if any(not isinstance(item, HumanBenchmarkReview) for item in baseline + candidate):
        raise ValueError("All reviews must be HumanBenchmarkReview instances.")
    if (not isinstance(minimum_reviewers, int) or isinstance(minimum_reviewers, bool)
            or minimum_reviewers < 2):
        raise ValueError("minimum_reviewers must be an integer of at least two.")
    if (not isinstance(minimum_improvement_points, (int, float))
            or isinstance(minimum_improvement_points, bool)
            or not math.isfinite(minimum_improvement_points)
            or not 0 < minimum_improvement_points <= 100):
        raise ValueError("minimum_improvement_points must be finite and in (0, 100].")

    all_reviews = baseline + candidate
    identity_fields = ("benchmark_version", "task_id", "task_digest", "provider_id", "model_id")
    for field in identity_fields:
        values = [getattr(item, field) for item in all_reviews]
        if any(not isinstance(value, str) or not value.strip() for value in values):
            raise ValueError(f"{field} must be non-empty text.")
        if len(set(values)) != 1:
            raise ValueError(f"Before/after reviews must share the exact {field}.")
    task_digest = baseline[0].task_digest
    if not _DIGEST.fullmatch(task_digest):
        raise ValueError("task_digest must be a lowercase SHA-256 digest.")

    for label, reviews in (("baseline", baseline), ("candidate", candidate)):
        reviewers = [item.reviewer_id for item in reviews]
        if any(not isinstance(reviewer, str) or not reviewer.strip() for reviewer in reviewers):
            raise ValueError("Every review must identify its reviewer with non-empty text.")
        if len(reviewers) != len(set(reviewers)):
            raise ValueError(f"{label} must contain exactly one review per reviewer.")
        if len(set(reviewers)) < minimum_reviewers:
            raise ValueError(f"{label} has fewer than the required independent reviewers.")
        for item in reviews:
            if (not isinstance(item.weighted_score, (int, float))
                    or isinstance(item.weighted_score, bool)
                    or not math.isfinite(item.weighted_score)
                    or not 0 <= item.weighted_score <= 100):
                raise ValueError("Human weighted scores must be finite values from 0 to 100.")

    baseline_by_reviewer = {item.reviewer_id: item for item in baseline}
    candidate_by_reviewer = {item.reviewer_id: item for item in candidate}
    if set(baseline_by_reviewer) != set(candidate_by_reviewer):
        raise ValueError("Baseline and candidate must use the exact same reviewer panel.")
    output_digests = [item.output_digest for item in all_reviews]
    if any(not isinstance(value, str) or not _DIGEST.fullmatch(value) for value in output_digests):
        raise ValueError("Output digests must be lowercase SHA-256 values.")
    if len({item.output_digest for item in baseline}) != 1 or len(
        {item.output_digest for item in candidate}
    ) != 1:
        raise ValueError("Each review set must refer to one exact output digest.")
    baseline_digest = baseline[0].output_digest
    candidate_digest = candidate[0].output_digest
    if baseline_digest == candidate_digest:
        raise ValueError("Before/after output digests must differ.")

    paired_deltas = [
        candidate_by_reviewer[reviewer].weighted_score
        - baseline_by_reviewer[reviewer].weighted_score
        for reviewer in sorted(baseline_by_reviewer)
    ]
    baseline_average = sum(item.weighted_score for item in baseline) / len(baseline)
    candidate_average = sum(item.weighted_score for item in candidate) / len(candidate)
    improvement = sum(paired_deltas) / len(paired_deltas)
    threshold = float(minimum_improvement_points)
    return LearningEffectivenessReport(
        evaluator_version=EVALUATOR_VERSION,
        benchmark_version=baseline[0].benchmark_version,
        task_id=baseline[0].task_id,
        task_digest=task_digest,
        provider_id=baseline[0].provider_id,
        model_id=baseline[0].model_id,
        baseline_output_digest=baseline_digest,
        candidate_output_digest=candidate_digest,
        reviewer_count=len(paired_deltas),
        baseline_average=round(baseline_average, 2),
        candidate_average=round(candidate_average, 2),
        improvement_points=round(improvement, 2),
        minimum_improvement_points=threshold,
        improved=improvement >= threshold,
    )
