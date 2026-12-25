"""Deterministic, data-only comparison of models on identical benchmark tasks.

This module never calls providers and never invents quality scores. Human ratings
are optional, explicit inputs; operational measurements remain separate.
"""
from __future__ import annotations

from dataclasses import asdict, dataclass
import hashlib
import json
from typing import Iterable


@dataclass(frozen=True)
class BenchmarkObservation:
    benchmark_id: str
    task_digest: str
    provider_id: str
    model_id: str
    output_digest: str
    outcome: str
    input_chars: int
    output_chars: int
    elapsed_ms: int | None = None
    human_score: int | None = None
    reviewer_id: str | None = None
    input_tokens: int | None = None
    output_tokens: int | None = None

    def __post_init__(self) -> None:
        for name in ("benchmark_id", "task_digest", "provider_id", "model_id", "output_digest"):
            value = getattr(self, name)
            if not isinstance(value, str) or not value.strip():
                raise ValueError(f"{name} must be non-empty text.")
        for name in ("input_chars", "output_chars"):
            value = getattr(self, name)
            if not isinstance(value, int) or isinstance(value, bool) or value < 0:
                raise ValueError(f"{name} must be a non-negative integer.")
        if self.outcome not in ("success", "provider_error", "output_rejected"):
            raise ValueError("Unsupported benchmark outcome.")
        if self.elapsed_ms is not None and (
            not isinstance(self.elapsed_ms, int) or isinstance(self.elapsed_ms, bool) or self.elapsed_ms < 0
        ):
            raise ValueError("elapsed_ms must be a non-negative integer when supplied.")
        for name in ("input_tokens", "output_tokens"):
            value = getattr(self, name)
            if value is not None and (not isinstance(value, int) or isinstance(value, bool) or value < 0):
                raise ValueError(f"{name} must be a non-negative integer when supplied.")
        if self.human_score is not None:
            if not isinstance(self.human_score, int) or isinstance(self.human_score, bool) or not 1 <= self.human_score <= 5:
                raise ValueError("human_score must be an explicit integer from 1 to 5.")
            if not isinstance(self.reviewer_id, str) or not self.reviewer_id.strip():
                raise ValueError("A reviewer_id is required with a human_score.")
        elif self.reviewer_id is not None:
            raise ValueError("reviewer_id cannot be supplied without a human_score.")


@dataclass(frozen=True)
class ModelComparison:
    benchmark_id: str
    task_digest: str
    observations: tuple[BenchmarkObservation, ...]
    successful_runs: int
    human_rated_runs: int
    average_human_score: float | None
    average_elapsed_ms: float | None
    average_output_chars: float
    interpretation: str = (
        "Descriptive comparison only. Human ratings are subjective; elapsed time and "
        "character counts are not token counts or monetary cost."
    )


def compare_models(observations: Iterable[BenchmarkObservation]) -> ModelComparison:
    """Compare observations only when they share one benchmark and exact task digest."""
    items = tuple(observations)
    if not items:
        raise ValueError("At least one benchmark observation is required.")
    if any(not isinstance(item, BenchmarkObservation) for item in items):
        raise ValueError("All observations must be BenchmarkObservation instances.")
    benchmark_ids = {item.benchmark_id for item in items}
    task_digests = {item.task_digest for item in items}
    if len(benchmark_ids) != 1 or len(task_digests) != 1:
        raise ValueError("Model comparison requires the same benchmark_id and task_digest.")
    rated = [item.human_score for item in items if item.human_score is not None]
    timed = [item.elapsed_ms for item in items if item.elapsed_ms is not None]
    successful = [item for item in items if item.outcome == "success"]
    return ModelComparison(
        benchmark_id=items[0].benchmark_id,
        task_digest=items[0].task_digest,
        observations=items,
        successful_runs=len(successful),
        human_rated_runs=len(rated),
        average_human_score=(sum(rated) / len(rated) if rated else None),
        average_elapsed_ms=(sum(timed) / len(timed) if timed else None),
        average_output_chars=(
            sum(item.output_chars for item in items) / len(items)
        ),
    )


def comparison_to_json(comparison: ModelComparison) -> str:
    """Serialize a comparison deterministically without raw prompts or outputs."""
    payload = asdict(comparison)
    payload["observations"] = [asdict(item) for item in comparison.observations]
    return json.dumps(payload, ensure_ascii=False, sort_keys=True, indent=2) + "\n"


def digest_benchmark_task(task_text: str) -> str:
    """Return a stable digest so model runs can be checked against identical input."""
    if not isinstance(task_text, str) or not task_text.strip():
        raise ValueError("Benchmark task must be non-empty text.")
    return hashlib.sha256(task_text.encode("utf-8")).hexdigest()
