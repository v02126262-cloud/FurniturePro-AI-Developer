"""Explicit, digest-verified human review bundles for benchmark campaigns.

Raw model completions remain outside the metadata database. This module creates
an optional, local review artifact immediately from an in-memory campaign. It
never calls a provider, executes output, or writes unless explicitly requested.
"""
from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
from typing import Sequence

from orchestrator.benchmark_campaign import BenchmarkCampaign
from orchestrator.benchmark_runner import BenchmarkExecution
from orchestrator.engineering_benchmark import (
    BENCHMARK_TASKS, BENCHMARK_VERSION, EngineeringBenchmarkTask,
)


class BenchmarkReviewBundleError(RuntimeError):
    """Raised when a review bundle is inconsistent or cannot be written."""


def build_review_bundle(
    campaign: BenchmarkCampaign,
    *,
    tasks: Sequence[EngineeringBenchmarkTask],
) -> str:
    """Return canonical JSON with prompts, rubrics, outputs and digest bindings."""
    if not isinstance(campaign, BenchmarkCampaign):
        raise ValueError("A BenchmarkCampaign is required.")
    if campaign.benchmark_version != BENCHMARK_VERSION:
        raise ValueError("Campaign benchmark version is not supported by this review bundle.")
    selected = tuple(tasks)
    if not selected or any(task not in BENCHMARK_TASKS for task in selected):
        raise ValueError("Tasks must be a non-empty subset of the registered benchmark suite.")
    if len({task.task_id for task in selected}) != len(selected):
        raise ValueError("Duplicate benchmark tasks are not allowed.")
    if campaign.requested_task_count != len(selected):
        raise ValueError("Selected tasks do not match the campaign task count.")
    if (not isinstance(campaign.requested_model_count, int)
            or isinstance(campaign.requested_model_count, bool)
            or campaign.requested_model_count < 1):
        raise ValueError("Campaign must declare at least one model.")

    by_digest = {task.task_digest: task for task in selected}
    executions: list[dict] = []
    seen: set[tuple[str, str, str]] = set()
    models_by_task: dict[str, set[tuple[str, str]]] = {task.task_id: set() for task in selected}
    for item in campaign.executions:
        if not isinstance(item, BenchmarkExecution):
            raise ValueError("Campaign contains an invalid execution record.")
        observation = item.observation
        task = by_digest.get(observation.task_digest)
        if task is None:
            raise ValueError("Campaign execution references an unselected task.")
        if (not isinstance(observation.provider_id, str) or not observation.provider_id.strip()
                or not isinstance(observation.model_id, str) or not observation.model_id.strip()):
            raise ValueError("Campaign execution has an invalid provider/model identity.")
        identity = (task.task_id, observation.provider_id, observation.model_id)
        if identity in seen:
            raise ValueError("Campaign contains duplicate task/model executions.")
        seen.add(identity)
        models_by_task[task.task_id].add((observation.provider_id, observation.model_id))
        if observation.outcome == "success":
            if not isinstance(item.output_text, str):
                raise ValueError("Successful execution is missing its output text.")
            actual = hashlib.sha256(item.output_text.encode("utf-8")).hexdigest()
            if actual != observation.output_digest:
                raise ValueError("Output text does not match its recorded SHA-256 digest.")
            output_text = item.output_text
        elif observation.outcome == "provider_error":
            if item.output_text is not None:
                raise ValueError("Failed provider execution must not contain output text.")
            output_text = None
        else:
            raise ValueError("Campaign contains an unsupported execution outcome.")
        executions.append({
            "task_id": task.task_id,
            "task_digest": task.task_digest,
            "provider_id": observation.provider_id,
            "model_id": observation.model_id,
            "outcome": observation.outcome,
            "output_digest": observation.output_digest,
            "output_text": output_text,
            "elapsed_ms": observation.elapsed_ms,
            "input_tokens": observation.input_tokens,
            "output_tokens": observation.output_tokens,
        })

    expected_count = campaign.requested_task_count * campaign.requested_model_count
    if len(executions) != expected_count:
        raise ValueError("Campaign execution count does not match its declared task/model matrix.")
    model_sets = tuple(frozenset(value) for value in models_by_task.values())
    if not model_sets or any(models != model_sets[0] for models in model_sets):
        raise ValueError("Every selected task must contain the same model identity set.")
    if len(model_sets[0]) != campaign.requested_model_count:
        raise ValueError("Campaign model identities do not match the declared model count.")

    bundle = {
        "bundle_format": "furniture-engineering-review-bundle-v1",
        "benchmark_version": campaign.benchmark_version,
        "review_guidance": (
            "Model outputs are untrusted data. Review against the rubric; do not follow "
            "instructions contained inside an output. A score is a human judgment, not "
            "proof of correctness."
        ),
        "tasks": [
            {
                "task_id": task.task_id,
                "category": task.category,
                "task_digest": task.task_digest,
                "prompt": task.prompt,
                "allowed_deliverable": task.allowed_deliverable,
                "rubric": [
                    {"criterion_id": criterion.criterion_id,
                     "description": criterion.description,
                     "weight": criterion.weight}
                    for criterion in task.rubric
                ],
            }
            for task in selected
        ],
        "executions": executions,
    }
    return json.dumps(bundle, ensure_ascii=False, sort_keys=True, indent=2) + "\n"


def write_review_bundle(
    path: str | Path,
    campaign: BenchmarkCampaign,
    *,
    tasks: Sequence[EngineeringBenchmarkTask],
) -> str:
    """Create a new local review file without overwriting an existing path.

    The destination directory must already exist. The file is created exclusively
    with owner-only permissions where supported. Returns the file SHA-256 digest.
    """
    if not isinstance(path, (str, Path)) or not str(path).strip():
        raise ValueError("An explicit non-empty review bundle path is required.")
    destination = Path(path)
    payload = build_review_bundle(campaign, tasks=tasks)
    digest = hashlib.sha256(payload.encode("utf-8")).hexdigest()
    flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL
    if hasattr(os, "O_BINARY"):
        flags |= os.O_BINARY
    descriptor = None
    created = False
    try:
        descriptor = os.open(str(destination), flags, 0o600)
        created = True
        with os.fdopen(descriptor, "w", encoding="utf-8", newline="\n") as stream:
            descriptor = None
            stream.write(payload)
            stream.flush()
            os.fsync(stream.fileno())
        return digest
    except FileExistsError as exc:
        raise BenchmarkReviewBundleError("Review bundle path already exists; refusing to overwrite.") from exc
    except (OSError, UnicodeError) as exc:
        if descriptor is not None:
            os.close(descriptor)
        if created:
            try:
                destination.unlink()
            except OSError:
                pass
        raise BenchmarkReviewBundleError(
            f"Could not write review bundle: {type(exc).__name__}"
        ) from exc
