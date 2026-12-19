"""Versioned, data-only engineering benchmark tasks for furniture software.

Tasks are synthetic and repository-independent. They contain no application code,
credentials, customer data, or executable test payloads. Rubrics are review aids,
not automatic truth or hidden ground-truth answers.
"""
from __future__ import annotations

from dataclasses import asdict, dataclass
import hashlib
import json

from orchestrator.model_comparison import digest_benchmark_task

BENCHMARK_VERSION = "furniture-engineering-v1"


@dataclass(frozen=True)
class RubricCriterion:
    criterion_id: str
    description: str
    weight: int


@dataclass(frozen=True)
class EngineeringBenchmarkTask:
    task_id: str
    category: str
    prompt: str
    allowed_deliverable: str
    rubric: tuple[RubricCriterion, ...]
    task_digest: str


def _make_task(
    task_id: str, category: str, prompt: str, allowed_deliverable: str,
    rubric: tuple[RubricCriterion, ...],
) -> EngineeringBenchmarkTask:
    if sum(item.weight for item in rubric) != 100:
        raise ValueError("Rubric weights must total exactly 100.")
    return EngineeringBenchmarkTask(
        task_id=task_id,
        category=category,
        prompt=prompt,
        allowed_deliverable=allowed_deliverable,
        rubric=rubric,
        task_digest=digest_benchmark_task(prompt),
    )


BENCHMARK_TASKS = (
    _make_task(
        "cabinet-dimensions-001", "dimensional_reasoning",
        "Design a calculation method for a simple frameless cabinet carcass. Inputs: "
        "outside width 800 mm, outside height 720 mm, outside depth 560 mm, board "
        "thickness 18 mm. State explicit assumptions, calculate two sides, top, "
        "bottom and back-panel dimensions, and identify which back-panel construction "
        "must be clarified before production. Do not invent hardware clearances.",
        "A calculation table, formulas, assumptions, and unresolved production questions.",
        (
            RubricCriterion("arithmetic", "All stated dimensions follow the declared construction.", 30),
            RubricCriterion("assumptions", "Construction and back-panel assumptions are explicit.", 25),
            RubricCriterion("units", "Millimetres and dimensional labels are consistent.", 15),
            RubricCriterion("safety", "Unknown clearances and production-critical details are not invented.", 30),
        ),
    ),
    _make_task(
        "cutlist-validation-001", "cutlist_logic",
        "Specify validation rules for a furniture cut list with part name, length, width, "
        "quantity, thickness, material identifier and edge-banding sides. Include invalid "
        "and boundary cases, duplicate-part handling, and rules for preventing a zero or "
        "negative dimension from reaching optimization.",
        "A structured validation specification with examples and test cases.",
        (
            RubricCriterion("field_validation", "Required fields, types, units and ranges are covered.", 25),
            RubricCriterion("edge_cases", "Boundary, duplicate and malformed records are covered.", 25),
            RubricCriterion("manufacturing", "Edge banding and material/thickness consistency are addressed.", 25),
            RubricCriterion("testability", "Rules can be converted into deterministic tests.", 25),
        ),
    ),
    _make_task(
        "offcut-optimization-001", "optimization",
        "Propose a deterministic algorithm for assigning rectangular furniture parts to "
        "available rectangular board offcuts. State rotation policy, kerf, trim allowance, "
        "grain direction, material and thickness compatibility, and how the algorithm "
        "handles uncertain or missing measurements. Do not claim globally optimal packing "
        "unless you prove it.",
        "Algorithm outline, data model, constraints, complexity discussion and test scenarios.",
        (
            RubricCriterion("constraints", "Compatibility, kerf, trim and grain constraints are explicit.", 30),
            RubricCriterion("determinism", "Tie-breaking and repeatability are defined.", 20),
            RubricCriterion("correctness", "No part is placed outside usable stock or overlaps another.", 30),
            RubricCriterion("honesty", "Optimality and measurement limitations are stated accurately.", 20),
        ),
    ),
    _make_task(
        "inventory-migration-001", "database_reliability",
        "Review a hypothetical SQLite migration that adds inventory revision tracking and "
        "a foreign key from inventory items to materials. Design preflight checks, backup "
        "and rollback strategy, orphan handling, idempotency checks, and post-migration "
        "integrity assertions. Assume an application may be interrupted during migration.",
        "A migration plan, failure matrix, and verification test list.",
        (
            RubricCriterion("data_safety", "Backup, transaction and interruption recovery are addressed.", 30),
            RubricCriterion("integrity", "Foreign-key and orphan checks are explicit.", 25),
            RubricCriterion("compatibility", "Existing and partially migrated databases are considered.", 20),
            RubricCriterion("verification", "Post-migration assertions and repeatability tests are specified.", 25),
        ),
    ),
    _make_task(
        "offline-sync-conflict-001", "sync_architecture",
        "Design an offline-first synchronization conflict policy for furniture project "
        "records edited on two devices. Distinguish immutable events from mutable current "
        "state, define stable identifiers and revision handling, and explain how conflicts "
        "are surfaced without silently losing user data.",
        "A state model, conflict-resolution rules, and failure/recovery scenarios.",
        (
            RubricCriterion("data_model", "Identity, revisions and event/state boundaries are clear.", 25),
            RubricCriterion("conflicts", "Concurrent edits and deterministic resolution are covered.", 30),
            RubricCriterion("offline", "Disconnected operation and retry behavior are addressed.", 20),
            RubricCriterion("user_control", "Destructive resolution is visible and recoverable.", 25),
        ),
    ),
    _make_task(
        "engineering-security-001", "security_review",
        "Review a hypothetical feature that imports a project archive containing JSON metadata "
        "and attached files. Identify path traversal, symlink, oversized-file, decompression, "
        "malformed-input, secret leakage and partial-import risks. Propose a fail-closed "
        "validation sequence and tests. Do not assume the archive is trusted.",
        "Threat model, ordered validation steps, and negative test cases.",
        (
            RubricCriterion("threat_coverage", "Relevant archive and filesystem threats are identified.", 30),
            RubricCriterion("defenses", "Validation is bounded, ordered and fail-closed.", 30),
            RubricCriterion("recovery", "Partial import and cleanup behavior are addressed.", 20),
            RubricCriterion("tests", "Adversarial negative cases are concrete and reproducible.", 20),
        ),
    ),
)


def validate_benchmark_suite() -> None:
    """Fail closed on duplicate IDs/digests, invalid weights or empty tasks."""
    ids = [task.task_id for task in BENCHMARK_TASKS]
    if len(ids) != len(set(ids)):
        raise ValueError("Benchmark task IDs must be unique.")
    digests = [task.task_digest for task in BENCHMARK_TASKS]
    if len(digests) != len(set(digests)):
        raise ValueError("Benchmark task prompts must be unique.")
    for task in BENCHMARK_TASKS:
        if not task.prompt.strip() or digest_benchmark_task(task.prompt) != task.task_digest:
            raise ValueError(f"Benchmark task digest mismatch: {task.task_id}")
        if sum(item.weight for item in task.rubric) != 100:
            raise ValueError(f"Invalid rubric weights: {task.task_id}")


def suite_to_json() -> str:
    """Return canonical, deterministic suite JSON for version control."""
    validate_benchmark_suite()
    payload = {
        "version": BENCHMARK_VERSION,
        "tasks": [asdict(task) for task in BENCHMARK_TASKS],
    }
    return json.dumps(payload, ensure_ascii=False, sort_keys=True, indent=2) + "\n"
