"""Strict, dependency-free task contract validation.

This module validates task metadata only. It does not grant authorization,
access repositories, call models, or perform Git operations.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Any

TARGET_REPOSITORY = "v02126262-cloud/FurniturePro"
ALLOWED_BASE_BRANCH = "feature/database-migrations"
MAX_TASK_CHARS = 4_000
MAX_PATHS = 40
MAX_PATH_CHARS = 240


class TaskContractError(ValueError):
    """Raised when a task request violates the declared contract."""


@dataclass(frozen=True)
class TaskSpec:
    task: str
    target_repository: str
    base_branch: str
    allowed_paths: tuple[str, ...]


def _validate_path(path: Any) -> str:
    if not isinstance(path, str) or not path or len(path) > MAX_PATH_CHARS:
        raise TaskContractError("Each allowed path must be a non-empty string within the length limit.")

    # Normalize Windows separators before validating so traversal checks cannot
    # be bypassed by a path that will later be interpreted on another platform.
    normalized = path.replace("\\", "/")
    parts = normalized.split("/")
    has_control_chars = any(ord(char) < 32 or ord(char) == 127 for char in normalized)
    has_unsafe_component = any(
        part in {"", ".", ".."} or part.casefold() == ".git"
        for part in parts
    )

    # Reject drive prefixes and NTFS alternate data stream syntax. The
    # orchestrator may eventually run on Windows even though CI currently uses
    # Linux, so path validation must be platform-independent.
    if (
        normalized.startswith("/")
        or ":" in normalized
        or has_control_chars
        or has_unsafe_component
    ):
        raise TaskContractError(f"Unsafe path entry: {path!r}")
    if "*" in normalized or "?" in normalized:
        raise TaskContractError("Wildcard paths are not accepted; provide explicit paths.")
    return normalized


def parse_task(data: Any) -> TaskSpec:
    """Validate a task description. Approval is deliberately not represented here."""
    if not isinstance(data, dict):
        raise TaskContractError("Task request must be a JSON object.")

    task = data.get("task")
    if not isinstance(task, str) or not task.strip():
        raise TaskContractError("Task text is required.")
    if len(task) > MAX_TASK_CHARS:
        raise TaskContractError(f"Task text exceeds {MAX_TASK_CHARS} characters.")

    repository = data.get("target_repository")
    if repository != TARGET_REPOSITORY:
        raise TaskContractError("Target repository is not the approved Furniture PRO repository.")

    base_branch = data.get("base_branch")
    if base_branch != ALLOWED_BASE_BRANCH:
        raise TaskContractError(
            f"Base branch must be {ALLOWED_BASE_BRANCH!r}; automated writes to main are forbidden."
        )

    raw_paths = data.get("allowed_paths")
    if not isinstance(raw_paths, list) or not raw_paths:
        raise TaskContractError("An explicit, non-empty allowed_paths list is required.")
    if len(raw_paths) > MAX_PATHS:
        raise TaskContractError(f"No more than {MAX_PATHS} paths may be listed.")

    paths = tuple(dict.fromkeys(_validate_path(path) for path in raw_paths))
    return TaskSpec(
        task=task.strip(),
        target_repository=repository,
        base_branch=base_branch,
        allowed_paths=paths,
    )
