"""Provider-neutral, bounded task metadata validation.

This module validates task metadata only. It does not access repositories,
call models, grant approvals, or perform Git operations.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Any

MAX_TASK_CHARS = 4_000
MAX_PROJECT_CHARS = 120
MAX_PATHS = 40
MAX_PATH_CHARS = 240


class TaskContractError(ValueError):
    """Raised when a task request violates the declared contract."""


@dataclass(frozen=True)
class TaskSpec:
    task: str
    project: str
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
    if normalized.startswith("/") or ":" in normalized or has_control_chars or has_unsafe_component:
        raise TaskContractError("Absolute paths, traversal, metadata paths, and control characters are forbidden.")
    if "*" in normalized or "?" in normalized:
        raise TaskContractError("Wildcard paths are not accepted; provide explicit paths.")
    return normalized


def parse_task(data: Any) -> TaskSpec:
    """Validate a project task. Approval is handled separately by the workflow."""
    if not isinstance(data, dict):
        raise TaskContractError("Task request must be a JSON object.")

    task = data.get("task")
    if not isinstance(task, str) or not task.strip():
        raise TaskContractError("Task text is required.")
    if len(task) > MAX_TASK_CHARS:
        raise TaskContractError(f"Task text exceeds {MAX_TASK_CHARS} characters.")

    project = data.get("project")
    if not isinstance(project, str) or not project.strip() or len(project) > MAX_PROJECT_CHARS:
        raise TaskContractError("A valid project label is required.")

    raw_paths = data.get("allowed_paths")
    if not isinstance(raw_paths, list) or not raw_paths:
        raise TaskContractError("An explicit, non-empty allowed_paths list is required.")
    if len(raw_paths) > MAX_PATHS:
        raise TaskContractError(f"No more than {MAX_PATHS} paths may be listed.")

    paths = tuple(dict.fromkeys(_validate_path(path) for path in raw_paths))
    return TaskSpec(task=task.strip(), project=project.strip(), allowed_paths=paths)
