"""Read-only preflight for exact Docker workspace bind mounts.

This checks the current filesystem state only. It does not prevent TOCTOU races;
a future executor must stage a private workspace or hold a trusted workspace lock.
"""
from __future__ import annotations

from dataclasses import dataclass
import os
import stat
from pathlib import Path, PurePosixPath

from .sandbox import SandboxPlan
from .task_contract import TaskSpec


class WorkspaceValidationError(ValueError):
    """Raised when a workspace or writable mount is unsafe."""


@dataclass(frozen=True)
class VerifiedWorkspace:
    root: str
    writable_files: tuple[str, ...]


def _reject_symlink_components(path: Path) -> None:
    current = Path(path.anchor)
    for part in path.parts[1:]:
        current = current / part
        try:
            info = current.lstat()
        except OSError as exc:
            raise WorkspaceValidationError("Workspace path component is missing or inaccessible.") from exc
        if stat.S_ISLNK(info.st_mode):
            raise WorkspaceValidationError("Symlinks are forbidden in workspace and writable path components.")


def _verify_exact_scoped_tree(root: Path, allowed_paths: tuple[str, ...]) -> None:
    """Reject every file or directory not needed by the explicit task file list."""
    expected_files = set(allowed_paths)
    allowed_dirs: set[str] = set()
    for relative in expected_files:
        parts = PurePosixPath(relative).parts
        for index in range(1, len(parts)):
            allowed_dirs.add("/".join(parts[:index]))
    found_files: set[str] = set()

    def walk(directory: Path, prefix: str = "") -> None:
        try:
            entries = list(os.scandir(directory))
        except OSError as exc:
            raise WorkspaceValidationError("A staged workspace directory cannot be inspected.") from exc
        for entry in entries:
            relative = f"{prefix}/{entry.name}" if prefix else entry.name
            try:
                info = entry.stat(follow_symlinks=False)
            except OSError as exc:
                raise WorkspaceValidationError("A staged workspace entry cannot be inspected.") from exc
            if stat.S_ISLNK(info.st_mode):
                raise WorkspaceValidationError("Symlinks are forbidden anywhere in the staged workspace.")
            if stat.S_ISDIR(info.st_mode):
                if relative not in allowed_dirs:
                    raise WorkspaceValidationError("The staged workspace contains an unapproved directory.")
                walk(Path(entry.path), relative)
            elif stat.S_ISREG(info.st_mode):
                if relative not in expected_files or info.st_nlink != 1:
                    raise WorkspaceValidationError("The staged workspace contains an unapproved or hard-linked file.")
                found_files.add(relative)
            else:
                raise WorkspaceValidationError("Special files are forbidden in the staged workspace.")
    root_flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
    try:
        root_fd = os.open(root, root_flags)
    except OSError as exc:
        raise WorkspaceValidationError("The staged workspace root cannot be opened without following links.") from exc
    try:
        def walk_fd(directory_fd: int, prefix: str = "") -> None:
            with os.scandir(directory_fd) as entries:
                for entry in entries:
                    relative = f"{prefix}/{entry.name}" if prefix else entry.name
                    info = entry.stat(follow_symlinks=False)
                    if stat.S_ISLNK(info.st_mode):
                        raise WorkspaceValidationError("Symlinks are forbidden anywhere in the staged workspace.")
                    if stat.S_ISDIR(info.st_mode):
                        if relative not in allowed_dirs:
                            raise WorkspaceValidationError("The staged workspace contains an unapproved directory.")
                        child_fd = os.open(entry.name, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=directory_fd)
                        try:
                            walk_fd(child_fd, relative)
                        finally:
                            os.close(child_fd)
                    elif stat.S_ISREG(info.st_mode):
                        if relative not in expected_files or info.st_nlink != 1:
                            raise WorkspaceValidationError("The staged workspace contains an unapproved or hard-linked file.")
                        found_files.add(relative)
                    else:
                        raise WorkspaceValidationError("Special files are forbidden in the staged workspace.")
        walk_fd(root_fd)
    except OSError as exc:
        raise WorkspaceValidationError("The staged workspace changed or could not be inspected safely.") from exc
    finally:
        os.close(root_fd)
    if found_files != expected_files:
        raise WorkspaceValidationError("The staged workspace must contain every approved file and no other files.")

def verify_workspace_mounts(
    spec: TaskSpec, plan: SandboxPlan, workspace_root: str
) -> VerifiedWorkspace:
    """Require a real workspace and pre-existing single-link regular writable files."""
    if not isinstance(spec, TaskSpec) or not isinstance(plan, SandboxPlan):
        raise WorkspaceValidationError("A validated TaskSpec and SandboxPlan are required.")
    if plan.task_id == "" or any(path not in spec.allowed_paths for path in plan.write_paths):
        raise WorkspaceValidationError("The plan writable paths exceed the approved task scope.")
    if not isinstance(workspace_root, str) or not workspace_root.startswith("/"):
        raise WorkspaceValidationError("workspace_root must be an absolute POSIX path.")
    raw_parts = workspace_root.split("/")[1:]
    if not raw_parts or any(part in {"", ".", ".."} for part in raw_parts):
        raise WorkspaceValidationError("workspace_root must be normalized.")
    root = Path(workspace_root)
    _reject_symlink_components(root)
    try:
        root_info = root.lstat()
    except OSError as exc:
        raise WorkspaceValidationError("Workspace root is missing or inaccessible.") from exc
    if not stat.S_ISDIR(root_info.st_mode):
        raise WorkspaceValidationError("Workspace root must be a real directory.")
    _verify_exact_scoped_tree(root, spec.allowed_paths)
    verified: list[str] = []
    for relative in plan.write_paths:
        rel = PurePosixPath(relative)
        if rel.is_absolute() or any(part in {"", ".", ".."} for part in relative.split("/")) or rel.as_posix() != relative:
            raise WorkspaceValidationError("Writable paths must be canonical relative paths.")
        target = root.joinpath(*rel.parts)
        _reject_symlink_components(target)
        try:
            info = target.lstat()
        except OSError as exc:
            raise WorkspaceValidationError("Writable file is missing or inaccessible.") from exc
        if not stat.S_ISREG(info.st_mode):
            raise WorkspaceValidationError("Only existing regular files may be mounted writable; directories and special files are denied.")
        if info.st_nlink != 1:
            raise WorkspaceValidationError("Hard-linked writable files are denied.")
        verified.append(str(target))
    return VerifiedWorkspace(root=str(root), writable_files=tuple(verified))
