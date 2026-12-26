"""Read-only preflight for exact Docker workspace bind mounts.

This validates the filesystem state at inspection time; it is not itself a
TOCTOU lock. For execution, callers should use the fd-based private staging
path in sandbox_staging/sandbox_session and revalidate that staged tree
immediately before launch. Direct source-workspace validation alone is not
sufficient authorization to execute against a mutable repository directory.
"""
from __future__ import annotations

from dataclasses import dataclass
import hashlib
import json
import os
import stat
from pathlib import Path, PurePosixPath

from .sandbox import MAX_FILE_BYTES, SandboxPlan
from .task_contract import TaskSpec


MAX_WORKSPACE_FILES = 40
MAX_WORKSPACE_FILE_BYTES = MAX_FILE_BYTES
MAX_WORKSPACE_TOTAL_BYTES = 100 * 1024 * 1024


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


def _verify_exact_scoped_tree(
    root: Path, allowed_paths: tuple[str, ...], write_paths: tuple[str, ...]
) -> None:
    """Reject every file or directory not needed by the explicit task file list."""
    if not allowed_paths or len(allowed_paths) > MAX_WORKSPACE_FILES or len(set(allowed_paths)) != len(allowed_paths):
        raise WorkspaceValidationError("Workspace scope must contain 1-40 unique file paths.")
    expected_files = set(allowed_paths)
    allowed_dirs: set[str] = set()
    for relative in expected_files:
        parts = PurePosixPath(relative).parts
        for index in range(1, len(parts)):
            allowed_dirs.add("/".join(parts[:index]))
    found_files: set[str] = set()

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
                        if info.st_mode & 0o7777 != 0o755:
                            raise WorkspaceValidationError("Staged directories must be mode 0755.")
                        if relative not in allowed_dirs:
                            raise WorkspaceValidationError("The staged workspace contains an unapproved directory.")
                        child_fd = os.open(entry.name, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=directory_fd)
                        try:
                            walk_fd(child_fd, relative)
                        finally:
                            os.close(child_fd)
                    elif stat.S_ISREG(info.st_mode):
                        expected_mode = 0o666 if relative in write_paths else 0o444
                        if relative not in expected_files or info.st_nlink != 1:
                            raise WorkspaceValidationError("The staged workspace contains an unapproved or hard-linked file.")
                        if info.st_mode & 0o7777 != expected_mode:
                            raise WorkspaceValidationError("Staged file permissions do not match the read/write scope.")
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
    _verify_exact_scoped_tree(root, spec.allowed_paths, plan.write_paths)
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


def workspace_content_fingerprint(
    spec: TaskSpec, plan: SandboxPlan, workspace_root: str
) -> str:
    """Hash every exact scoped file by content using no-follow file descriptors."""
    verify_workspace_mounts(spec, plan, workspace_root)
    root = Path(workspace_root)
    try:
        root_fd = os.open(root, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    except OSError as exc:
        raise WorkspaceValidationError("Workspace root could not be opened safely for fingerprinting.") from exc
    entries: list[dict[str, object]] = []
    total_bytes = 0
    try:
        for relative in sorted(spec.allowed_paths):
            rel = PurePosixPath(relative)
            parent_fd = os.dup(root_fd)
            try:
                for part in rel.parts[:-1]:
                    next_fd = os.open(
                        part, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW,
                        dir_fd=parent_fd,
                    )
                    os.close(parent_fd)
                    parent_fd = next_fd
                file_fd = os.open(rel.parts[-1], os.O_RDONLY | os.O_NOFOLLOW, dir_fd=parent_fd)
                try:
                    before = os.fstat(file_fd)
                    if not stat.S_ISREG(before.st_mode) or before.st_nlink != 1:
                        raise WorkspaceValidationError("Only single-link regular files can be fingerprinted.")
                    if before.st_size > MAX_WORKSPACE_FILE_BYTES:
                        raise WorkspaceValidationError("A scoped file exceeds the fingerprint size limit.")
                    total_bytes += before.st_size
                    if total_bytes > MAX_WORKSPACE_TOTAL_BYTES:
                        raise WorkspaceValidationError("Scoped workspace content exceeds the total size limit.")
                    digest = hashlib.sha256()
                    read_bytes = 0
                    while True:
                        chunk = os.read(file_fd, 1024 * 1024)
                        if not chunk:
                            break
                        read_bytes += len(chunk)
                        digest.update(chunk)
                    after = os.fstat(file_fd)
                    if (
                        read_bytes != before.st_size or before.st_size != after.st_size
                        or before.st_mtime_ns != after.st_mtime_ns
                        or before.st_ctime_ns != after.st_ctime_ns
                        or before.st_ino != after.st_ino
                        or before.st_nlink != after.st_nlink
                    ):
                        raise WorkspaceValidationError("A scoped file changed while being fingerprinted.")
                    entries.append({
                        "path": relative,
                        "size": read_bytes,
                        "sha256": digest.hexdigest(),
                    })
                finally:
                    os.close(file_fd)
            finally:
                os.close(parent_fd)
    except OSError as exc:
        raise WorkspaceValidationError("A scoped file could not be fingerprinted safely.") from exc
    finally:
        os.close(root_fd)
    payload = json.dumps(
        {"files": entries}, ensure_ascii=False, sort_keys=True, separators=(",", ":")
    ).encode("utf-8")
    return hashlib.sha256(payload).hexdigest()
