"""Stage only explicitly scoped files into a private, secret-minimized workspace.

Source files are opened component-by-component with O_NOFOLLOW and copied by file
descriptor. The staging tree contains no unlisted repository files or credentials.
"""
from __future__ import annotations

from dataclasses import dataclass
import os
import re
import stat
import tempfile
from pathlib import Path, PurePosixPath

from .sandbox import MAX_FILE_BYTES, SandboxPlan, SandboxPolicyError, build_sandbox_plan
from .task_contract import TaskSpec

MAX_STAGED_FILES = 40
MAX_STAGED_FILE_BYTES = MAX_FILE_BYTES
MAX_STAGED_TOTAL_BYTES = 100 * 1024 * 1024
_SAFE_RELATIVE_PATH = re.compile(r"^[A-Za-z0-9_./ -]+$")


class WorkspaceStagingError(ValueError):
    """Raised when a source workspace cannot be staged safely."""


@dataclass
class StagedWorkspace:
    root: str
    write_paths: tuple[str, ...]
    _temporary_directory: tempfile.TemporaryDirectory

    def cleanup(self) -> None:
        self._temporary_directory.cleanup()

    def __enter__(self) -> "StagedWorkspace":
        return self

    def __exit__(self, exc_type, exc, traceback) -> None:
        self.cleanup()


def _open_absolute_directory(path: str) -> int:
    if not isinstance(path, str) or not path.startswith("/"):
        raise WorkspaceStagingError("Source workspace must be an absolute POSIX path.")
    parts = path.split("/")[1:]
    if not parts or any(part in {"", ".", ".."} for part in parts):
        raise WorkspaceStagingError("Source workspace path must be normalized.")
    flags = os.O_RDONLY | getattr(os, "O_DIRECTORY", 0) | getattr(os, "O_NOFOLLOW", 0)
    if not getattr(os, "O_NOFOLLOW", 0) or not getattr(os, "O_DIRECTORY", 0):
        raise WorkspaceStagingError("This platform lacks required no-follow directory primitives.")
    current = os.open("/", flags)
    try:
        for part in parts:
            next_fd = os.open(part, flags, dir_fd=current)
            os.close(current)
            current = next_fd
        return current
    except OSError as exc:
        os.close(current)
        raise WorkspaceStagingError("Source workspace contains a symlink or inaccessible directory.") from exc


def _copy_file(source_fd: int, destination: Path, writable: bool, expected_size: int) -> int:
    source_before = os.fstat(source_fd)
    if not stat.S_ISREG(source_before.st_mode) or source_before.st_nlink != 1:
        raise WorkspaceStagingError("Only single-link regular source files may be staged.")
    if source_before.st_size > MAX_STAGED_FILE_BYTES:
        raise WorkspaceStagingError("A source file exceeds the staging size limit.")
    destination.parent.mkdir(mode=0o755, parents=True, exist_ok=True)
    flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0)
    target_fd = os.open(destination, flags, 0o600)
    copied = 0
    try:
        while True:
            chunk = os.read(source_fd, 1024 * 1024)
            if not chunk:
                break
            copied += len(chunk)
            if copied > MAX_STAGED_FILE_BYTES:
                raise WorkspaceStagingError("A source file grew beyond the staging size limit.")
            view = memoryview(chunk)
            while view:
                written = os.write(target_fd, view)
                if written <= 0:
                    raise WorkspaceStagingError("Staged file write made no progress.")
                view = view[written:]
        source_after = os.fstat(source_fd)
        if (
            copied != expected_size or source_before.st_size != source_after.st_size
            or source_before.st_mtime_ns != source_after.st_mtime_ns
            or source_before.st_ctime_ns != source_after.st_ctime_ns
            or source_before.st_ino != source_after.st_ino
            or source_before.st_nlink != source_after.st_nlink
        ):
            raise WorkspaceStagingError("A source file changed while it was being staged.")
        os.fchmod(target_fd, 0o666 if writable else 0o444)
        return copied
    finally:
        os.close(target_fd)


def stage_allowed_files(
    spec: TaskSpec, plan: SandboxPlan, source_root: str
) -> StagedWorkspace:
    """Copy only TaskSpec.allowed_paths; all other source files remain invisible."""
    if not isinstance(spec, TaskSpec) or not isinstance(plan, SandboxPlan):
        raise WorkspaceStagingError("A validated TaskSpec and SandboxPlan are required.")
    try:
        canonical = build_sandbox_plan(
            spec, plan.task_id, plan.argv, plan.write_paths,
            timeout_seconds=plan.timeout_seconds, memory_mb=plan.memory_mb,
        )
    except (SandboxPolicyError, TypeError) as exc:
        raise WorkspaceStagingError("Sandbox plan is not canonical.") from exc
    if canonical != plan:
        raise WorkspaceStagingError("Sandbox plan differs from the canonical policy result.")
    if (
        not spec.allowed_paths or len(spec.allowed_paths) > MAX_STAGED_FILES
        or len(set(spec.allowed_paths)) != len(spec.allowed_paths)
    ):
        raise WorkspaceStagingError("Task scope must contain 1-40 unique explicit file paths.")
    source_root_fd = _open_absolute_directory(source_root)
    temporary = None
    try:
        temporary = tempfile.TemporaryDirectory(prefix="ai-developer-sandbox-")
        staged_root = Path(temporary.name) / "workspace"
        staged_root.mkdir(mode=0o755)
        os.chmod(staged_root, 0o755)
    except OSError as exc:
        os.close(source_root_fd)
        if temporary is not None:
            temporary.cleanup()
        raise WorkspaceStagingError("A private staging directory could not be created.") from exc
    total = 0
    success = False
    write_set = set(plan.write_paths)
    try:
        for relative in spec.allowed_paths:
            if not isinstance(relative, str) or not _SAFE_RELATIVE_PATH.fullmatch(relative):
                raise WorkspaceStagingError("Allowed paths contain unsupported characters.")
            rel = PurePosixPath(relative)
            if (
                rel.is_absolute() or rel.as_posix() != relative
                or any(part in {"", ".", ".."} for part in relative.split("/"))
            ):
                raise WorkspaceStagingError("Allowed paths must be canonical relative file paths.")
            parent_fd = os.dup(source_root_fd)
            try:
                for part in rel.parts[:-1]:
                    flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
                    next_fd = os.open(part, flags, dir_fd=parent_fd)
                    os.close(parent_fd)
                    parent_fd = next_fd
                source_fd = os.open(rel.parts[-1], os.O_RDONLY | os.O_NOFOLLOW, dir_fd=parent_fd)
                try:
                    before = os.fstat(source_fd)
                    if not stat.S_ISREG(before.st_mode) or before.st_nlink != 1:
                        raise WorkspaceStagingError("Allowed paths must resolve to single-link regular files.")
                    total += before.st_size
                    if total > MAX_STAGED_TOTAL_BYTES:
                        raise WorkspaceStagingError("The total staged content exceeds the size limit.")
                    target = staged_root.joinpath(*rel.parts)
                    _copy_file(source_fd, target, relative in write_set, before.st_size)
                    for directory in target.parents:
                        if directory == staged_root.parent:
                            break
                        os.chmod(directory, 0o755)
                finally:
                    os.close(source_fd)
            finally:
                os.close(parent_fd)
        os.close(source_root_fd)
        source_root_fd = -1
        result = StagedWorkspace(str(staged_root), tuple(plan.write_paths), temporary)
        success = True
        return result
    except (OSError, WorkspaceStagingError) as exc:
        if isinstance(exc, WorkspaceStagingError):
            raise
        raise WorkspaceStagingError("A scoped source file could not be staged safely.") from exc
    finally:
        if source_root_fd >= 0:
            os.close(source_root_fd)
        if not success:
            temporary.cleanup()
