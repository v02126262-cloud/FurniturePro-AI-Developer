"""Post-run audit for a sandbox workspace; this module never starts a process."""
from __future__ import annotations

from dataclasses import dataclass
import hashlib
import os
import stat
from pathlib import Path, PurePosixPath

from .sandbox import SandboxPlan
from .sandbox_workspace import (
    MAX_WORKSPACE_FILE_BYTES,
    MAX_WORKSPACE_FILES,
    MAX_WORKSPACE_TOTAL_BYTES,
    WorkspaceValidationError,
    verify_workspace_mounts,
)
from .task_contract import TaskSpec


class SandboxAuditError(ValueError):
    """Raised when a sandbox output violates its approved workspace contract."""


@dataclass(frozen=True)
class WorkspaceFileState:
    path: str
    size: int
    sha256: str


@dataclass(frozen=True)
class WorkspaceSnapshot:
    files: tuple[WorkspaceFileState, ...]
    total_bytes: int


@dataclass(frozen=True)
class SandboxAudit:
    changed_files: tuple[str, ...]
    snapshot: WorkspaceSnapshot


def _hash_file(root: Path, relative: str) -> WorkspaceFileState:
    parts = PurePosixPath(relative).parts
    parent_fd = os.open(root, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        for part in parts[:-1]:
            next_fd = os.open(part, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=parent_fd)
            previous_fd = parent_fd
            parent_fd = next_fd
            os.close(previous_fd)
        fd = os.open(parts[-1], os.O_RDONLY | os.O_NOFOLLOW, dir_fd=parent_fd)
        try:
            before = os.fstat(fd)
            if not stat.S_ISREG(before.st_mode) or before.st_nlink != 1:
                raise SandboxAuditError("Workspace outputs must be single-link regular files.")
            if before.st_size > MAX_WORKSPACE_FILE_BYTES:
                raise SandboxAuditError("A workspace output exceeds the per-file size limit.")
            digest = hashlib.sha256()
            count = 0
            while True:
                chunk = os.read(fd, 1024 * 1024)
                if not chunk:
                    break
                count += len(chunk)
                if count > MAX_WORKSPACE_FILE_BYTES:
                    raise SandboxAuditError("A workspace output grew beyond the per-file size limit.")
                digest.update(chunk)
            after = os.fstat(fd)
            if (
                count != before.st_size or before.st_size != after.st_size
                or before.st_mtime_ns != after.st_mtime_ns
                or before.st_ctime_ns != after.st_ctime_ns
                or before.st_ino != after.st_ino or before.st_nlink != after.st_nlink
            ):
                raise SandboxAuditError("A workspace file changed during the post-run audit.")
            return WorkspaceFileState(relative, count, digest.hexdigest())
        finally:
            os.close(fd)
    except OSError as exc:
        raise SandboxAuditError("A workspace file could not be audited safely.") from exc
    finally:
        os.close(parent_fd)


def snapshot_workspace(spec: TaskSpec, plan: SandboxPlan, workspace_root: str) -> WorkspaceSnapshot:
    """Capture a bounded content baseline before an approved sandbox run."""
    try:
        verify_workspace_mounts(spec, plan, workspace_root)
    except WorkspaceValidationError as exc:
        raise SandboxAuditError("Workspace failed pre-audit validation.") from exc
    if len(spec.allowed_paths) > min(plan.file_limit, MAX_WORKSPACE_FILES):
        raise SandboxAuditError("Workspace file count exceeds the approved limit.")
    root = Path(workspace_root)
    states = tuple(_hash_file(root, path) for path in sorted(spec.allowed_paths))
    total = sum(item.size for item in states)
    if total > MAX_WORKSPACE_TOTAL_BYTES:
        raise SandboxAuditError("Workspace content exceeds the total size limit.")
    return WorkspaceSnapshot(states, total)


def audit_sandbox_outputs(
    spec: TaskSpec,
    plan: SandboxPlan,
    workspace_root: str,
    before: WorkspaceSnapshot,
) -> SandboxAudit:
    """Reject extra files, immutable-file edits, and any unapproved file mutation."""
    if not isinstance(before, WorkspaceSnapshot):
        raise SandboxAuditError("A trusted pre-execution workspace snapshot is required.")
    after = snapshot_workspace(spec, plan, workspace_root)
    prior = {item.path: item for item in before.files}
    current = {item.path: item for item in after.files}
    if set(prior) != set(current):
        raise SandboxAuditError("The sandbox changed the approved workspace file set.")
    changed = tuple(sorted(
        path for path in prior
        if prior[path].size != current[path].size or prior[path].sha256 != current[path].sha256
    ))
    writable = set(plan.write_paths)
    if any(path not in writable for path in changed):
        raise SandboxAuditError("The sandbox modified a file that was not approved for writing.")
    return SandboxAudit(changed_files=changed, snapshot=after)
