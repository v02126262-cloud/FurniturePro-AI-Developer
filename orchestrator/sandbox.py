"""Validate sandbox execution plans without executing any command.

This module is a policy boundary only. A real sandbox backend must independently
enforce the returned limits (filesystem isolation, network denial, and resource
quotas) before it can execute anything.
"""
from __future__ import annotations

from dataclasses import dataclass
import hashlib
import json
import re

from .task_contract import TaskSpec

MAX_COMMAND_ARGS = 64
MAX_ARG_CHARS = 512
MAX_TIMEOUT_SECONDS = 600
MAX_MEMORY_MB = 4096
MAX_OUTPUT_BYTES = 10_000_000
MAX_FILES = 1000
MAX_FILE_BYTES = 10 * 1024 * 1024
_TASK_ID = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")
_SHELL_EXECUTABLES = {"sh", "bash", "dash", "zsh", "cmd", "cmd.exe", "powershell", "pwsh"}


class SandboxPolicyError(ValueError):
    """Raised when a proposed execution plan exceeds the sandbox policy."""


@dataclass(frozen=True)
class SandboxPolicy:
    allowed_argv_prefixes: tuple[tuple[str, ...], ...] = (
        ("python", "-m", "unittest"),
        ("python", "-m", "compileall"),
    )
    max_timeout_seconds: int = 120
    max_memory_mb: int = 512
    max_output_bytes: int = 1_000_000
    max_files: int = 100
    max_file_bytes: int = MAX_FILE_BYTES
    network_enabled: bool = False
    shell_enabled: bool = False

    def __post_init__(self) -> None:
        if not isinstance(self.allowed_argv_prefixes, tuple) or not self.allowed_argv_prefixes or any(
            not isinstance(prefix, tuple) or not prefix
            or any(not _safe_arg(part) for part in prefix)
            or prefix[0].lower() in _SHELL_EXECUTABLES
            for prefix in self.allowed_argv_prefixes
        ):
            raise SandboxPolicyError("Allowed argv prefixes must be valid tuples and cannot invoke a shell.")
        _bounded_int(self.max_timeout_seconds, 1, MAX_TIMEOUT_SECONDS, "max_timeout_seconds")
        _bounded_int(self.max_memory_mb, 32, MAX_MEMORY_MB, "max_memory_mb")
        _bounded_int(self.max_output_bytes, 1024, MAX_OUTPUT_BYTES, "max_output_bytes")
        _bounded_int(self.max_files, 1, MAX_FILES, "max_files")
        _bounded_int(self.max_file_bytes, 1024, MAX_FILE_BYTES, "max_file_bytes")
        if self.network_enabled or self.shell_enabled:
            raise SandboxPolicyError("Network and shell execution must remain disabled.")


@dataclass(frozen=True)
class SandboxPlan:
    task_id: str
    argv: tuple[str, ...]
    write_paths: tuple[str, ...]
    timeout_seconds: int
    memory_mb: int
    output_limit_bytes: int
    file_limit: int
    file_size_limit_bytes: int
    network_enabled: bool = False
    shell_enabled: bool = False


def _bounded_int(value: int, minimum: int, maximum: int, name: str) -> None:
    if not isinstance(value, int) or isinstance(value, bool) or not minimum <= value <= maximum:
        raise SandboxPolicyError(f"{name} must be an integer from {minimum} to {maximum}.")


def _safe_arg(value: str) -> bool:
    return (
        isinstance(value, str) and bool(value) and len(value) <= MAX_ARG_CHARS
        and "\x00" not in value and "\n" not in value and "\r" not in value
    )


def build_sandbox_plan(
    spec: TaskSpec,
    task_id: str,
    argv: tuple[str, ...],
    write_paths: tuple[str, ...],
    policy: SandboxPolicy | None = None,
    *,
    timeout_seconds: int | None = None,
    memory_mb: int | None = None,
) -> SandboxPlan:
    """Return a bounded, non-executable plan for an external isolated backend."""
    if not isinstance(spec, TaskSpec):
        raise SandboxPolicyError("A validated TaskSpec is required.")
    if not isinstance(task_id, str) or not _TASK_ID.fullmatch(task_id):
        raise SandboxPolicyError("task_id must be 1-64 safe ASCII letters, digits, dots, underscores, or hyphens.")
    active = policy or SandboxPolicy()
    if not isinstance(active, SandboxPolicy):
        raise SandboxPolicyError("A validated SandboxPolicy is required.")
    if not isinstance(argv, tuple) or not 1 <= len(argv) <= MAX_COMMAND_ARGS:
        raise SandboxPolicyError("argv must be a non-empty bounded tuple.")
    if any(not _safe_arg(part) for part in argv):
        raise SandboxPolicyError("Every argv item must be bounded single-line text.")
    if argv[0].lower() in _SHELL_EXECUTABLES:
        raise SandboxPolicyError("Shell executables are never permitted.")
    if not any(argv[:len(prefix)] == prefix for prefix in active.allowed_argv_prefixes):
        raise SandboxPolicyError("Command does not match an explicitly allowed argv prefix.")
    if not isinstance(write_paths, tuple) or len(write_paths) > active.max_files:
        raise SandboxPolicyError("write_paths must be a bounded tuple.")
    if any(not isinstance(path, str) for path in write_paths):
        raise SandboxPolicyError("Every writable path must be text.")
    if len(set(write_paths)) != len(write_paths):
        raise SandboxPolicyError("write_paths must not contain duplicates.")
    allowed = set(spec.allowed_paths)
    if any(path not in allowed for path in write_paths):
        raise SandboxPolicyError("Every writable path must exactly match the approved task scope.")
    timeout = active.max_timeout_seconds if timeout_seconds is None else timeout_seconds
    memory = active.max_memory_mb if memory_mb is None else memory_mb
    _bounded_int(timeout, 1, active.max_timeout_seconds, "timeout_seconds")
    _bounded_int(memory, 32, active.max_memory_mb, "memory_mb")
    return SandboxPlan(
        task_id=task_id, argv=argv, write_paths=write_paths,
        timeout_seconds=timeout, memory_mb=memory,
        output_limit_bytes=active.max_output_bytes, file_limit=active.max_files,
        file_size_limit_bytes=active.max_file_bytes,
    )

def sandbox_plan_fingerprint(spec: TaskSpec, plan: SandboxPlan) -> str:
    """Hash the exact validated command and limits so approval cannot be reused after edits."""
    if not isinstance(spec, TaskSpec) or not isinstance(plan, SandboxPlan):
        raise SandboxPolicyError("A TaskSpec and SandboxPlan are required.")
    validated = build_sandbox_plan(
        spec, plan.task_id, plan.argv, plan.write_paths,
        timeout_seconds=plan.timeout_seconds, memory_mb=plan.memory_mb,
    )
    if validated != plan:
        raise SandboxPolicyError("Sandbox plan differs from the canonical policy result.")
    payload = {
        "project": spec.project,
        "task": spec.task,
        "allowed_paths": list(spec.allowed_paths),
        "task_id": plan.task_id,
        "argv": list(plan.argv),
        "write_paths": list(plan.write_paths),
        "timeout_seconds": plan.timeout_seconds,
        "memory_mb": plan.memory_mb,
        "output_limit_bytes": plan.output_limit_bytes,
        "file_limit": plan.file_limit,
        "file_size_limit_bytes": plan.file_size_limit_bytes,
        "network_enabled": plan.network_enabled,
        "shell_enabled": plan.shell_enabled,
    }
    encoded = json.dumps(
        payload, ensure_ascii=False, sort_keys=True, separators=(",", ":")
    ).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()
