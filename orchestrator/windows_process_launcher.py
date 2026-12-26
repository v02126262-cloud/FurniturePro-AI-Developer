"""Fail-closed suspended-process launch transaction for the Windows backend.

This module owns the suspended-create / Job Object assignment / resume
transaction and the process, primary-thread, and job handles it returns.
Concrete pipe creation and I/O are implemented by the Windows API adapter and
ProcessHandle-compatible launcher in their respective modules.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Mapping, Sequence

from .windows_process_api import (
    WindowsProcessApi, WinHandle, build_windows_command_line,
)


class WindowsLaunchError(RuntimeError):
    """A Windows child could not be placed safely into its Job Object."""


@dataclass
class WindowsProcessResources:
    api: WindowsProcessApi
    process: WinHandle
    thread: WinHandle
    job: WinHandle
    _closed: bool = False

    def close(self) -> None:
        """Attempt every owned close once; never retry an ambiguous Win32 close.

        Closing the Job Object last preserves kill-on-close as the final
        containment fail-safe even if an earlier process/thread handle close
        reports an error.
        """
        if self._closed:
            return
        self._closed = True
        failures: list[BaseException] = []
        for handle in (self.thread, self.process, self.job):
            try:
                self.api.close_handle(handle)
            except BaseException as exc:
                failures.append(exc)
        if failures:
            raise WindowsLaunchError("Windows process handles could not all be closed.") from failures[0]


def _close_handles(api: WindowsProcessApi, handles: Sequence[WinHandle]) -> None:
    failures: list[BaseException] = []
    seen: set[WinHandle] = set()
    for handle in handles:
        if handle in seen:
            continue
        seen.add(handle)
        try:
            api.close_handle(handle)
        except BaseException as exc:
            failures.append(exc)
    if failures:
        raise WindowsLaunchError("Windows launch cleanup could not close every acquired handle.") from failures[0]


def _reap_suspended_process(api: WindowsProcessApi, process: WinHandle) -> None:
    """Attempt termination and exit confirmation independently during rollback."""
    failures: list[BaseException] = []
    try:
        api.terminate_process(process, 1)
    except BaseException as exc:
        failures.append(exc)
    try:
        if not api.wait_process(process, 5_000):
            raise WindowsLaunchError(
                "Suspended Windows process termination could not be confirmed."
            )
    except BaseException as exc:
        failures.append(exc)
    if failures:
        error = WindowsLaunchError(
            "Suspended Windows process rollback could not be fully confirmed."
        )
        for failure in failures[1:]:
            if hasattr(error, "add_note"):
                error.add_note(f"Additional rollback failure: {failure!r}")
        raise error from failures[0]


def launch_suspended_in_job(
    api: WindowsProcessApi,
    argv: Sequence[str],
    *,
    cwd: str,
    environment: Mapping[str, str],
    stdin_read: WinHandle,
    stdout_write: WinHandle,
    stderr_write: WinHandle,
) -> WindowsProcessResources:
    """Create suspended, configure kill-on-close, assign, then resume.

    The caller owns the supplied child-side pipe handles. The API implementation
    must use an explicit inherited-handle allowlist and close all temporary
    STARTUPINFOEX/attribute-list resources before returning.
    """
    if not isinstance(cwd, str) or not cwd or "\x00" in cwd:
        raise ValueError("cwd must be a non-empty path without NUL characters.")
    if not isinstance(environment, Mapping):
        raise ValueError("environment must be an explicit mapping.")
    clean_environment: dict[str, str] = {}
    normalized_keys: set[str] = set()
    for key, value in environment.items():
        if (not isinstance(key, str) or not key or "=" in key or "\x00" in key
                or not isinstance(value, str) or "\x00" in value):
            raise ValueError("environment contains an invalid entry.")
        normalized = key.upper()
        if normalized in normalized_keys:
            raise ValueError("environment contains duplicate case-insensitive names.")
        normalized_keys.add(normalized)
        clean_environment[key] = value
    if not isinstance(argv, (tuple, list)) or not argv:
        raise ValueError("argv must be a non-empty argument vector.")
    executable = argv[0]
    if not isinstance(executable, str) or not executable or "\x00" in executable:
        raise ValueError("application name is invalid.")
    command_line = build_windows_command_line(argv)

    process: WinHandle | None = None
    thread: WinHandle | None = None
    job: WinHandle | None = None
    assignment_attempted = False
    try:
        process, thread = api.create_process_suspended(
            executable, command_line, cwd, clean_environment,
            stdin_read, stdout_write, stderr_write,
        )
        if not process or not thread or process == thread:
            raise WindowsLaunchError("Win32 process creation returned invalid handles.")
        job = api.create_job()
        if not job:
            raise WindowsLaunchError("Windows Job Object creation returned an invalid handle.")
        api.configure_kill_on_close(job)
        assignment_attempted = True
        api.assign_process_to_job(job, process)
        api.resume_primary_thread(thread)
        return WindowsProcessResources(api, process, thread, job)
    except BaseException as primary:
        cleanup_errors: list[BaseException] = []
        if process:
            if assignment_attempted and job is not None:
                # Assignment may have succeeded even when the API call raised.
                # Attempt every rollback operation independently: one failing
                # cleanup call must not suppress the direct-process fallback.
                try:
                    api.terminate_job(job, 1)
                except BaseException as exc:
                    cleanup_errors.append(exc)
                try:
                    if not api.wait_job_empty(job, 5_000):
                        raise WindowsLaunchError("Windows Job Object did not become empty during launch rollback.")
                except BaseException as exc:
                    cleanup_errors.append(exc)
                try:
                    api.terminate_process(process, 1)
                except BaseException as exc:
                    cleanup_errors.append(exc)
                try:
                    if not api.wait_process(process, 5_000):
                        raise WindowsLaunchError("Windows child exit could not be confirmed during launch rollback.")
                except BaseException as exc:
                    cleanup_errors.append(exc)
            else:
                try:
                    _reap_suspended_process(api, process)
                except BaseException as exc:
                    cleanup_errors.append(exc)
        try:
            _close_handles(api, tuple(h for h in (thread, process, job) if h))
        except BaseException as exc:
            cleanup_errors.append(exc)
        if cleanup_errors:
            error = WindowsLaunchError(
                "Windows launch failed and rollback was incomplete."
            )
            for cleanup_error in cleanup_errors:
                if hasattr(error, "add_note"):
                    error.add_note(f"Rollback failure: {cleanup_error!r}")
            raise error from primary
        if isinstance(primary, (KeyboardInterrupt, SystemExit)):
            raise
        raise WindowsLaunchError("Windows child launch failed closed.") from primary
