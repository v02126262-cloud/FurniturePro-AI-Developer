"""Injectable Win32 process API contract and safe command-line construction.

This module is platform-neutral: importing it never loads Win32 libraries and
it does not launch processes. A concrete Windows adapter must implement the
facade only after its handle ownership and failure semantics are tested.
"""
from __future__ import annotations

from typing import Protocol, Sequence, TypeAlias

WinHandle: TypeAlias = int


class WindowsProcessApi(Protocol):
    """Narrow injectable boundary for the process/job lifecycle operations.

    Pipe and attribute-list setup will be added with the concrete launcher;
    handles passed here must already have explicit ownership and inheritance
    configured by that launcher.
    """

    def create_job(self) -> WinHandle: ...
    def configure_kill_on_close(self, job: WinHandle) -> None: ...
    def create_process_suspended(
        self,
        application_name: str,
        command_line: str,
        cwd: str,
        environment: dict[str, str],
        stdin_read: WinHandle,
        stdout_write: WinHandle,
        stderr_write: WinHandle,
    ) -> tuple[WinHandle, WinHandle]: ...
    def assign_process_to_job(self, job: WinHandle, process: WinHandle) -> None: ...
    def resume_primary_thread(self, thread: WinHandle) -> None: ...
    def terminate_process(self, process: WinHandle, exit_code: int) -> None: ...
    def terminate_job(self, job: WinHandle, exit_code: int) -> None: ...
    def wait_process(self, process: WinHandle, timeout_ms: int) -> bool: ...
    def wait_job_empty(self, job: WinHandle, timeout_ms: int) -> bool: ...
    def get_exit_code(self, process: WinHandle) -> int: ...
    def close_handle(self, handle: WinHandle) -> None: ...


def quote_windows_argument(argument: str) -> str:
    """Quote one argument using the Microsoft C runtime command-line rules."""
    if not isinstance(argument, str) or "\\x00" in argument:
        raise ValueError("Windows arguments must be strings without NUL characters.")
    if argument and not any(char in argument for char in ' \\t\\n\\v"'):
        return argument

    result = ['"']
    backslashes = 0
    for char in argument:
        if char == "\\\\":
            backslashes += 1
        elif char == '"':
            result.append("\\\\" * (backslashes * 2 + 1))
            result.append('"')
            backslashes = 0
        else:
            result.append("\\\\" * backslashes)
            result.append(char)
            backslashes = 0
    result.append("\\\\" * (backslashes * 2))
    result.append('"')
    return "".join(result)


def build_windows_command_line(argv: Sequence[str]) -> str:
    """Build a bounded command line; application_name remains separately explicit."""
    if not isinstance(argv, (tuple, list)) or not argv:
        raise ValueError("argv must be a non-empty sequence.")
    if any(not isinstance(part, str) or not part or "\\x00" in part for part in argv):
        raise ValueError("argv contains an empty or invalid argument.")
    command_line = " ".join(quote_windows_argument(part) for part in argv)
    # CreateProcessW accepts at most 32767 UTF-16 code units including NUL.
    if len(command_line.encode("utf-16-le")) // 2 >= 32767:
        raise ValueError("Windows command line exceeds the CreateProcessW limit.")
    return command_line
