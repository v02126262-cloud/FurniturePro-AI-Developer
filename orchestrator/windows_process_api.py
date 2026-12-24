"""Injectable Win32 process API contract, concrete ctypes adapter, and quoting.

Importing this module is platform-neutral: Win32 libraries are loaded only when
CtypesWindowsProcessApi is instantiated on Windows.
"""
from __future__ import annotations

from typing import Protocol, Sequence, TypeAlias

WinHandle: TypeAlias = int

# The worker IPC request frame is capped at 16 KiB. Request a matching pipe
# buffer, but do not rely on it: CreatePipe treats nSize as a suggestion and
# the launcher performs stdin writes asynchronously under supervisor timeout.
_PIPE_BUFFER_BYTES = 16_384


class WindowsProcessApi(Protocol):
    """Narrow injectable boundary for process/job lifecycle operations."""

    def create_pipe(self, *, child_reads: bool) -> tuple[WinHandle, WinHandle]: ...
    def read_pipe_available(self, handle: WinHandle, max_bytes: int) -> bytes | None: ...
    def write_pipe(self, handle: WinHandle, payload: bytes) -> None: ...
    def create_job(self) -> WinHandle: ...
    def configure_kill_on_close(self, job: WinHandle) -> None: ...
    def create_process_suspended(
        self, application_name: str, command_line: str, cwd: str,
        environment: dict[str, str], stdin_read: WinHandle,
        stdout_write: WinHandle, stderr_write: WinHandle,
    ) -> tuple[WinHandle, WinHandle]: ...
    def assign_process_to_job(self, job: WinHandle, process: WinHandle) -> None: ...
    def resume_primary_thread(self, thread: WinHandle) -> None: ...
    def terminate_process(self, process: WinHandle, exit_code: int) -> None: ...
    def terminate_job(self, job: WinHandle, exit_code: int) -> None: ...
    def wait_process(self, process: WinHandle, timeout_ms: int) -> bool: ...
    def wait_job_empty(self, job: WinHandle, timeout_ms: int) -> bool: ...
    def get_exit_code(self, process: WinHandle) -> int: ...
    def close_handle(self, handle: WinHandle) -> None: ...


def _close_pipe_handles_after_setup_error(close_handle, handles, primary_error: BaseException) -> None:
    """Close each newly-created pipe handle once without masking setup failure.

    Windows may recycle a handle value after a failed CloseHandle call, so a
    failed close is recorded but never retried. Both endpoints are attempted.
    """
    cleanup_errors = []
    for handle in handles:
        try:
            close_handle(int(handle))
        except BaseException as error:
            cleanup_errors.append((int(handle), error))

    if cleanup_errors:
        details = "; ".join(
            f"handle {handle}: {type(error).__name__}: {error}"
            for handle, error in cleanup_errors
        )
        cleanup_error = OSError(
            f"Pipe setup failed and cleanup was incomplete ({details})."
        )
        if hasattr(cleanup_error, "add_note"):
            cleanup_error.add_note(
                "The original pipe setup failure is available as __cause__."
            )
        raise cleanup_error from primary_error
    raise primary_error


def _set_parent_pipe_non_inheritable(
    set_handle_information, close_handle, parent_handle: int,
    pipe_handles: tuple[int, int],
) -> None:
    """Clear inheritance on the parent endpoint or close both pipe ends."""
    try:
        set_handle_information(parent_handle)
    except BaseException as primary_error:
        _close_pipe_handles_after_setup_error(
            close_handle, pipe_handles, primary_error,
        )


def _close_partial_pipe_handles(close_handle, handles, primary_error: BaseException) -> None:
    """Reap any non-null endpoints exposed by a failed CreatePipe call."""
    partial_handles = tuple(int(handle) for handle in handles if handle)
    if partial_handles:
        _close_pipe_handles_after_setup_error(
            close_handle, partial_handles, primary_error,
        )
    raise primary_error


def _cleanup_created_process_after_attribute_failure(
    terminate_process, wait_process, close_handle,
    process: int, thread: int, primary_error: BaseException,
) -> None:
    """Reap a suspended child if temporary attribute-list cleanup fails.

    CreateProcessW may already have succeeded when DeleteProcThreadAttributeList
    raises. The caller therefore cannot simply propagate that exception: the
    process and thread handles have not yet been transferred to the launcher.
    Attempt termination, exit confirmation, and both closes independently.
    """
    failures: list[BaseException] = []
    try:
        terminate_process(process, 1)
    except BaseException as exc:
        failures.append(exc)
    try:
        if not wait_process(process, 5_000):
            raise OSError("Created Windows child did not exit during attribute-list rollback.")
    except BaseException as exc:
        failures.append(exc)
    for handle in (thread, process):
        try:
            close_handle(handle)
        except BaseException as exc:
            failures.append(exc)
    error = OSError("DeleteProcThreadAttributeList failed after process creation; child rollback was attempted.")
    for failure in failures:
        if hasattr(error, "add_note"):
            error.add_note(f"Rollback failure: {failure!r}")
    raise error from primary_error


def quote_windows_argument(argument: str) -> str:
    """Quote one argument using the Microsoft C runtime command-line rules."""
    if not isinstance(argument, str) or "\x00" in argument:
        raise ValueError("Windows arguments must be strings without NUL characters.")
    if argument and not any(char in argument for char in ' \t\n\v"'):
        return argument
    result = ['"']
    backslashes = 0
    for char in argument:
        if char == "\\":
            backslashes += 1
        elif char == '"':
            result.append("\\" * (backslashes * 2 + 1))
            result.append('"')
            backslashes = 0
        else:
            result.append("\\" * backslashes)
            result.append(char)
            backslashes = 0
    result.append("\\" * (backslashes * 2))
    result.append('"')
    return "".join(result)


def build_windows_command_line(argv: Sequence[str]) -> str:
    """Build a bounded command line; application_name remains separately explicit."""
    if not isinstance(argv, (tuple, list)) or not argv:
        raise ValueError("argv must be a non-empty sequence.")
    if any(not isinstance(part, str) or not part or "\x00" in part for part in argv):
        raise ValueError("argv contains an empty or invalid argument.")
    command_line = " ".join(quote_windows_argument(part) for part in argv)
    if len(command_line.encode("utf-16-le")) // 2 >= 32767:
        raise ValueError("Windows command line exceeds the CreateProcessW limit.")
    return command_line


class CtypesWindowsProcessApi:
    """Concrete CreateProcessW/Job Object adapter, imported safely off Windows.

    This adapter owns process, thread, and job handles returned by process
    creation. Pipe handles passed to create_process_suspended remain caller
    owned. Only those three explicitly supplied child pipe handles are placed
    in PROC_THREAD_ATTRIBUTE_HANDLE_LIST.
    """

    def __init__(self) -> None:
        import os
        if os.name != "nt":
            raise OSError("CtypesWindowsProcessApi is available only on Windows.")
        import ctypes
        from ctypes import wintypes

        self._ctypes = ctypes
        self._wintypes = wintypes
        self._kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
        self._configure_signatures()

    def _configure_signatures(self) -> None:
        c, w, k = self._ctypes, self._wintypes, self._kernel32
        k.CreatePipe.argtypes = [c.POINTER(w.HANDLE), c.POINTER(w.HANDLE), c.c_void_p, w.DWORD]
        k.CreatePipe.restype = w.BOOL
        k.PeekNamedPipe.argtypes = [w.HANDLE, c.c_void_p, w.DWORD, c.c_void_p, c.POINTER(w.DWORD), c.c_void_p]
        k.PeekNamedPipe.restype = w.BOOL
        k.ReadFile.argtypes = [w.HANDLE, c.c_void_p, w.DWORD, c.POINTER(w.DWORD), c.c_void_p]
        k.ReadFile.restype = w.BOOL
        k.WriteFile.argtypes = [w.HANDLE, c.c_void_p, w.DWORD, c.POINTER(w.DWORD), c.c_void_p]
        k.WriteFile.restype = w.BOOL
        k.SetHandleInformation.argtypes = [w.HANDLE, w.DWORD, w.DWORD]
        k.SetHandleInformation.restype = w.BOOL
        k.CreateJobObjectW.argtypes = [c.c_void_p, w.LPCWSTR]
        k.CreateJobObjectW.restype = w.HANDLE
        k.SetInformationJobObject.argtypes = [w.HANDLE, c.c_int, c.c_void_p, w.DWORD]
        k.SetInformationJobObject.restype = w.BOOL
        k.QueryInformationJobObject.argtypes = [w.HANDLE, c.c_int, c.c_void_p, w.DWORD, c.POINTER(w.DWORD)]
        k.QueryInformationJobObject.restype = w.BOOL
        k.CreateProcessW.argtypes = [
            w.LPCWSTR, w.LPWSTR, c.c_void_p, c.c_void_p, w.BOOL, w.DWORD,
            c.c_void_p, w.LPCWSTR, c.c_void_p, c.c_void_p,
        ]
        k.CreateProcessW.restype = w.BOOL
        k.InitializeProcThreadAttributeList.argtypes = [c.c_void_p, w.DWORD, w.DWORD, c.POINTER(c.c_size_t)]
        k.InitializeProcThreadAttributeList.restype = w.BOOL
        k.UpdateProcThreadAttribute.argtypes = [
            c.c_void_p, w.DWORD, c.c_size_t, c.c_void_p, c.c_size_t,
            c.c_void_p, c.c_void_p,
        ]
        k.UpdateProcThreadAttribute.restype = w.BOOL
        k.DeleteProcThreadAttributeList.argtypes = [c.c_void_p]
        k.DeleteProcThreadAttributeList.restype = None
        k.AssignProcessToJobObject.argtypes = [w.HANDLE, w.HANDLE]
        k.AssignProcessToJobObject.restype = w.BOOL
        k.ResumeThread.argtypes = [w.HANDLE]
        k.ResumeThread.restype = w.DWORD
        k.TerminateProcess.argtypes = [w.HANDLE, w.UINT]
        k.TerminateProcess.restype = w.BOOL
        k.TerminateJobObject.argtypes = [w.HANDLE, w.UINT]
        k.TerminateJobObject.restype = w.BOOL
        k.WaitForSingleObject.argtypes = [w.HANDLE, w.DWORD]
        k.WaitForSingleObject.restype = w.DWORD
        k.GetExitCodeProcess.argtypes = [w.HANDLE, c.POINTER(w.DWORD)]
        k.GetExitCodeProcess.restype = w.BOOL
        k.CloseHandle.argtypes = [w.HANDLE]
        k.CloseHandle.restype = w.BOOL

    def _handle(self, value: WinHandle):
        return self._wintypes.HANDLE(value)

    def _check(self, ok: int, operation: str) -> None:
        if not ok:
            error = self._ctypes.get_last_error()
            raise OSError(error, f"{operation} failed", None, error)

    def _delete_process_attribute_list(self, attribute_list) -> None:
        """Release an initialized STARTUPINFOEX attribute list exactly once."""
        self._kernel32.DeleteProcThreadAttributeList(attribute_list)

    def _create_process(self, *arguments):
        """Isolate the native creation call for precise failure injection."""
        return self._kernel32.CreateProcessW(*arguments)

    def _update_process_attribute(self, *arguments):
        """Isolate attribute updates for precise failure injection."""
        return self._kernel32.UpdateProcThreadAttribute(*arguments)

    def create_pipe(self, *, child_reads: bool) -> tuple[WinHandle, WinHandle]:
        """Create a pipe pair; only the designated child endpoint is inheritable."""
        if not isinstance(child_reads, bool):
            raise ValueError("child_reads must be a boolean.")
        c, w, k = self._ctypes, self._wintypes, self._kernel32

        class SECURITY_ATTRIBUTES(c.Structure):
            _fields_ = [
                ("nLength", w.DWORD),
                ("lpSecurityDescriptor", c.c_void_p),
                ("bInheritHandle", w.BOOL),
            ]

        security = SECURITY_ATTRIBUTES(c.sizeof(SECURITY_ATTRIBUTES), None, True)
        read_handle, write_handle = w.HANDLE(), w.HANDLE()
        created = k.CreatePipe(
            c.byref(read_handle), c.byref(write_handle),
            c.byref(security), _PIPE_BUFFER_BYTES,
        )
        if not created:
            error = c.get_last_error()
            primary_error = OSError(error, "CreatePipe failed", None, error)
            _close_partial_pipe_handles(
                lambda handle: self._check(
                    k.CloseHandle(self._handle(handle)), "CloseHandle"
                ),
                (read_handle.value, write_handle.value),
                primary_error,
            )
        parent_handle = write_handle if child_reads else read_handle
        _set_parent_pipe_non_inheritable(
            lambda handle: self._check(
                k.SetHandleInformation(self._handle(handle), 0x00000001, 0),
                "SetHandleInformation",
            ),
            lambda handle: self._check(
                k.CloseHandle(self._handle(handle)), "CloseHandle"
            ),
            int(parent_handle.value),
            (int(read_handle.value), int(write_handle.value)),
        )
        return int(read_handle.value), int(write_handle.value)

    def read_pipe_available(self, handle: WinHandle, max_bytes: int) -> bytes | None:
        """Read only bytes already available; None denotes a closed writer."""
        if isinstance(max_bytes, bool) or not isinstance(max_bytes, int) or max_bytes < 1:
            raise ValueError("max_bytes must be a positive integer.")
        c, w, k = self._ctypes, self._wintypes, self._kernel32
        available = w.DWORD()
        ok = k.PeekNamedPipe(self._handle(handle), None, 0, None, c.byref(available), None)
        if not ok:
            error = c.get_last_error()
            if error == 109:  # ERROR_BROKEN_PIPE
                return None
            raise OSError(error, "PeekNamedPipe failed", None, error)
        if available.value == 0:
            return b""
        size = min(max_bytes, int(available.value))
        buffer = c.create_string_buffer(size)
        received = w.DWORD()
        self._check(k.ReadFile(self._handle(handle), buffer, size, c.byref(received), None), "ReadFile")
        return buffer.raw[:received.value]

    def write_pipe(self, handle: WinHandle, payload: bytes) -> None:
        if not isinstance(payload, bytes) or not payload:
            raise ValueError("pipe payload must be non-empty bytes.")
        c, w, k = self._ctypes, self._wintypes, self._kernel32
        buffer = c.create_string_buffer(payload)
        written = w.DWORD()
        self._check(k.WriteFile(self._handle(handle), buffer, len(payload), c.byref(written), None), "WriteFile")
        if written.value != len(payload):
            raise OSError("Windows pipe accepted only a partial request payload.")

    def create_job(self) -> WinHandle:
        handle = self._kernel32.CreateJobObjectW(None, None)
        if not handle:
            self._check(False, "CreateJobObjectW")
        return int(handle)

    def configure_kill_on_close(self, job: WinHandle) -> None:
        c = self._ctypes

        class BASIC_LIMIT_INFORMATION(c.Structure):
            _fields_ = [
                ("PerProcessUserTimeLimit", c.c_longlong),
                ("PerJobUserTimeLimit", c.c_longlong),
                ("LimitFlags", c.c_uint32),
                ("MinimumWorkingSetSize", c.c_size_t),
                ("MaximumWorkingSetSize", c.c_size_t),
                ("ActiveProcessLimit", c.c_uint32),
                ("Affinity", c.c_size_t),
                ("PriorityClass", c.c_uint32),
                ("SchedulingClass", c.c_uint32),
            ]

        class IO_COUNTERS(c.Structure):
            _fields_ = [(name, c.c_uint64) for name in (
                "ReadOperationCount", "WriteOperationCount", "OtherOperationCount",
                "ReadTransferCount", "WriteTransferCount", "OtherTransferCount",
            )]

        class EXTENDED_LIMIT_INFORMATION(c.Structure):
            _fields_ = [
                ("BasicLimitInformation", BASIC_LIMIT_INFORMATION),
                ("IoInfo", IO_COUNTERS),
                ("ProcessMemoryLimit", c.c_size_t),
                ("JobMemoryLimit", c.c_size_t),
                ("PeakProcessMemoryUsed", c.c_size_t),
                ("PeakJobMemoryUsed", c.c_size_t),
            ]

        info = EXTENDED_LIMIT_INFORMATION()
        info.BasicLimitInformation.LimitFlags = 0x00002000  # KILL_ON_JOB_CLOSE
        self._check(
            self._kernel32.SetInformationJobObject(
                self._handle(job), 9, c.byref(info), c.sizeof(info)
            ),
            "SetInformationJobObject",
        )

    def create_process_suspended(
        self, application_name: str, command_line: str, cwd: str,
        environment: dict[str, str], stdin_read: WinHandle,
        stdout_write: WinHandle, stderr_write: WinHandle,
    ) -> tuple[WinHandle, WinHandle]:
        c, w, k = self._ctypes, self._wintypes, self._kernel32

        class STARTUPINFOW(c.Structure):
            _fields_ = [
                ("cb", w.DWORD), ("lpReserved", w.LPWSTR),
                ("lpDesktop", w.LPWSTR), ("lpTitle", w.LPWSTR),
                ("dwX", w.DWORD), ("dwY", w.DWORD),
                ("dwXSize", w.DWORD), ("dwYSize", w.DWORD),
                ("dwXCountChars", w.DWORD), ("dwYCountChars", w.DWORD),
                ("dwFillAttribute", w.DWORD), ("dwFlags", w.DWORD),
                ("wShowWindow", w.WORD), ("cbReserved2", w.WORD),
                ("lpReserved2", c.POINTER(c.c_ubyte)),
                ("hStdInput", w.HANDLE), ("hStdOutput", w.HANDLE),
                ("hStdError", w.HANDLE),
            ]

        class STARTUPINFOEXW(c.Structure):
            _fields_ = [("StartupInfo", STARTUPINFOW), ("lpAttributeList", c.c_void_p)]

        class PROCESS_INFORMATION(c.Structure):
            _fields_ = [
                ("hProcess", w.HANDLE), ("hThread", w.HANDLE),
                ("dwProcessId", w.DWORD), ("dwThreadId", w.DWORD),
            ]

        handles = (stdin_read, stdout_write, stderr_write)
        if any(not isinstance(h, int) or h <= 0 for h in handles) or len(set(handles)) != 3:
            raise ValueError("Child pipe handles must be three distinct valid handles.")
        if not application_name or not command_line or not cwd:
            raise ValueError("Application name, command line, and cwd are required.")

        env_text = "\0".join(
            f"{key}={value}" for key, value in sorted(environment.items(), key=lambda item: item[0].upper())
        ) + "\0\0"
        env_buffer = c.create_unicode_buffer(env_text)
        handle_array = (w.HANDLE * len(handles))(*(self._handle(h) for h in handles))

        required = c.c_size_t(0)
        probe_succeeded = k.InitializeProcThreadAttributeList(
            None, 1, 0, c.byref(required)
        )
        if required.value <= 0:
            if probe_succeeded:
                raise OSError(
                    "InitializeProcThreadAttributeList(size) succeeded without "
                    "returning a required buffer size."
                )
            self._check(False, "InitializeProcThreadAttributeList(size)")
        attribute_buffer = c.create_string_buffer(required.value)
        attribute_list = c.cast(attribute_buffer, c.c_void_p)
        self._check(
            k.InitializeProcThreadAttributeList(attribute_list, 1, 0, c.byref(required)),
            "InitializeProcThreadAttributeList",
        )
        process_info = PROCESS_INFORMATION()
        creation_error: BaseException | None = None
        try:
            self._check(
                self._update_process_attribute(
                    attribute_list, 0, 0x00020002, c.cast(handle_array, c.c_void_p),
                    c.sizeof(handle_array), None, None,
                ),
                "UpdateProcThreadAttribute(HANDLE_LIST)",
            )
            startup = STARTUPINFOEXW()
            startup.StartupInfo.cb = c.sizeof(STARTUPINFOEXW)
            startup.StartupInfo.dwFlags = 0x00000100  # STARTF_USESTDHANDLES
            startup.StartupInfo.hStdInput = self._handle(stdin_read)
            startup.StartupInfo.hStdOutput = self._handle(stdout_write)
            startup.StartupInfo.hStdError = self._handle(stderr_write)
            mutable_command = c.create_unicode_buffer(command_line)
            flags = 0x00000004 | 0x00080000 | 0x00000400  # SUSPENDED | EXTENDED_STARTUPINFO | UNICODE_ENV
            self._check(
                self._create_process(
                    application_name, mutable_command, None, None, True, flags,
                    c.cast(env_buffer, c.c_void_p), cwd, c.byref(startup), c.byref(process_info),
                ),
                "CreateProcessW",
            )
        except BaseException as exc:
            creation_error = exc

        attribute_error: BaseException | None = None
        try:
            self._delete_process_attribute_list(attribute_list)
        except BaseException as exc:
            attribute_error = exc

        if creation_error is not None:
            if attribute_error is not None and hasattr(creation_error, "add_note"):
                creation_error.add_note(
                    f"Additional DeleteProcThreadAttributeList failure: {attribute_error!r}"
                )
            raise creation_error
        if attribute_error is not None:
            _cleanup_created_process_after_attribute_failure(
                lambda process, code: self.terminate_process(process, code),
                lambda process, timeout: self.wait_process(process, timeout),
                lambda handle: self.close_handle(handle),
                int(process_info.hProcess), int(process_info.hThread), attribute_error,
            )
        return int(process_info.hProcess), int(process_info.hThread)

    def assign_process_to_job(self, job: WinHandle, process: WinHandle) -> None:
        self._check(self._kernel32.AssignProcessToJobObject(self._handle(job), self._handle(process)), "AssignProcessToJobObject")

    def resume_primary_thread(self, thread: WinHandle) -> None:
        previous = self._kernel32.ResumeThread(self._handle(thread))
        if previous == 0xFFFFFFFF:
            self._check(False, "ResumeThread")
        if previous != 1:
            raise OSError("Unexpected suspended-thread count returned by ResumeThread.")

    def terminate_process(self, process: WinHandle, exit_code: int) -> None:
        self._check(self._kernel32.TerminateProcess(self._handle(process), exit_code), "TerminateProcess")

    def terminate_job(self, job: WinHandle, exit_code: int) -> None:
        self._check(self._kernel32.TerminateJobObject(self._handle(job), exit_code), "TerminateJobObject")

    def wait_process(self, process: WinHandle, timeout_ms: int) -> bool:
        result = self._kernel32.WaitForSingleObject(self._handle(process), timeout_ms)
        if result == 0x00000000:
            return True
        if result == 0x00000102:
            return False
        self._check(False, "WaitForSingleObject(process)")
        return False

    def wait_job_empty(self, job: WinHandle, timeout_ms: int) -> bool:
        import time
        c = self._ctypes

        class BASIC_ACCOUNTING_INFORMATION(c.Structure):
            _fields_ = [
                ("TotalUserTime", c.c_longlong), ("TotalKernelTime", c.c_longlong),
                ("ThisPeriodTotalUserTime", c.c_longlong),
                ("ThisPeriodTotalKernelTime", c.c_longlong),
                ("TotalPageFaultCount", c.c_uint32), ("TotalProcesses", c.c_uint32),
                ("ActiveProcesses", c.c_uint32), ("TotalTerminatedProcesses", c.c_uint32),
            ]

        deadline = time.monotonic() + timeout_ms / 1000
        while True:
            info = BASIC_ACCOUNTING_INFORMATION()
            self._check(
                self._kernel32.QueryInformationJobObject(
                    self._handle(job), 1, c.byref(info), c.sizeof(info), None
                ),
                "QueryInformationJobObject",
            )
            if info.ActiveProcesses == 0:
                return True
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return False
            time.sleep(min(0.01, remaining))

    def get_exit_code(self, process: WinHandle) -> int:
        code = self._wintypes.DWORD()
        self._check(self._kernel32.GetExitCodeProcess(self._handle(process), self._ctypes.byref(code)), "GetExitCodeProcess")
        if code.value == 259:  # STILL_ACTIVE
            raise RuntimeError("Process is still active; exit code is not final.")
        return int(code.value)

    def close_handle(self, handle: WinHandle) -> None:
        self._check(self._kernel32.CloseHandle(self._handle(handle)), "CloseHandle")
