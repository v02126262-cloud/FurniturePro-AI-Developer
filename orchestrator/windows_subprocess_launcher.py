"""Windows ProcessHandle adapter backed by a Job Object and bounded pipe readers."""
from __future__ import annotations

from collections import deque
import os
import queue
import threading
import time
from collections.abc import Mapping

from .process_supervisor import ProcessHandle
from .windows_process_api import (
    CtypesWindowsProcessApi, WindowsProcessApi, build_windows_command_line,
)
from .windows_process_launcher import (
    WindowsProcessResources, launch_suspended_in_job,
)


class WindowsSubprocessLauncherError(RuntimeError):
    """Raised when a Windows child cannot be safely launched or supervised."""


def _close_parent_pipe_handles(
    api: WindowsProcessApi, owned_handles: list[int], handles: tuple[int, ...],
) -> None:
    """Close parent copies once, relinquishing ownership before each OS call.

    CloseHandle failures are ambiguous from the caller's perspective. Retrying
    a failed close can therefore target a recycled handle value; rollback must
    not attempt to close that numeric handle a second time.
    """
    for handle in handles:
        try:
            owned_handles.remove(handle)
        except ValueError as exc:
            raise WindowsSubprocessLauncherError(
                "A parent pipe handle was not owned by the launcher."
            ) from exc
        api.close_handle(handle)


class WindowsProcessHandle(ProcessHandle):
    _EOF = object()
    _READ_ERROR = object()
    _WRITE_ERROR = object()

    def __init__(
        self,
        api: WindowsProcessApi,
        resources: WindowsProcessResources,
        stdin_write: int,
        stdout_read: int,
        stderr_read: int,
    ) -> None:
        self._api = api
        self._resources = resources
        self._stdin_write = stdin_write
        self._stdout_read = stdout_read
        self._stderr_read = stderr_read
        self._stdin_closed = False
        self._stdin_written = False
        self._stdin_close_requested = False
        self._stdin_handle_closed = False
        self._stdin_write_finished = False
        self._stdin_lock = threading.Lock()
        self._stdin_writer: threading.Thread | None = None
        self._stdin_write_error: BaseException | None = None
        self._closed = False
        self._close_lock = threading.Lock()
        self._events: queue.Queue[tuple[str, object]] = queue.Queue(maxsize=32)
        self._pending: deque[tuple[str, bytes]] = deque()
        self._eof_streams: set[str] = set()
        self._threads = [
            threading.Thread(target=self._pump, args=("stdout", stdout_read), daemon=True),
            threading.Thread(target=self._pump, args=("stderr", stderr_read), daemon=True),
        ]
        self._threads_started = False

    def _emit(self, item: tuple[str, object]) -> None:
        while not self._closed:
            try:
                self._events.put(item, timeout=0.1)
                return
            except queue.Full:
                continue

    def _pump(self, name: str, handle: int) -> None:
        eof_sent = False
        try:
            while not self._closed:
                chunk = self._api.read_pipe_available(handle, 4096)
                if chunk is None:
                    self._emit((name, self._EOF))
                    eof_sent = True
                    return
                if chunk:
                    self._emit((name, chunk))
                else:
                    time.sleep(0.01)
        except Exception:
            self._emit((name, self._READ_ERROR))
        finally:
            if not self._closed and not eof_sent:
                self._emit((name, self._EOF))

    def _start_pumps(self) -> None:
        # Serialize startup with close(): otherwise close() could inspect an
        # unstarted reader, return, and then have read_available start it.
        with self._close_lock:
            if self._closed:
                raise WindowsSubprocessLauncherError(
                    "Windows process handle is already closed."
                )
            if self._threads_started:
                return
            # Mark the one-shot startup attempt before starting either thread.
            # If the second start fails, close() owns joining the first.
            self._threads_started = True
            try:
                for thread in self._threads:
                    thread.start()
            except Exception as exc:
                raise WindowsSubprocessLauncherError(
                    "Windows output reader threads could not be started."
                ) from exc

    def _close_stdin_handle(self) -> None:
        with self._stdin_lock:
            if self._stdin_handle_closed:
                return
            self._stdin_handle_closed = True
        self._api.close_handle(self._stdin_write)

    def _write_stdin_worker(self, payload: bytes) -> None:
        error: BaseException | None = None
        try:
            self._api.write_pipe(self._stdin_write, payload)
        except BaseException as exc:
            error = exc
        with self._stdin_lock:
            if error is not None:
                self._stdin_write_error = error
            self._stdin_write_finished = True
            close_after_write = self._stdin_close_requested
        if close_after_write:
            try:
                self._close_stdin_handle()
            except BaseException as exc:
                with self._stdin_lock:
                    if self._stdin_write_error is None:
                        self._stdin_write_error = exc
        with self._stdin_lock:
            write_failed = self._stdin_write_error is not None
        if write_failed:
            self._emit(("stdin", self._WRITE_ERROR))

    def write_stdin(self, payload: bytes, *, max_bytes: int = 16_384) -> None:
        if isinstance(max_bytes, bool) or not isinstance(max_bytes, int) or not 1 <= max_bytes <= 16_384:
            raise ValueError("max_bytes must be an integer from 1 to 16384.")
        if not isinstance(payload, bytes) or not payload or len(payload) > max_bytes:
            raise ValueError("stdin payload is empty or exceeds its configured limit.")
        with self._stdin_lock:
            if self._stdin_closed:
                raise WindowsSubprocessLauncherError("Child stdin is already closed.")
            if self._stdin_written:
                raise WindowsSubprocessLauncherError("The one-shot child request was already delivered.")
            self._stdin_written = True
            writer = threading.Thread(
                target=self._write_stdin_worker, args=(payload,),
                name="windows-worker-stdin", daemon=True,
            )
            self._stdin_writer = writer
            try:
                writer.start()
            except BaseException:
                self._stdin_writer = None
                self._stdin_write_finished = True
                raise

    def close_stdin(self) -> None:
        with self._stdin_lock:
            if self._stdin_closed:
                return
            self._stdin_closed = True
            self._stdin_close_requested = True
            writer = self._stdin_writer
            write_finished = self._stdin_write_finished
        if writer is None or write_finished:
            self._close_stdin_handle()

    def poll(self) -> int | None:
        if not self._api.wait_process(self._resources.process, 0):
            return None
        return self._api.get_exit_code(self._resources.process)

    def read_available(self, wait_seconds: float, max_bytes: int) -> tuple[bytes, bytes, bool]:
        if isinstance(wait_seconds, bool) or not isinstance(wait_seconds, (int, float)) or wait_seconds < 0:
            raise ValueError("wait_seconds must be non-negative.")
        if isinstance(max_bytes, bool) or not isinstance(max_bytes, int) or max_bytes < 1:
            raise ValueError("max_bytes must be positive.")
        self._start_pumps()
        deadline = time.monotonic() + float(wait_seconds)
        stdout = bytearray()
        stderr = bytearray()
        remaining = max_bytes
        while remaining > 0:
            if self._pending:
                name, data = self._pending.popleft()
            else:
                timeout = max(0.0, deadline - time.monotonic())
                try:
                    name, data = self._events.get(timeout=timeout) if timeout else self._events.get_nowait()
                except queue.Empty:
                    break
            if data is self._READ_ERROR:
                raise WindowsSubprocessLauncherError("Child output stream could not be read.")
            if data is self._WRITE_ERROR:
                with self._stdin_lock:
                    write_error = self._stdin_write_error
                raise WindowsSubprocessLauncherError(
                    "Child request could not be delivered."
                ) from write_error
            if data is self._EOF:
                self._eof_streams.add(name)
                continue
            if not isinstance(data, bytes):
                raise WindowsSubprocessLauncherError("Windows pipe reader returned an invalid event.")
            piece = data[:remaining]
            tail = data[len(piece):]
            (stdout if name == "stdout" else stderr).extend(piece)
            remaining -= len(piece)
            if tail:
                self._pending.appendleft((name, tail))
                break
            if time.monotonic() >= deadline and not self._pending:
                break
        eof = len(self._eof_streams) == 2 and not self._pending
        return bytes(stdout), bytes(stderr), eof

    def terminate_group(self) -> None:
        # Windows has no reliable generic graceful signal for arbitrary console
        # and GUI children. Stop the direct child first; wait_group observes any
        # descendants, and kill_group escalates the whole Job Object.
        if self.poll() is None:
            try:
                self._api.terminate_process(self._resources.process, 1)
            except OSError:
                # The child may exit between poll() and TerminateProcess().
                # Access denied is benign only when the process handle now
                # confirms a signaled process; otherwise preserve the failure.
                if not self._api.wait_process(self._resources.process, 0):
                    raise

    def kill_group(self) -> None:
        if not self._api.wait_job_empty(self._resources.job, 0):
            try:
                self._api.terminate_job(self._resources.job, 1)
            except OSError:
                # The final descendant may leave the job between the empty
                # check and TerminateJobObject(). Recheck before treating the
                # race as successful cleanup.
                if not self._api.wait_job_empty(self._resources.job, 0):
                    raise

    def wait_group(self, timeout_seconds: float) -> bool:
        if isinstance(timeout_seconds, bool) or not isinstance(timeout_seconds, (int, float)) or timeout_seconds < 0:
            raise ValueError("timeout_seconds must be non-negative.")
        deadline = time.monotonic() + float(timeout_seconds)
        while True:
            remaining_ms = max(0, int((deadline - time.monotonic()) * 1000))
            if self._api.wait_job_empty(self._resources.job, min(remaining_ms, 50)):
                if self._api.wait_process(self._resources.process, 0):
                    return True
            if time.monotonic() >= deadline:
                return False
            time.sleep(0.005)

    def close(self) -> None:
        # Multiple owners may race to close a ProcessHandle. Claim cleanup
        # atomically so no Win32 handle receives a second ambiguous close.
        with self._close_lock:
            if self._closed:
                return
            self._closed = True
        failures: list[BaseException] = []
        if not self._stdin_closed:
            try:
                self.close_stdin()
            except BaseException as exc:
                failures.append(exc)
        for handle in (self._stdout_read, self._stderr_read):
            try:
                self._api.close_handle(handle)
            except BaseException as exc:
                failures.append(exc)
        # Close the Job Object before waiting for a potentially blocked stdin
        # writer. KILL_ON_JOB_CLOSE is the final fail-safe if prior supervision
        # could not prove that the child tree had already exited.
        try:
            self._resources.close()
        except BaseException as exc:
            failures.append(exc)
        writer = self._stdin_writer
        if writer is not None and writer.ident is not None:
            writer.join(timeout=1.0)
            if writer.is_alive():
                failures.append(
                    WindowsSubprocessLauncherError(
                        "Windows stdin writer did not stop after job closure."
                    )
                )
        with self._stdin_lock:
            stdin_handle_closed = self._stdin_handle_closed
            write_finished = self._stdin_write_finished
        if not stdin_handle_closed and (writer is None or write_finished):
            try:
                self._close_stdin_handle()
            except BaseException as exc:
                failures.append(exc)
        for thread in self._threads:
            if thread.ident is not None:
                thread.join(timeout=1.0)
                if thread.is_alive():
                    failures.append(WindowsSubprocessLauncherError("Windows pipe reader did not stop during close."))
        if failures:
            raise WindowsSubprocessLauncherError("Windows process handle cleanup was incomplete.") from failures[0]


class WindowsSubprocessLauncher:
    """Create a contained Windows child with an explicit environment and pipe allowlist."""

    def __init__(
        self,
        *,
        cwd: str,
        environment: Mapping[str, str],
        api: WindowsProcessApi | None = None,
    ) -> None:
        if os.name != "nt":
            raise WindowsSubprocessLauncherError("WindowsSubprocessLauncher requires Windows.")
        if not isinstance(cwd, str) or not cwd or not os.path.isabs(cwd) or not os.path.isdir(cwd):
            raise ValueError("cwd must be an existing absolute directory.")
        if not isinstance(environment, Mapping):
            raise ValueError("environment must be an explicit mapping.")
        clean: dict[str, str] = {}
        normalized_keys: set[str] = set()
        for key, value in environment.items():
            if (not isinstance(key, str) or not key or "=" in key or "\x00" in key
                    or not isinstance(value, str) or "\x00" in value):
                raise ValueError("environment contains an invalid entry.")
            normalized = key.upper()
            if normalized in normalized_keys:
                raise ValueError("environment contains duplicate case-insensitive names.")
            normalized_keys.add(normalized)
            clean[key] = value
        self._cwd = cwd
        self._environment = clean
        self._api = api if api is not None else CtypesWindowsProcessApi()

    def __call__(self, argv: tuple[str, ...]) -> WindowsProcessHandle:
        if not isinstance(argv, (tuple, list)) or not argv:
            raise ValueError("argv must be a non-empty argument sequence.")
        args = tuple(argv)
        if any(not isinstance(part, str) or not part or "\x00" in part for part in args):
            raise ValueError("argv contains an invalid argument.")
        executable = args[0]
        if not os.path.isabs(executable) or not os.path.isfile(executable):
            raise WindowsSubprocessLauncherError("Executable must be an absolute path to a file.")

        build_windows_command_line(args)
        pipes: list[int] = []
        resources: WindowsProcessResources | None = None
        try:
            stdin_read, stdin_write = self._api.create_pipe(child_reads=True)
            pipes.extend((stdin_read, stdin_write))
            stdout_read, stdout_write = self._api.create_pipe(child_reads=False)
            pipes.extend((stdout_read, stdout_write))
            stderr_read, stderr_write = self._api.create_pipe(child_reads=False)
            pipes.extend((stderr_read, stderr_write))
            resources = launch_suspended_in_job(
                self._api, args, cwd=self._cwd, environment=self._environment,
                stdin_read=stdin_read, stdout_write=stdout_write, stderr_write=stderr_write,
            )
            # Drop the parent's copies of child-side pipe endpoints immediately.
            _close_parent_pipe_handles(
                self._api, pipes, (stdin_read, stdout_write, stderr_write)
            )
            return WindowsProcessHandle(
                self._api, resources, stdin_write, stdout_read, stderr_read,
            )
        except BaseException as primary:
            cleanup_errors: list[BaseException] = []
            if resources is not None:
                # Roll back each supervision step independently. A failed
                # termination request must not suppress the bounded wait, and
                # closing the Job Object remains the final kill-on-close guard.
                try:
                    self._api.terminate_job(resources.job, 1)
                except BaseException as exc:
                    cleanup_errors.append(exc)
                try:
                    if not self._api.wait_job_empty(resources.job, 5_000):
                        raise WindowsSubprocessLauncherError(
                            "Windows Job Object did not become empty during launcher rollback."
                        )
                except BaseException as exc:
                    cleanup_errors.append(exc)
                try:
                    resources.close()
                except BaseException as exc:
                    cleanup_errors.append(exc)
            for handle in pipes:
                try:
                    self._api.close_handle(handle)
                except BaseException as exc:
                    cleanup_errors.append(exc)
            if cleanup_errors:
                error = WindowsSubprocessLauncherError(
                    "Windows launcher rollback was incomplete."
                )
                for cleanup_error in cleanup_errors:
                    if hasattr(error, "add_note"):
                        error.add_note(f"Rollback failure: {cleanup_error!r}")
                raise error from primary
            if isinstance(primary, (KeyboardInterrupt, SystemExit)):
                raise
            raise WindowsSubprocessLauncherError("Windows child could not be launched safely.") from primary
