"""Trusted POSIX subprocess adapter for the bounded process supervisor.

The adapter deliberately does not inherit the parent environment, use a shell,
or accept a PATH-resolved executable. Windows process-tree support is a
separate backend and is rejected rather than approximated unsafely.
"""
from __future__ import annotations

from collections import deque
import os
import queue
import select
import signal
import subprocess
import threading
import time
from collections.abc import Mapping, Sequence


MAX_STDIN_PAYLOAD_BYTES = 1_048_580  # 1 MiB IPC envelope plus its 4-byte frame header.


class SubprocessLauncherError(RuntimeError):
    """Raised when a safe POSIX subprocess cannot be created."""


class PosixSubprocessHandle:
    _EOF = object()
    _READ_ERROR = object()

    def __init__(self, process: subprocess.Popen[bytes]) -> None:
        self._process = process
        self._pgid = process.pid
        self._stdin_closed = False
        self._stdin_written = False
        self._events: queue.Queue[tuple[str, bytes] | tuple[str, object]] = queue.Queue(maxsize=32)
        self._pending: deque[tuple[str, bytes]] = deque()
        self._eof_streams: set[str] = set()
        self._closed = False
        self._threads = [
            threading.Thread(target=self._pump, args=("stdout", process.stdout), daemon=True),
            threading.Thread(target=self._pump, args=("stderr", process.stderr), daemon=True),
        ]
        self._threads_started = False

    def _start_pumps(self) -> None:
        """Start stream readers only after the supervisor owns this handle.

        If starting either thread fails, the supervisor can still terminate the
        process group and close this fully constructed handle.
        """
        if self._threads_started:
            return
        self._threads_started = True
        for thread in self._threads:
            thread.start()

    def _emit(self, item: tuple[str, bytes] | tuple[str, object]) -> None:
        while not self._closed:
            try:
                self._events.put(item, timeout=0.1)
                return
            except queue.Full:
                continue

    def _pump(self, name: str, stream) -> None:
        try:
            while not self._closed:
                chunk = stream.read(4096)
                if not chunk:
                    break
                self._emit((name, chunk))
        except Exception:
            # A failed reader is not EOF: treating it as EOF could report a
            # successful child result while silently dropping output.
            self._emit((name, self._READ_ERROR))
        finally:
            self._emit((name, self._EOF))

    def write_stdin(
        self,
        payload: bytes,
        *,
        max_bytes: int = MAX_STDIN_PAYLOAD_BYTES,
        timeout_seconds: float = 5.0,
    ) -> None:
        """Write one bounded request without allowing a stalled child to block forever."""
        if self._stdin_closed or self._process.stdin is None:
            raise SubprocessLauncherError("Child stdin is already closed.")
        if self._stdin_written:
            raise SubprocessLauncherError("The one-shot child request was already delivered.")
        if (isinstance(max_bytes, bool) or not isinstance(max_bytes, int)
                or not 1 <= max_bytes <= MAX_STDIN_PAYLOAD_BYTES):
            raise ValueError("max_bytes must be an integer within the configured bounded stdin limit.")
        if (isinstance(timeout_seconds, bool) or not isinstance(timeout_seconds, (int, float))
                or not 0.01 <= timeout_seconds <= 30.0):
            raise ValueError("timeout_seconds must be between 0.01 and 30 seconds.")
        if not isinstance(payload, bytes) or not payload or len(payload) > max_bytes:
            raise ValueError("stdin payload is empty or exceeds its configured limit.")

        # Consume the one-shot capability before writing. A partial/failed pipe
        # write is ambiguous and must never be retried with a second payload.
        self._stdin_written = True
        stream = self._process.stdin
        try:
            try:
                fd = stream.fileno()
            except (AttributeError, OSError, ValueError):
                # Small in-memory test doubles have no OS descriptor. Production
                # Popen pipes always take the deadline-enforced descriptor path.
                view = memoryview(payload)
                while view:
                    written = stream.write(view)
                    if not isinstance(written, int) or written <= 0:
                        raise SubprocessLauncherError("Child request write was incomplete.")
                    view = view[written:]
                stream.flush()
                return

            was_blocking = os.get_blocking(fd)
            os.set_blocking(fd, False)
            deadline = time.monotonic() + float(timeout_seconds)
            view = memoryview(payload)
            try:
                while view:
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        raise SubprocessLauncherError("Child request delivery exceeded its write deadline.")
                    _readable, writable, _errors = select.select([], [fd], [], remaining)
                    if not writable:
                        raise SubprocessLauncherError("Child request delivery exceeded its write deadline.")
                    try:
                        written = os.write(fd, view)
                    except BlockingIOError:
                        continue
                    if written <= 0:
                        raise SubprocessLauncherError("Child request write was incomplete.")
                    view = view[written:]
            finally:
                os.set_blocking(fd, was_blocking)
        except SubprocessLauncherError:
            raise
        except (BrokenPipeError, OSError, ValueError) as exc:
            raise SubprocessLauncherError("Child request could not be delivered.") from exc

    def close_stdin(self) -> None:
        """Close the request channel so a one-frame child can verify EOF."""
        if self._stdin_closed:
            return
        self._stdin_closed = True
        if self._process.stdin is not None:
            try:
                self._process.stdin.close()
            except OSError as exc:
                raise SubprocessLauncherError("Child request channel could not be closed.") from exc

    def poll(self) -> int | None:
        return self._process.poll()

    def read_available(self, wait_seconds: float, max_bytes: int) -> tuple[bytes, bytes, bool]:
        self._start_pumps()
        if isinstance(wait_seconds, bool) or not isinstance(wait_seconds, (int, float)) or wait_seconds < 0:
            raise ValueError("wait_seconds must be non-negative.")
        if isinstance(max_bytes, bool) or not isinstance(max_bytes, int) or max_bytes < 1:
            raise ValueError("max_bytes must be positive.")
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
                raise SubprocessLauncherError("Child output stream could not be read.")
            if data is self._EOF:
                self._eof_streams.add(name)
                continue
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
        try:
            os.killpg(self._pgid, signal.SIGTERM)
        except ProcessLookupError:
            pass

    def kill_group(self) -> None:
        try:
            os.killpg(self._pgid, signal.SIGKILL)
        except ProcessLookupError:
            pass

    def wait_group(self, timeout_seconds: float) -> bool:
        if isinstance(timeout_seconds, bool) or not isinstance(timeout_seconds, (int, float)) or timeout_seconds < 0:
            raise ValueError("timeout_seconds must be non-negative.")
        deadline = time.monotonic() + float(timeout_seconds)
        while True:
            self._process.poll()  # Reap the direct child when it has exited.
            try:
                os.killpg(self._pgid, 0)
                exists = True
            except ProcessLookupError:
                exists = False
            except PermissionError:
                exists = True
            if not exists:
                return self._process.poll() is not None
            if time.monotonic() >= deadline:
                return False
            time.sleep(min(0.01, max(0.0, deadline - time.monotonic())))

    def close(self) -> None:
        self._closed = True
        for stream in (self._process.stdin, self._process.stdout, self._process.stderr):
            if stream is not None:
                try:
                    stream.close()
                except OSError:
                    pass
        for thread in self._threads:
            # A sibling pump may have failed to start. Joining an unstarted
            # Thread raises RuntimeError and would mask the original failure.
            if thread.ident is not None:
                thread.join(timeout=1.0)


class PosixSubprocessLauncher:
    """Create isolated POSIX sessions with a caller-supplied minimal environment."""

    def __init__(self, *, cwd: str, environment: Mapping[str, str]) -> None:
        if os.name != "posix":
            raise SubprocessLauncherError("This launcher requires POSIX process-group semantics.")
        if not isinstance(cwd, str) or not cwd or not os.path.isabs(cwd) or not os.path.isdir(cwd):
            raise ValueError("cwd must be an existing absolute directory.")
        if not isinstance(environment, Mapping):
            raise ValueError("environment must be an explicit mapping.")
        clean_environment: dict[str, str] = {}
        for key, value in environment.items():
            if (not isinstance(key, str) or not key or "=" in key or "\x00" in key
                    or not isinstance(value, str) or "\x00" in value):
                raise ValueError("environment contains an invalid entry.")
            clean_environment[key] = value
        self._cwd = cwd
        self._environment = clean_environment

    def __call__(self, argv: tuple[str, ...]) -> PosixSubprocessHandle:
        if not isinstance(argv, (tuple, list)) or not argv:
            raise ValueError("argv must be a non-empty argument sequence.")
        args = tuple(argv)
        if any(not isinstance(part, str) or not part or "\x00" in part for part in args):
            raise ValueError("argv contains an invalid argument.")
        executable = args[0]
        if not os.path.isabs(executable) or not os.path.isfile(executable) or not os.access(executable, os.X_OK):
            raise SubprocessLauncherError("Executable must be an absolute path to an executable file.")
        try:
            process = subprocess.Popen(
                args,
                shell=False,
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                cwd=self._cwd,
                env=dict(self._environment),
                close_fds=True,
                start_new_session=True,
                bufsize=0,
            )
        except (OSError, ValueError) as exc:
            raise SubprocessLauncherError("Trusted child process could not be started.") from exc
        return PosixSubprocessHandle(process)
