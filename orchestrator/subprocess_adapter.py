"""Trusted POSIX subprocess adapter for bounded process supervision.

This is a host-process boundary, not a Docker policy or approval engine. Callers
must pass a canonical argv produced by the sandbox builder and must verify
approval, workspace integrity, and daemon preflight before invoking it.
"""
from __future__ import annotations

import os
import selectors
import signal
import subprocess
import sys
import time
from collections.abc import Mapping, Sequence
from pathlib import Path

from .process_supervisor import ProcessHandle
from .docker_socket_security import validate_docker_socket_path


class SubprocessAdapterError(RuntimeError):
    """Raised when a trusted subprocess cannot be created or supervised."""


_SAFE_ENV_KEYS = frozenset({"PATH", "LANG", "LC_ALL", "DOCKER_HOST"})


class PosixSubprocessHandle(ProcessHandle):
    """Popen wrapper that drains both pipes and signals the complete process group."""

    def __init__(self, process: subprocess.Popen[bytes]) -> None:
        if os.name != "posix":
            raise SubprocessAdapterError("The POSIX process adapter requires a POSIX host.")
        self._process = process
        self._process_group = process.pid
        self._selector = selectors.DefaultSelector()
        self._streams = {"stdout": process.stdout, "stderr": process.stderr}
        try:
            for stream in self._streams.values():
                if stream is None:
                    raise SubprocessAdapterError("Subprocess output pipes were not created.")
                os.set_blocking(stream.fileno(), False)
                self._selector.register(stream, selectors.EVENT_READ)
        except BaseException as initialization_error:
            # A partially initialized handle must not retain selector or pipe
            # descriptors. Preserve the registration failure if cleanup itself
            # also fails; the launcher owns termination of the child process.
            try:
                self._selector.close()
            except BaseException as cleanup_error:
                initialization_error.add_note(
                    f"Selector cleanup also failed: {cleanup_error!r}"
                )
            for stream in self._streams.values():
                if stream is not None and not stream.closed:
                    try:
                        stream.close()
                    except BaseException as cleanup_error:
                        initialization_error.add_note(
                            f"Pipe cleanup also failed: {cleanup_error!r}"
                        )
            raise

    def poll(self) -> int | None:
        return self._process.poll()

    def read_available(self, wait_seconds: float, max_bytes: int) -> tuple[bytes, bytes, bool]:
        if (isinstance(wait_seconds, bool) or not isinstance(wait_seconds, (int, float))
                or wait_seconds < 0 or isinstance(max_bytes, bool)
                or not isinstance(max_bytes, int) or max_bytes < 1):
            raise ValueError("Invalid process read bounds.")
        stdout = bytearray()
        stderr = bytearray()
        for key, _ in self._selector.select(float(wait_seconds)):
            stream = key.fileobj
            try:
                chunk = os.read(stream.fileno(), max_bytes)
            except BlockingIOError:
                continue
            if not chunk:
                try:
                    self._selector.unregister(stream)
                except (KeyError, ValueError):
                    pass
                stream.close()
                continue
            target = stdout if stream is self._streams["stdout"] else stderr
            target.extend(chunk)
        return bytes(stdout), bytes(stderr), not self._selector.get_map()

    def terminate_group(self) -> None:
        self._signal_group(signal.SIGTERM)

    def kill_group(self) -> None:
        self._signal_group(signal.SIGKILL)

    def _signal_group(self, signum: int) -> None:
        try:
            os.killpg(self._process_group, signum)
        except ProcessLookupError:
            pass
        except OSError as exc:
            raise SubprocessAdapterError("Could not signal the supervised process group.") from exc

    def wait_group(self, timeout_seconds: float) -> bool:
        if (isinstance(timeout_seconds, bool) or not isinstance(timeout_seconds, (int, float))
                or timeout_seconds < 0):
            raise ValueError("A non-negative process wait timeout is required.")
        deadline = time.monotonic() + float(timeout_seconds)
        while True:
            try:
                self._process.wait(timeout=min(0.05, max(0.0, deadline - time.monotonic())))
            except subprocess.TimeoutExpired:
                pass
            try:
                os.killpg(self._process_group, 0)
                group_exists = True
            except ProcessLookupError:
                group_exists = False
            except PermissionError:
                group_exists = True
            except OSError as exc:
                raise SubprocessAdapterError("Could not verify process-group termination.") from exc
            if not group_exists:
                return self._process.poll() is not None
            if time.monotonic() >= deadline:
                return False
            time.sleep(min(0.01, max(0.0, deadline - time.monotonic())))

    def close(self) -> None:
        # The launcher may exit while a descendant has closed both inherited
        # output pipes. In that case the supervisor can observe EOF and a
        # completed leader without entering its timeout path. Always verify
        # and terminate any process still in the isolated process group.
        try:
            self.kill_group()
            if not self.wait_group(1.0):
                raise SubprocessAdapterError(
                    "A descendant process remained after adapter cleanup."
                )
        finally:
            self._selector.close()
            for stream in self._streams.values():
                if stream is not None and not stream.closed:
                    stream.close()


class PosixSubprocessLauncher:
    """Launch only explicitly allowed absolute executables with a minimal environment."""

    def __init__(
        self,
        *,
        allowed_executables: Sequence[str],
        cwd: str,
        environment: Mapping[str, str] | None = None,
    ) -> None:
        if os.name != "posix":
            raise SubprocessAdapterError("The POSIX process adapter requires a POSIX host.")
        if (not isinstance(allowed_executables, (tuple, list)) or not allowed_executables
                or any(not isinstance(item, str) or not item.startswith("/")
                       or "\x00" in item for item in allowed_executables)):
            raise ValueError("An explicit allowlist of absolute executable paths is required.")
        root = Path(cwd)
        if not root.is_absolute() or not root.is_dir():
            raise ValueError("The subprocess working directory must be an existing absolute directory.")
        supplied = dict(environment or {})
        if any(key not in _SAFE_ENV_KEYS for key in supplied):
            raise ValueError("The subprocess environment contains a non-allowlisted variable.")
        if any(not isinstance(value, str) or "\x00" in value for value in supplied.values()):
            raise ValueError("Subprocess environment values must be valid strings.")
        safe_env = {"PATH": "/usr/bin:/bin", "LANG": "C.UTF-8", "LC_ALL": "C.UTF-8"}
        safe_env.update(supplied)
        docker_host = safe_env.get("DOCKER_HOST")
        if docker_host is not None and not docker_host.startswith("unix:///"):
            raise ValueError("DOCKER_HOST must identify a local Unix socket.")
        self._allowed = frozenset(allowed_executables)
        self._cwd = str(root)
        self._environment = safe_env

    @property
    def allowed_executables(self) -> tuple[str, ...]:
        """Immutable absolute executable allowlist for trusted callers."""
        return tuple(sorted(self._allowed))

    @property
    def docker_endpoint(self) -> str:
        """Explicit local Docker socket used by every launched Docker CLI call."""
        endpoint = self._environment.get("DOCKER_HOST")
        if not isinstance(endpoint, str) or not endpoint.startswith("unix:///"):
            raise SubprocessAdapterError(
                "An explicit local DOCKER_HOST socket is required for approved sandbox execution."
            )
        return endpoint

    def __call__(self, argv: tuple[str, ...]) -> PosixSubprocessHandle:
        if (not isinstance(argv, tuple) or not argv or argv[0] not in self._allowed
                or any(not isinstance(part, str) or not part or "\x00" in part for part in argv)):
            raise SubprocessAdapterError("Command is not in the exact executable allowlist.")
        docker_host = self._environment.get("DOCKER_HOST")
        if docker_host is not None:
            # Revalidate immediately before every Docker CLI operation. Parent
            # directory permissions prevent replacement by a different UID;
            # the Engine API probe separately verifies SO_PEERCRED.
            validate_docker_socket_path(docker_host[len("unix://"):])
        process: subprocess.Popen[bytes] | None = None
        try:
            launch_argv = argv
            if sys.platform.startswith("linux"):
                guard = Path(__file__).with_name("posix_exec_guard.py")
                if not guard.is_file():
                    raise SubprocessAdapterError("Linux process-group guard is missing.")
                launch_argv = (sys.executable, str(guard), "--", *argv)
            process = subprocess.Popen(
                launch_argv,
                stdin=subprocess.DEVNULL,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                shell=False,
                cwd=self._cwd,
                env=dict(self._environment),
                close_fds=True,
                start_new_session=True,
                bufsize=0,
            )
            return PosixSubprocessHandle(process)
        except BaseException as exc:
            if process is not None:
                # Popen has already created an isolated session. If handle
                # initialization fails for any reason, terminate that session
                # before propagating the original failure. Cleanup is best
                # effort, but every failed step must remain visible: otherwise
                # callers could mistake an orphaned child for a completed cleanup.
                cleanup_errors: list[str] = []
                try:
                    os.killpg(process.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
                except OSError as cleanup_error:
                    cleanup_errors.append(f"Process-group kill also failed: {cleanup_error!r}")
                try:
                    process.wait(timeout=1.0)
                except subprocess.TimeoutExpired as cleanup_error:
                    cleanup_errors.append(f"Child process did not exit after launch cleanup: {cleanup_error!r}")
                except OSError as cleanup_error:
                    cleanup_errors.append(f"Child process wait also failed: {cleanup_error!r}")
                for stream in (process.stdout, process.stderr, process.stdin):
                    if stream is not None and not stream.closed:
                        try:
                            stream.close()
                        except OSError as cleanup_error:
                            cleanup_errors.append(f"Subprocess pipe cleanup also failed: {cleanup_error!r}")
                for cleanup_error in cleanup_errors:
                    exc.add_note(cleanup_error)
            if isinstance(exc, (OSError, ValueError)):
                raise SubprocessAdapterError("Trusted subprocess launch failed.") from exc
            raise
