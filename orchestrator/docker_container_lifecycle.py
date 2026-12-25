"""Explicit Docker container lifecycle with bounded CLI calls and guaranteed removal.

This module is an execution primitive, not an authorization decision. The caller
must verify the exact approval, staged workspace fingerprint, and rootless daemon
preflight immediately before calling execute_docker_container().
"""
from __future__ import annotations

from dataclasses import dataclass
import re
import time
from typing import Protocol

from .docker_sandbox import DockerSandboxInvocation
from .process_supervisor import ProcessResult, supervise_process
from .process_supervisor import ProcessHandle
from .subprocess_adapter import PosixSubprocessLauncher


_CONTAINER_ID = re.compile(r"^[0-9a-f]{64}$")
_EXIT_CODE = re.compile(r"^[0-9]{1,3}$")
def _valid_docker_host(value: object) -> bool:
    if (not isinstance(value, str) or not value.startswith("unix:///")
            or "," in value or chr(0) in value):
        return False
    path_parts = value[8:].split("/")
    return bool(path_parts) and all(part not in {"", ".", ".."} for part in path_parts)



class DockerLifecycleError(RuntimeError):
    """A container lifecycle operation failed closed."""


class DockerContainerTimeout(DockerLifecycleError):
    """The container did not finish before its approved deadline."""


class DockerCleanupError(DockerLifecycleError):
    """The container could not be confirmed removed."""


class DockerContainerBackend(Protocol):
    def create(self, invocation: DockerSandboxInvocation, timeout_seconds: float) -> str: ...
    def start(self, container_id: str, timeout_seconds: float) -> None: ...
    def wait(self, container_id: str, timeout_seconds: float) -> int: ...
    def logs(self, container_id: str, timeout_seconds: float, output_limit_bytes: int) -> ProcessResult: ...
    def stop(self, container_id: str, timeout_seconds: float) -> None: ...
    def remove(self, container_id: str, timeout_seconds: float) -> None: ...


@dataclass(frozen=True)
class DockerContainerReport:
    container_id: str
    exit_code: int
    stdout: bytes
    stderr: bytes
    output_bytes: int
    timed_out: bool
    output_limited: bool
    terminated: bool
    removed: bool


def _remaining(deadline: float, clock) -> float:
    value = deadline - clock()
    if value <= 0:
        raise DockerContainerTimeout("Docker container exceeded its approved wall-clock deadline.")
    return value


def execute_docker_container(
    invocation: DockerSandboxInvocation,
    backend: DockerContainerBackend,
    *,
    timeout_seconds: float,
    output_limit_bytes: int,
    cleanup_timeout_seconds: float = 10.0,
    clock=time.monotonic,
) -> DockerContainerReport:
    """Create, start, wait, collect bounded logs, and always remove one container."""
    if not isinstance(invocation, DockerSandboxInvocation):
        raise TypeError("A canonical DockerSandboxInvocation is required.")
    for name, value, low, high in (
        ("timeout_seconds", timeout_seconds, 0.01, 600.0),
        ("output_limit_bytes", output_limit_bytes, 1, 10_000_000),
        ("cleanup_timeout_seconds", cleanup_timeout_seconds, 0.1, 30.0),
    ):
        if isinstance(value, bool) or not isinstance(value, (int, float)) or not low <= value <= high:
            raise ValueError(f"{name} is outside the permitted range.")
    for method in ("create", "start", "wait", "logs", "stop", "remove"):
        if not callable(getattr(backend, method, None)):
            raise TypeError("A complete Docker container lifecycle backend is required.")

    deadline = clock() + float(timeout_seconds)
    container_id = ""
    started = False
    should_stop = False
    primary_error = None
    cleanup_error = None
    exit_code = None
    log_result = ProcessResult(None, b"", b"", 0, False, False, False)
    timed_out = False
    try:
        container_id = backend.create(invocation, _remaining(deadline, clock))
        if not isinstance(container_id, str) or not _CONTAINER_ID.fullmatch(container_id):
            raise DockerLifecycleError("Docker create did not return a canonical container ID.")
        # A failed start may still have partially started the container.
        # From this point onward, always attempt stop before removal.
        started = True
        backend.start(container_id, _remaining(deadline, clock))
        try:
            exit_code = backend.wait(container_id, _remaining(deadline, clock))
        except DockerContainerTimeout:
            timed_out = True
            should_stop = True
            raise
        if isinstance(exit_code, bool) or not isinstance(exit_code, int) or not 0 <= exit_code <= 255:
            raise DockerLifecycleError("Docker wait returned an invalid container exit code.")
        log_result = backend.logs(
            container_id, _remaining(deadline, clock), output_limit_bytes,
        )
        if not isinstance(log_result, ProcessResult):
            raise DockerLifecycleError("Docker logs returned an invalid bounded result.")
    except DockerContainerTimeout as exc:
        primary_error = exc
        timed_out = True
        should_stop = bool(container_id)
    except Exception as exc:
        primary_error = exc
        should_stop = bool(container_id)
    finally:
        if container_id:
            if should_stop and started:
                try:
                    backend.stop(container_id, float(cleanup_timeout_seconds))
                except Exception as exc:
                    cleanup_error = exc
            try:
                backend.remove(container_id, float(cleanup_timeout_seconds))
            except Exception as exc:
                cleanup_error = cleanup_error or exc

    if cleanup_error is not None:
        raise DockerCleanupError(
            "Docker container stop/removal could not be confirmed; execution is blocked."
        ) from cleanup_error
    if primary_error is not None:
        if isinstance(primary_error, DockerContainerTimeout):
            raise primary_error
        if isinstance(primary_error, DockerLifecycleError):
            raise primary_error
        raise DockerLifecycleError("Docker container execution failed; cleanup was attempted.") from primary_error
    if not container_id or exit_code is None:
        raise DockerLifecycleError("Docker execution did not produce a confirmed container result.")
    return DockerContainerReport(
        container_id=container_id,
        exit_code=exit_code,
        stdout=log_result.stdout,
        stderr=log_result.stderr,
        output_bytes=log_result.output_bytes,
        timed_out=timed_out or log_result.timed_out,
        output_limited=log_result.output_limited,
        terminated=log_result.terminated or should_stop,
        removed=True,
    )


class DockerCliBackend:
    """Docker CLI lifecycle adapter; all host processes use bounded supervision."""

    def __init__(
        self,
        launcher: PosixSubprocessLauncher,
        *,
        docker_executable: str | None = None,
        docker_host: str | None = None,
        cleanup_timeout_seconds: float = 10.0,
        cleanup_output_limit_bytes: int = 4096,
    ) -> None:
        if not callable(launcher):
            raise TypeError("A trusted POSIX subprocess launcher is required.")
        allowed = getattr(launcher, "allowed_executables", ())
        if docker_executable is None:
            docker_executable = allowed[0] if len(allowed) == 1 else "docker"
        if (not isinstance(docker_executable, str) or not docker_executable
                or chr(0) in docker_executable):
            raise ValueError("A valid Docker executable path is required.")
        if allowed and docker_executable not in allowed:
            raise ValueError("Docker executable is not in the launcher's exact allowlist.")
        configured_host = getattr(launcher, "configured_docker_host", None)
        if docker_host is None:
            docker_host = configured_host
        if isinstance(launcher, PosixSubprocessLauncher) and not docker_host:
            raise ValueError("A pinned local Docker Unix socket is required for the POSIX launcher.")
        if docker_host is not None and (
            not _valid_docker_host(docker_host)
            or ".." in docker_host.split("/")
        ):
            raise ValueError("Docker host must be an explicit local Unix socket endpoint.")
        if configured_host is not None and docker_host != configured_host:
            raise ValueError("Docker host must match the launcher's configured DOCKER_HOST.")
        if not 0.1 <= cleanup_timeout_seconds <= 30:
            raise ValueError("Cleanup timeout must be between 0.1 and 30 seconds.")
        if not 1 <= cleanup_output_limit_bytes <= 65536:
            raise ValueError("Cleanup output limit is outside the permitted range.")
        self._launcher = launcher
        self._docker_executable = docker_executable
        self._docker_host = docker_host
        self._cleanup_timeout = float(cleanup_timeout_seconds)
        self._cleanup_output_limit = int(cleanup_output_limit_bytes)

    @property
    def docker_executable(self) -> str:
        return self._docker_executable

    @property
    def docker_host(self) -> str | None:
        return self._docker_host

    @property
    def production_ready(self) -> bool:
        return (
            isinstance(self._launcher, PosixSubprocessLauncher)
            and self._docker_executable in self._launcher.allowed_executables
            and self._docker_executable.startswith("/")
            and self._docker_host is not None
            and self._launcher.configured_docker_host in (None, self._docker_host)
        )

    def _run_result(self, argv: tuple[str, ...], timeout: float, output_limit: int) -> ProcessResult:
        command = (self._docker_executable, *argv[1:])
        if self._docker_host is not None:
            command = (self._docker_executable, "--host", self._docker_host, *argv[1:])
        result = supervise_process(
            command, self._launcher,
            timeout_seconds=min(float(timeout), 600.0),
            output_limit_bytes=output_limit,
        )
        if not isinstance(result, ProcessResult):
            raise DockerLifecycleError("Docker CLI supervisor returned an invalid result.")
        return result

    def _run(self, argv: tuple[str, ...], timeout: float, output_limit: int) -> ProcessResult:
        result = self._run_result(argv, timeout, output_limit)
        if result.timed_out:
            raise DockerContainerTimeout("A Docker CLI lifecycle operation timed out.")
        if result.exit_code != 0:
            raise DockerLifecycleError("A Docker CLI lifecycle operation failed.")
        return result

    def create(self, invocation: DockerSandboxInvocation, timeout_seconds: float) -> str:
        if not invocation.argv or invocation.argv[:2] != ("docker", "run"):
            raise DockerLifecycleError("Only a canonical docker run invocation can be converted to create.")
        args = invocation.argv[2:]
        if args and args[0] == "--rm":
            args = args[1:]
        result = self._run(("docker", "create", *args), timeout_seconds, 256)
        container_id = result.stdout.decode("ascii", errors="strict").strip()
        if not _CONTAINER_ID.fullmatch(container_id):
            raise DockerLifecycleError("Docker create returned an invalid container identifier.")
        return container_id

    def start(self, container_id: str, timeout_seconds: float) -> None:
        self._run(("docker", "start", container_id), timeout_seconds, 256)

    def wait(self, container_id: str, timeout_seconds: float) -> int:
        result = self._run(("docker", "wait", container_id), timeout_seconds, 64)
        value = result.stdout.decode("ascii", errors="strict").strip()
        if not _EXIT_CODE.fullmatch(value):
            raise DockerLifecycleError("Docker wait returned an invalid exit code.")
        code = int(value)
        if code > 255:
            raise DockerLifecycleError("Docker wait exit code is outside the supported range.")
        return code

    def logs(self, container_id: str, timeout_seconds: float, output_limit_bytes: int) -> ProcessResult:
        result = self._run_result(
            ("docker", "logs", container_id), timeout_seconds, output_limit_bytes,
        )
        if result.timed_out:
            raise DockerContainerTimeout("Docker log collection exceeded its bounded deadline.")
        # Output overflow intentionally terminates the logs CLI. Preserve the
        # bounded partial output and its output_limited flag for the caller.
        if result.exit_code != 0 and not result.output_limited:
            raise DockerLifecycleError("Docker log collection failed.")
        return result

    def stop(self, container_id: str, timeout_seconds: float) -> None:
        self._run(("docker", "stop", "--time", "1", container_id), timeout_seconds, self._cleanup_output_limit)

    def remove(self, container_id: str, timeout_seconds: float) -> None:
        self._run(("docker", "rm", "--force", container_id), timeout_seconds, self._cleanup_output_limit)
