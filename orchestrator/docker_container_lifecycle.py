"""Explicit Docker lifecycle with bounded calls and fail-closed cleanup.

This module is an execution primitive, not an authorization decision. The caller
must verify the exact approval, staged workspace fingerprint, and rootless daemon
preflight immediately before calling execute_docker_container().
"""
from __future__ import annotations

from dataclasses import dataclass
import math
import re
import time
from typing import Callable, Protocol

from .docker_sandbox import DockerSandboxInvocation, require_builder_issued_invocation
from .process_supervisor import ProcessCancelled, ProcessResult, supervise_process
from .subprocess_adapter import PosixSubprocessLauncher


_CONTAINER_ID = re.compile(r"^[0-9a-f]{64}$")
_EXIT_CODE = re.compile(r"^[0-9]{1,3}$")


def _require_container_id(container_id: str) -> str:
    """Reject option-like, abbreviated, or otherwise untrusted Docker IDs."""
    if not isinstance(container_id, str) or not _CONTAINER_ID.fullmatch(container_id):
        raise DockerLifecycleError("A canonical full container ID is required.")
    return container_id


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
    before_create: Callable[[], None] | None = None,
    after_create: Callable[[str], None] | None = None,
    on_create_uncertain: Callable[[str], None] | None = None,
) -> DockerContainerReport:
    """Create, run, collect bounded logs, then safely stop/remove the exact container.

    If a required stop cannot be confirmed, removal is deliberately skipped and
    the container is left for explicit, audited reconciliation.
    """
    for name, value, low, high in (
        ("timeout_seconds", timeout_seconds, 0.01, 600.0),
        ("output_limit_bytes", output_limit_bytes, 1, 10_000_000),
        ("cleanup_timeout_seconds", cleanup_timeout_seconds, 0.1, 30.0),
    ):
        if isinstance(value, bool) or not isinstance(value, (int, float)) or not low <= value <= high:
            raise ValueError(f"{name} is outside the permitted range.")
    require_builder_issued_invocation(
        invocation,
        timeout_seconds=timeout_seconds,
        output_limit_bytes=output_limit_bytes,
    )
    for method in ("create", "start", "wait", "logs", "stop", "remove"):
        if not callable(getattr(backend, method, None)):
            raise TypeError("A complete Docker container lifecycle backend is required.")
    if before_create is not None and not callable(before_create):
        raise TypeError("before_create must be callable when supplied.")
    if after_create is not None and not callable(after_create):
        raise TypeError("after_create must be callable when supplied.")
    if on_create_uncertain is not None and not callable(on_create_uncertain):
        raise TypeError("on_create_uncertain must be callable when supplied.")

    deadline = clock() + float(timeout_seconds)
    container_id = ""
    started = False
    should_stop = False
    primary_error = None
    cleanup_error = None
    exit_code = None
    log_result = ProcessResult(None, b"", b"", 0, False, False, False)
    timed_out = False
    preserve_for_reconciliation = False
    try:
        # Run the trusted authorization/preflight gate at the last controlled
        # point before any Docker mutation. A failure means no container exists.
        if before_create is not None:
            before_create()
        # Never interrupt `docker create` after it may have mutated the daemon:
        # finish it to capture the exact ID, then cancellation is honored by start.
        if bool(getattr(backend, "cancel_requested", False)):
            raise ProcessCancelled("Docker execution was cancelled before container creation.")
        try:
            container_id = backend.create(invocation, _remaining(deadline, clock))
        except Exception as exc:
            # A failed client response does not prove that the daemon did not
            # create the container. Preserve the durable intent for reconciliation.
            preserve_for_reconciliation = on_create_uncertain is not None
            if on_create_uncertain is not None:
                try:
                    on_create_uncertain(type(exc).__name__)
                except Exception:
                    pass
            raise
        if not isinstance(container_id, str) or not _CONTAINER_ID.fullmatch(container_id):
            preserve_for_reconciliation = after_create is not None or on_create_uncertain is not None
            raise DockerLifecycleError("Docker create did not return a canonical container ID.")
        if after_create is not None:
            try:
                after_create(container_id)
            except Exception as exc:
                # The exact ID exists, but it is not durably bound. Do not start,
                # stop, or remove it; leave it for explicit journal reconciliation.
                preserve_for_reconciliation = True
                raise DockerLifecycleError(
                    "Created container could not be durably bound; left untouched for reconciliation."
                ) from exc
        # A failed start may still have partially started the container.
        # From this point onward, always attempt stop before removal.
        started = True
        if bool(getattr(backend, "cancel_requested", False)):
            raise ProcessCancelled("Docker execution was cancelled before container start.")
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
    except ProcessCancelled as exc:
        primary_error = exc
        should_stop = bool(container_id)
    except DockerContainerTimeout as exc:
        primary_error = exc
        timed_out = True
        should_stop = bool(container_id)
    except Exception as exc:
        primary_error = exc
        should_stop = bool(container_id)
    finally:
        if container_id and not preserve_for_reconciliation:
            safe_to_remove = not should_stop
            if should_stop and started:
                try:
                    backend.stop(container_id, float(cleanup_timeout_seconds))
                    safe_to_remove = True
                except Exception as exc:
                    # Never force-remove a container whose stop was not
                    # confirmed. Leave it for explicit, audited reconciliation.
                    cleanup_error = exc
            if safe_to_remove:
                try:
                    backend.remove(container_id, float(cleanup_timeout_seconds))
                except Exception as exc:
                    cleanup_error = cleanup_error or exc

    if cleanup_error is not None:
        raise DockerCleanupError(
            "Docker container stop/removal could not be confirmed; execution is blocked."
        ) from cleanup_error
    if primary_error is not None:
        if isinstance(primary_error, ProcessCancelled):
            raise primary_error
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
        cleanup_timeout_seconds: float = 10.0,
        cleanup_output_limit_bytes: int = 4096,
        docker_executable: str = "/usr/bin/docker",
        cancel_check: Callable[[], bool] | None = None,
    ) -> None:
        if not callable(launcher):
            raise TypeError("A trusted POSIX subprocess launcher is required.")
        if not isinstance(docker_executable, str) or not docker_executable.startswith("/") or "\x00" in docker_executable:
            raise TypeError("docker_executable must be an explicit absolute path.")
        allowed = getattr(launcher, "allowed_executables", None)
        if not isinstance(allowed, (tuple, list)) or docker_executable not in allowed:
            raise TypeError("docker_executable must be present in the trusted launcher's allowlist.")
        if (
            isinstance(cleanup_timeout_seconds, bool)
            or not isinstance(cleanup_timeout_seconds, (int, float))
            or not 0.1 <= cleanup_timeout_seconds <= 30
            or not math.isfinite(cleanup_timeout_seconds)
        ):
            raise ValueError("Cleanup timeout must be a finite number between 0.1 and 30 seconds.")
        if (
            isinstance(cleanup_output_limit_bytes, bool)
            or not isinstance(cleanup_output_limit_bytes, int)
            or not 1 <= cleanup_output_limit_bytes <= 65536
        ):
            raise ValueError("Cleanup output limit must be an integer from 1 to 65536 bytes.")
        if cancel_check is not None and not callable(cancel_check):
            raise TypeError("cancel_check must be callable when supplied.")
        self._launcher = launcher
        self._docker_executable = docker_executable
        self._cancel_check = cancel_check
        self._cleanup_timeout = float(cleanup_timeout_seconds)
        self._cleanup_output_limit = int(cleanup_output_limit_bytes)

    @property
    def cancel_requested(self) -> bool:
        """Whether the configured cooperative cancellation source is active."""
        if self._cancel_check is None:
            return False
        value = self._cancel_check()
        if not isinstance(value, bool):
            raise DockerLifecycleError("Cancellation check returned an invalid result.")
        return value

    @property
    def docker_endpoint(self) -> str:
        """The explicit socket inherited by every Docker CLI subprocess."""
        endpoint = getattr(self._launcher, "docker_endpoint", None)
        if not isinstance(endpoint, str) or not endpoint.startswith("unix:///"):
            raise DockerLifecycleError(
                "Docker CLI launcher does not expose an explicit local socket identity."
            )
        return endpoint

    def _run_result(
        self, argv: tuple[str, ...], timeout: float, output_limit: int,
        *, allow_cancel: bool = True,
    ) -> ProcessResult:
        result = supervise_process(
            argv, self._launcher,
            timeout_seconds=min(float(timeout), 600.0),
            output_limit_bytes=output_limit,
            cancel_check=self._cancel_check if allow_cancel else None,
        )
        if not isinstance(result, ProcessResult):
            raise DockerLifecycleError("Docker CLI supervisor returned an invalid result.")
        return result

    def _run(
        self, argv: tuple[str, ...], timeout: float, output_limit: int,
        *, allow_cancel: bool = True,
    ) -> ProcessResult:
        result = self._run_result(argv, timeout, output_limit, allow_cancel=allow_cancel)
        if result.timed_out:
            raise DockerContainerTimeout("A Docker CLI lifecycle operation timed out.")
        if result.exit_code != 0:
            raise DockerLifecycleError("A Docker CLI lifecycle operation failed.")
        return result

    def create(self, invocation: DockerSandboxInvocation, timeout_seconds: float) -> str:
        require_builder_issued_invocation(invocation)
        if not invocation.argv or invocation.argv[:2] != ("docker", "run"):
            raise DockerLifecycleError("Only a canonical docker run invocation can be converted to create.")
        args = invocation.argv[2:]
        if args and args[0] == "--rm":
            args = args[1:]
        result = self._run((self._docker_executable, "create", *args), timeout_seconds, 256, allow_cancel=False)
        container_id = result.stdout.decode("ascii", errors="strict").strip()
        if not _CONTAINER_ID.fullmatch(container_id):
            raise DockerLifecycleError("Docker create returned an invalid container identifier.")
        return container_id

    def start(self, container_id: str, timeout_seconds: float) -> None:
        container_id = _require_container_id(container_id)
        self._run((self._docker_executable, "start", container_id), timeout_seconds, 256)

    def wait(self, container_id: str, timeout_seconds: float) -> int:
        container_id = _require_container_id(container_id)
        result = self._run((self._docker_executable, "wait", container_id), timeout_seconds, 64)
        value = result.stdout.decode("ascii", errors="strict").strip()
        if not _EXIT_CODE.fullmatch(value):
            raise DockerLifecycleError("Docker wait returned an invalid exit code.")
        code = int(value)
        if code > 255:
            raise DockerLifecycleError("Docker wait exit code is outside the supported range.")
        return code

    def logs(self, container_id: str, timeout_seconds: float, output_limit_bytes: int) -> ProcessResult:
        container_id = _require_container_id(container_id)
        result = self._run_result(
            (self._docker_executable, "logs", container_id), timeout_seconds, output_limit_bytes,
        )
        if result.timed_out:
            raise DockerContainerTimeout("Docker log collection exceeded its bounded deadline.")
        # Output overflow intentionally terminates the logs CLI. Preserve the
        # bounded partial output and its output_limited flag for the caller.
        if result.exit_code != 0 and not result.output_limited:
            raise DockerLifecycleError("Docker log collection failed.")
        return result

    def stop(self, container_id: str, timeout_seconds: float) -> None:
        container_id = _require_container_id(container_id)
        self._run((self._docker_executable, "stop", "--time", "1", container_id), timeout_seconds, self._cleanup_output_limit, allow_cancel=False)

    def remove(self, container_id: str, timeout_seconds: float) -> None:
        container_id = _require_container_id(container_id)
        self._run((self._docker_executable, "rm", container_id), timeout_seconds, self._cleanup_output_limit, allow_cancel=False)
