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

from .docker_sandbox import DockerSandboxInvocation, docker_invocation_fingerprint
from .docker_create_attempt_journal import (
    DockerCreateIntent, DockerCreateResolution, SQLiteDockerCreateAttemptJournal,
)
from .docker_create_attempt_recovery import resolve_docker_create_attempt
from .docker_inventory_adapter import DockerInventoryProbe
from .process_supervisor import ProcessResult, supervise_process
from .process_supervisor import ProcessHandle
from .subprocess_adapter import PosixSubprocessLauncher
from .docker_endpoint import DockerDaemonEndpoint


_CONTAINER_ID = re.compile(r"^[0-9a-f]{64}$")
_EXIT_CODE = re.compile(r"^[0-9]{1,3}$")


class DockerLifecycleError(RuntimeError):
    """A container lifecycle operation failed closed."""


class DockerContainerTimeout(DockerLifecycleError):
    """The container did not finish before its approved deadline."""


class DockerCreateRecoveryRequired(DockerLifecycleError):
    """A create timeout was reconciled to durable read-only evidence."""

    def __init__(self, resolution: DockerCreateResolution):
        self.resolution = resolution
        super().__init__(
            "Docker create timed out; recovery evidence was persisted with status "
            + resolution.status + ". No container lifecycle action was attempted."
        )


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
    create_attempt_journal: SQLiteDockerCreateAttemptJournal | None = None,
    create_attempt_intent: DockerCreateIntent | None = None,
    create_attempt_recovery_probe: DockerInventoryProbe | None = None,
    create_attempt_recovery_now_epoch: int | None = None,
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

    if isinstance(output_limit_bytes, bool) or not isinstance(output_limit_bytes, int):
        raise ValueError("output_limit_bytes must be an integer number of bytes.")

    if invocation.create_attempt_id is None:
        if create_attempt_journal is not None or create_attempt_intent is not None:
            raise DockerLifecycleError("A create-attempt journal requires an invocation attempt ID.")
    else:
        identity = invocation.execution_identity
        if (not isinstance(create_attempt_journal, SQLiteDockerCreateAttemptJournal)
                or not isinstance(create_attempt_intent, DockerCreateIntent)):
            raise DockerLifecycleError("A durable create-attempt journal and typed intent are required.")
        if (create_attempt_intent.attempt_id != invocation.create_attempt_id
                or identity is None
                or create_attempt_intent.execution_id != identity.task_id
                or create_attempt_intent.task_id != identity.task_id
                or create_attempt_intent.worker_id != identity.worker_id
                or create_attempt_intent.lease_generation != identity.lease_generation
                or create_attempt_intent.worker_registration_generation != identity.worker_registration_generation
                or create_attempt_intent.invocation_fingerprint != docker_invocation_fingerprint(invocation)):
            raise DockerLifecycleError("Create-attempt intent does not match the invocation's fenced identity and fingerprint.")
    if create_attempt_recovery_probe is not None:
        if invocation.create_attempt_id is None or create_attempt_journal is None:
            raise DockerLifecycleError("Read-only create recovery requires a durable attempt journal.")
        if (isinstance(create_attempt_recovery_now_epoch, bool)
                or not isinstance(create_attempt_recovery_now_epoch, int)
                or create_attempt_recovery_now_epoch < create_attempt_intent.created_at):
            raise DockerLifecycleError("A valid recovery observation epoch is required.")
    elif create_attempt_recovery_now_epoch is not None:
        raise DockerLifecycleError("A recovery observation epoch requires a recovery probe.")

    if invocation.create_attempt_id is not None:
        # A persisted attempt never authorizes another Docker create. A caller
        # may, however, supply a read-only probe to reconcile that exact attempt.
        if not create_attempt_journal.record_intent(create_attempt_intent):
            if create_attempt_recovery_probe is None:
                raise DockerLifecycleError(
                    "Create attempt already exists; duplicate Docker create is blocked pending recovery."
                )
            resolution = create_attempt_journal.get_resolution(invocation.create_attempt_id)
            if resolution is None:
                resolution = resolve_docker_create_attempt(
                    create_attempt_recovery_probe, create_attempt_journal,
                    invocation.create_attempt_id,
                    expected_daemon_id=create_attempt_intent.daemon_id,
                    now_epoch=create_attempt_recovery_now_epoch,
                )
            raise DockerCreateRecoveryRequired(resolution)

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
        try:
            created_id = backend.create(invocation, _remaining(deadline, clock))
        except DockerContainerTimeout as create_error:
            if create_attempt_recovery_probe is not None:
                resolution = resolve_docker_create_attempt(
                    create_attempt_recovery_probe, create_attempt_journal,
                    invocation.create_attempt_id,
                    expected_daemon_id=create_attempt_intent.daemon_id,
                    now_epoch=create_attempt_recovery_now_epoch,
                )
                raise DockerCreateRecoveryRequired(resolution) from create_error
            raise
        if not isinstance(created_id, str) or not _CONTAINER_ID.fullmatch(created_id):
            # Never pass an untrusted create response to stop/rm as a CLI
            # argument. No canonical identity is available for safe cleanup.
            raise DockerLifecycleError("Docker create did not return a canonical container ID.")
        container_id = created_id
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
        read_only_probe: object,
        cleanup_timeout_seconds: float = 10.0,
        cleanup_output_limit_bytes: int = 4096,
    ) -> None:
        if not callable(launcher):
            raise TypeError("A trusted POSIX subprocess launcher is required.")
        endpoint = getattr(launcher, "docker_endpoint", None)
        if not isinstance(endpoint, DockerDaemonEndpoint):
            raise TypeError("Docker CLI lifecycle requires an explicitly pinned DockerDaemonEndpoint.")
        probe_endpoint = getattr(read_only_probe, "endpoint", None)
        if probe_endpoint != endpoint:
            raise TypeError("Docker CLI launcher and read-only probe must share the same DockerDaemonEndpoint.")
        if not 0.1 <= cleanup_timeout_seconds <= 30:
            raise ValueError("Cleanup timeout must be between 0.1 and 30 seconds.")
        if not 1 <= cleanup_output_limit_bytes <= 65536:
            raise ValueError("Cleanup output limit is outside the permitted range.")
        self._launcher = launcher
        self.endpoint = endpoint
        self._read_only_probe = read_only_probe
        self._cleanup_timeout = float(cleanup_timeout_seconds)
        self._cleanup_output_limit = int(cleanup_output_limit_bytes)

    def _run_result(self, argv: tuple[str, ...], timeout: float, output_limit: int) -> ProcessResult:
        result = supervise_process(
            argv, self._launcher,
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
        if (
            not invocation.argv or invocation.argv[:2] != ("docker", "run")
            or len(invocation.argv) < 4 or invocation.argv[2] != "--rm"
        ):
            raise DockerLifecycleError("Only a canonical docker run invocation can be converted to create.")
        # Remove only the builder-owned auto-remove flag. Application arguments
        # may legitimately contain the same token and must remain unchanged.
        args = invocation.argv[3:]
        result = self._run(("docker", "create", *args), timeout_seconds, 256)
        container_id = result.stdout.decode("ascii", errors="strict").strip()
        if not _CONTAINER_ID.fullmatch(container_id):
            raise DockerLifecycleError("Docker create returned an invalid container identifier.")
        return container_id

    @staticmethod
    def _require_container_id(container_id: str) -> str:
        if not isinstance(container_id, str) or not _CONTAINER_ID.fullmatch(container_id):
            raise DockerLifecycleError("A canonical Docker container ID is required.")
        return container_id

    def start(self, container_id: str, timeout_seconds: float) -> None:
        container_id = self._require_container_id(container_id)
        self._run(("docker", "start", container_id), timeout_seconds, 256)

    def wait(self, container_id: str, timeout_seconds: float) -> int:
        container_id = self._require_container_id(container_id)
        result = self._run(("docker", "wait", container_id), timeout_seconds, 64)
        value = result.stdout.decode("ascii", errors="strict").strip()
        if not _EXIT_CODE.fullmatch(value):
            raise DockerLifecycleError("Docker wait returned an invalid exit code.")
        code = int(value)
        if code > 255:
            raise DockerLifecycleError("Docker wait exit code is outside the supported range.")
        return code

    def logs(self, container_id: str, timeout_seconds: float, output_limit_bytes: int) -> ProcessResult:
        container_id = self._require_container_id(container_id)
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
        container_id = self._require_container_id(container_id)
        self._run(("docker", "stop", "--time", "1", container_id), timeout_seconds, self._cleanup_output_limit)

    def remove(self, container_id: str, timeout_seconds: float) -> None:
        container_id = self._require_container_id(container_id)
        self._run(("docker", "rm", "--force", container_id), timeout_seconds, self._cleanup_output_limit)
