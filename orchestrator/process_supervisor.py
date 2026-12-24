"""Bounded process supervision contract; no process is launched by this module.

A trusted backend must supply a ProcessHandle implementation. The controller
owns deadlines, aggregate output accounting, process-group termination, and cleanup.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Callable, Protocol, Sequence
import time
import sys


class ProcessSupervisorError(RuntimeError):
    """Raised when a supervised process cannot be stopped or cleaned up."""


class ProcessCancelled(ProcessSupervisorError):
    """Raised after cancellation is requested and the complete process group stops."""


class ProcessHandle(Protocol):
    def poll(self) -> int | None: ...
    def read_available(self, wait_seconds: float, max_bytes: int) -> tuple[bytes, bytes, bool]: ...
    def terminate_group(self) -> None: ...
    def kill_group(self) -> None: ...
    def wait_group(self, timeout_seconds: float) -> bool: ...
    def close(self) -> None: ...


@dataclass(frozen=True)
class ProcessResult:
    exit_code: int | None
    stdout: bytes
    stderr: bytes
    output_bytes: int
    timed_out: bool
    output_limited: bool
    terminated: bool


def _stop_process(handle: ProcessHandle, grace_seconds: float) -> int:
    """Stop the complete session, including descendants, or fail closed."""
    handle.terminate_group()
    stopped = handle.wait_group(grace_seconds)
    if not stopped:
        handle.kill_group()
        stopped = handle.wait_group(grace_seconds)
    if not stopped:
        raise ProcessSupervisorError("Process group did not stop after termination escalation.")
    code = handle.poll()
    if code is None:
        raise ProcessSupervisorError("Launcher exit could not be confirmed after process-group cleanup.")
    return code


def supervise_process(
    argv: Sequence[str],
    launcher: Callable[[tuple[str, ...]], ProcessHandle],
    *,
    timeout_seconds: float,
    output_limit_bytes: int,
    termination_grace_seconds: float = 1.0,
    poll_interval_seconds: float = 0.05,
    clock: Callable[[], float] = time.monotonic,
    cancel_check: Callable[[], bool] | None = None,
    on_started: Callable[[ProcessHandle], None] | None = None,
) -> ProcessResult:
    """Launch through an injected trusted adapter and enforce hard wall/output limits.

    The launcher must use shell=False, a bounded one-shot stdin request pipe, a minimal environment,
    closed inherited descriptors, and a new process session. Its wait_group()
    must confirm every process in that session has exited, not just the launcher.
    This module deliberately does not implement a host or Docker launcher.
    """
    if not isinstance(argv, (tuple, list)) or not argv or any(
        not isinstance(part, str) or not part or "\x00" in part for part in argv
    ):
        raise ValueError("argv must be a non-empty sequence of safe argument strings.")
    for name, value, minimum, maximum in (
        ("timeout_seconds", timeout_seconds, 0.01, 600.0),
        ("output_limit_bytes", output_limit_bytes, 1, 10_000_000),
        ("termination_grace_seconds", termination_grace_seconds, 0.01, 10.0),
        ("poll_interval_seconds", poll_interval_seconds, 0.001, 1.0),
    ):
        if isinstance(value, bool) or not isinstance(value, (int, float)) or not minimum <= value <= maximum:
            raise ValueError(f"{name} is outside the permitted range.")

    if cancel_check is not None and not callable(cancel_check):
        raise ValueError("cancel_check must be callable when supplied.")
    if on_started is not None and not callable(on_started):
        raise ValueError("on_started must be callable when supplied.")

    handle = launcher(tuple(argv))
    stdout = bytearray()
    stderr = bytearray()
    output_bytes = 0
    timed_out = False
    output_limited = False
    terminated = False
    exit_code: int | None = None
    eof = False
    exited_at: float | None = None
    process_group_stopped = False
    try:
        # The handle is already owned here: even a failing injected clock must
        # pass through the same process-group termination and close path.
        started = clock()
        deadline = started + float(timeout_seconds)
        if on_started is not None:
            on_started(handle)
        while not eof or handle.poll() is None:
            if cancel_check is not None:
                cancelled = cancel_check()
                if not isinstance(cancelled, bool):
                    raise ProcessSupervisorError("Cancellation check returned an invalid result.")
                if cancelled:
                    terminated = True
                    _stop_process(handle, float(termination_grace_seconds))
                    process_group_stopped = True
                    raise ProcessCancelled("Process execution was cancelled by the supervisor.")
            now = clock()
            if now >= deadline:
                timed_out = True
                terminated = True
                exit_code = _stop_process(handle, float(termination_grace_seconds))
                process_group_stopped = True
                break
            if exited_at is not None and now - exited_at > float(termination_grace_seconds):
                terminated = True
                exit_code = _stop_process(handle, float(termination_grace_seconds))
                process_group_stopped = True
                break

            remaining = output_limit_bytes - output_bytes
            out, err, eof = handle.read_available(
                min(float(poll_interval_seconds), max(0.0, deadline - now)),
                max(1, remaining + 1),
            )
            if not isinstance(out, bytes) or not isinstance(err, bytes) or not isinstance(eof, bool):
                raise ProcessSupervisorError("Process adapter returned an invalid read result.")
            combined = out + err
            if combined:
                allowed = max(0, remaining)
                kept = combined[:allowed]
                if kept:
                    stdout_kept = min(len(out), len(kept))
                    stdout.extend(out[:stdout_kept])
                    stderr.extend(kept[stdout_kept:])
                output_bytes += len(kept)
                if len(combined) > allowed:
                    output_limited = True
                    terminated = True
                    exit_code = _stop_process(handle, float(termination_grace_seconds))
                    process_group_stopped = True
                    break

            code = handle.poll()
            if code is not None and exited_at is None:
                exited_at = clock()
                exit_code = code
            if eof and code is not None:
                exit_code = code
                # EOF only proves that the captured pipes were closed. A child
                # may have redirected its descriptors and remained in the
                # session, so normal launcher exit must also prove group exit.
                if not handle.wait_group(float(termination_grace_seconds)):
                    terminated = True
                    exit_code = _stop_process(handle, float(termination_grace_seconds))
                process_group_stopped = True
                break

        if exit_code is None:
            exit_code = handle.poll()
        if exit_code is None:
            raise ProcessSupervisorError("Process exit could not be confirmed.")
        return ProcessResult(
            exit_code=exit_code, stdout=bytes(stdout), stderr=bytes(stderr),
            output_bytes=output_bytes, timed_out=timed_out,
            output_limited=output_limited, terminated=terminated,
        )
    except BaseException as primary_error:
        # Once the launcher exists, every exceptional exit must first prove that
        # its entire process group is gone. Closing the handle alone is not cleanup.
        if not process_group_stopped:
            try:
                _stop_process(handle, float(termination_grace_seconds))
                process_group_stopped = True
            except BaseException as cleanup_error:
                # Preserve the original failure as the exception callers see;
                # retain the failed cleanup as its explicit chained cause.
                raise primary_error from cleanup_error
        raise primary_error
    finally:
        # Cleanup failure must not replace the exception that caused cleanup.
        # On an otherwise successful run, however, a failed close is itself a
        # supervision failure and must remain visible to the caller.
        active_exception = sys.exc_info()[0] is not None
        try:
            handle.close()
        except BaseException as close_error:
            if not active_exception:
                raise ProcessSupervisorError(
                    "Process handle could not be closed cleanly."
                ) from close_error
