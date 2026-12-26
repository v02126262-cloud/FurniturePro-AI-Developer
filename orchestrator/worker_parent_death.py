"""Linux parent-death and isolated-process-group cleanup for the fixed worker.

PR_SET_PDEATHSIG is installed before importing the worker runtime. The parent
death signal invokes a handler that kills the original worker process group and
the worker PID, including ordinary descendants that do not inherit PDEATHSIG.
This is not a cgroup boundary: a descendant can escape by calling setpgid() or
setsid() to leave the original process group. Treat group cleanup as best-effort.
"""
from __future__ import annotations

import ctypes
import os
import signal
import sys
import threading


class ParentDeathProtectionError(RuntimeError):
    """Raised when the required Linux parent-death guard cannot be installed."""


def _task_starttime(pid: int, tid: int) -> int | None:
    """Read Linux /proc task starttime to distinguish a reused thread ID."""
    try:
        with open(f"/proc/{pid}/task/{tid}/stat", encoding="ascii") as status:
            raw = status.read()
        fields_after_comm = raw.rsplit(")", 1)[1].strip().split()
        # /proc stat field 22 (starttime); the post-comm list starts at field 3.
        return int(fields_after_comm[19])
    except (OSError, IndexError, ValueError):
        return None


def current_linux_parent_thread_identity() -> tuple[int, int] | None:
    """Return the calling Linux thread ID and its starttime token."""
    if not sys.platform.startswith("linux"):
        return None
    tid = threading.get_native_id()
    starttime = _task_starttime(os.getpid(), tid)
    if starttime is None:
        raise ParentDeathProtectionError("Launcher thread identity could not be verified.")
    return tid, starttime


def install_linux_parent_death_signal(
    expected_parent_pid: str | int,
    expected_parent_tid: str | int,
    expected_parent_starttime: str | int,
) -> bool:
    """Install parent-death group cleanup and close process/thread races.

    Returns False on non-Linux POSIX systems, where PR_SET_PDEATHSIG is absent.
    On Linux this fails closed unless both the expected parent process and the
    exact thread that created the child are still alive before and after prctl.
    """
    if not sys.platform.startswith("linux"):
        return False
    if any(isinstance(value, bool) for value in (
        expected_parent_pid, expected_parent_tid, expected_parent_starttime
    )):
        raise ParentDeathProtectionError("Expected parent identity is invalid.")
    try:
        expected_pid = int(expected_parent_pid)
        expected_tid = int(expected_parent_tid)
        expected_starttime = int(expected_parent_starttime)
    except (TypeError, ValueError):
        raise ParentDeathProtectionError("Expected parent identity is invalid.") from None
    if expected_pid <= 1 or expected_tid <= 0 or expected_starttime < 0:
        raise ParentDeathProtectionError("Expected parent identity is invalid.")

    def parent_identity_matches() -> bool:
        return (
            os.getppid() == expected_pid
            and _task_starttime(expected_pid, expected_tid) == expected_starttime
        )

    if not parent_identity_matches():
        raise ParentDeathProtectionError("Worker parent thread exited before protection was installed.")

    # The worker is launched as a new session/process-group leader. A distinct
    # parent-death signal lets it kill the whole isolated group without changing
    # the supervisor's normal SIGTERM grace-period behavior.
    if os.getpgrp() != os.getpid():
        raise ParentDeathProtectionError("Worker must own an isolated process group.")

    # Capture the original PGID once. Never derive the cleanup target from
    # getpgrp() inside the signal handler: worker code can change its own PGID.
    worker_pgid = os.getpgrp()

    def terminate_worker_process_group(_signum, _frame) -> None:
        try:
            os.killpg(worker_pgid, signal.SIGKILL)
        except OSError:
            pass
        # Also kill the worker itself if it moved out of the original group.
        # Descendants that independently changed PGID/session remain outside
        # this best-effort boundary and require cgroup-level containment.
        try:
            os.kill(os.getpid(), signal.SIGKILL)
        except OSError:
            pass

    try:
        signal.signal(signal.SIGUSR1, terminate_worker_process_group)
    except (ValueError, OSError):
        raise ParentDeathProtectionError("Worker process-group death handler could not be installed.") from None

    libc = ctypes.CDLL(None, use_errno=True)
    prctl = libc.prctl
    prctl.argtypes = (
        ctypes.c_int,
        ctypes.c_ulong,
        ctypes.c_ulong,
        ctypes.c_ulong,
        ctypes.c_ulong,
    )
    prctl.restype = ctypes.c_int
    # PR_SET_PDEATHSIG = 1. SIGUSR1 is handled above by killing the isolated
    # process group, including descendants that do not inherit PDEATHSIG.
    result = prctl(1, signal.SIGUSR1, 0, 0, 0)
    if result != 0:
        error_number = ctypes.get_errno()
        raise ParentDeathProtectionError(
            "Linux parent-death protection could not be installed."
        ) from OSError(error_number, os.strerror(error_number))

    # If the parent process or spawning thread died between the first check
    # and prctl, no signal is sent retroactively. Recheck both identities.
    if not parent_identity_matches():
        raise ParentDeathProtectionError("Worker parent exited during protection setup.")
    return True
