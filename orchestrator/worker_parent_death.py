"""Linux parent-death signal installation for the fixed worker child.

PR_SET_PDEATHSIG is deliberately installed before importing the worker runtime.
It is a process-lifecycle guard, not a process-tree sandbox: descendants do not
inherit the setting, and Linux ties the signal to the parent thread's lifetime.
"""
from __future__ import annotations

import ctypes
import os
import signal
import sys


class ParentDeathProtectionError(RuntimeError):
    """Raised when the required Linux parent-death guard cannot be installed."""


def install_linux_parent_death_signal(expected_parent_pid: str | int) -> bool:
    """Install SIGKILL-on-parent-thread-death and close the fork/exec race.

    Returns False on non-Linux POSIX systems, where PR_SET_PDEATHSIG is absent.
    On Linux this fails closed if the expected parent is missing, malformed,
    already gone, or the prctl operation fails.
    """
    if not sys.platform.startswith("linux"):
        return False
    if isinstance(expected_parent_pid, bool):
        raise ParentDeathProtectionError("Expected parent identity is invalid.")
    try:
        expected = int(expected_parent_pid)
    except (TypeError, ValueError):
        raise ParentDeathProtectionError("Expected parent identity is invalid.") from None
    if expected <= 1:
        raise ParentDeathProtectionError("Expected parent identity is invalid.")
    if os.getppid() != expected:
        raise ParentDeathProtectionError("Worker parent exited before protection was installed.")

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
    # PR_SET_PDEATHSIG = 1. SIGKILL prevents a child from masking or deferring
    # its own termination. It does not terminate grandchildren.
    result = prctl(1, signal.SIGKILL, 0, 0, 0)
    if result != 0:
        error_number = ctypes.get_errno()
        raise ParentDeathProtectionError(
            "Linux parent-death protection could not be installed."
        ) from OSError(error_number, os.strerror(error_number))

    # If the parent died between the first check and prctl, no signal is sent
    # retroactively. This second check closes that race.
    if os.getppid() != expected:
        raise ParentDeathProtectionError("Worker parent exited during protection setup.")
    return True
