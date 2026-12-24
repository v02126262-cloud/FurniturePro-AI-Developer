"""Native Windows Job Object crash-containment integration test.

The helper process launches a sleeping grandchild into a kill-on-close Job
Object, duplicates only a synchronization handle back to this test process,
then exits abruptly without closing its Job Object. The grandchild must be
terminated by the kernel when the helper's final Job Object handle closes.
"""
from __future__ import annotations

import ctypes
import os
import subprocess
import sys
import tempfile
import time
import unittest
from ctypes import wintypes


_HELPER = r"""
import ctypes
import os
import sys
import time
from ctypes import wintypes
from orchestrator.windows_process_api import CtypesWindowsProcessApi
from orchestrator.windows_process_launcher import launch_suspended_in_job

pid_path, handle_path, target_pid = sys.argv[1], sys.argv[2], int(sys.argv[3])
api = CtypesWindowsProcessApi()
stdin_read, stdin_write = api.create_pipe(child_reads=True)
stdout_read, stdout_write = api.create_pipe(child_reads=False)
stderr_read, stderr_write = api.create_pipe(child_reads=False)
child_code = (
    "import os,time; "
    f"open({pid_path!r}, 'w').write(str(os.getpid())); "
    "time.sleep(120)"
)
resources = launch_suspended_in_job(
    api,
    (sys.executable, "-c", child_code),
    cwd=os.getcwd(),
    environment=dict(os.environ),
    stdin_read=stdin_read,
    stdout_write=stdout_write,
    stderr_write=stderr_write,
)
# Keep the child process alive, but let the test process retain a waitable
# reference so termination can be verified after this helper dies.
kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
kernel32.OpenProcess.argtypes = [wintypes.DWORD, wintypes.BOOL, wintypes.DWORD]
kernel32.OpenProcess.restype = wintypes.HANDLE
kernel32.DuplicateHandle.argtypes = [
    wintypes.HANDLE, wintypes.HANDLE, wintypes.HANDLE,
    ctypes.POINTER(wintypes.HANDLE), wintypes.DWORD, wintypes.BOOL, wintypes.DWORD,
]
kernel32.DuplicateHandle.restype = wintypes.BOOL
kernel32.GetCurrentProcess.restype = wintypes.HANDLE
target = kernel32.OpenProcess(0x0040, False, target_pid)  # PROCESS_DUP_HANDLE
if not target:
    raise ctypes.WinError(ctypes.get_last_error())
remote = wintypes.HANDLE()
if not kernel32.DuplicateHandle(
    kernel32.GetCurrentProcess(), wintypes.HANDLE(resources.process),
    target, ctypes.byref(remote), 0x00100000, False, 2,
):
    raise ctypes.WinError(ctypes.get_last_error())
kernel32.CloseHandle(target)
with open(handle_path, "w", encoding="ascii") as output:
    output.write(str(int(remote.value)))
deadline = time.monotonic() + 10
while not os.path.exists(pid_path) and time.monotonic() < deadline:
    time.sleep(0.01)
if not os.path.exists(pid_path):
    raise RuntimeError("Grandchild did not start before the helper deadline.")
# Deliberately bypass Python cleanup: process exit closes the helper's Job
# Object handle, which must trigger JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE.
os._exit(0)
"""


@unittest.skipUnless(os.name == "nt", "requires native Windows Job Objects")
class WindowsJobObjectCrashIntegrationTests(unittest.TestCase):
    def test_parent_crash_kills_grandchild_via_kill_on_job_close(self):
        kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
        kernel32.WaitForSingleObject.argtypes = [wintypes.HANDLE, wintypes.DWORD]
        kernel32.WaitForSingleObject.restype = wintypes.DWORD
        kernel32.CloseHandle.argtypes = [wintypes.HANDLE]
        kernel32.CloseHandle.restype = wintypes.BOOL

        with tempfile.TemporaryDirectory() as directory:
            pid_path = os.path.join(directory, "grandchild.pid")
            handle_path = os.path.join(directory, "grandchild.handle")
            helper = subprocess.Popen(
                [
                    sys.executable, "-c", _HELPER,
                    pid_path, handle_path, str(os.getpid()),
                ],
                cwd=os.getcwd(),
                stdin=subprocess.DEVNULL,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
            )
            stdout, stderr = helper.communicate(timeout=20)
            self.assertEqual(
                helper.returncode, 0,
                f"helper failed ({helper.returncode}); stdout={stdout!r}; stderr={stderr!r}",
            )
            self.assertTrue(os.path.isfile(pid_path), "helper never observed grandchild startup")
            self.assertTrue(os.path.isfile(handle_path), "helper did not duplicate the wait handle")

            with open(handle_path, encoding="ascii") as source:
                duplicated_process_handle = int(source.read())
            self.assertGreater(duplicated_process_handle, 0)

            try:
                result = kernel32.WaitForSingleObject(
                    wintypes.HANDLE(duplicated_process_handle), 10_000
                )
                self.assertEqual(
                    result, 0x00000000,
                    "grandchild remained alive after its parent exited and closed the Job Object",
                )
            finally:
                self.assertTrue(
                    kernel32.CloseHandle(wintypes.HANDLE(duplicated_process_handle)),
                    f"CloseHandle failed: {ctypes.get_last_error()}",
                )


if __name__ == "__main__":
    unittest.main()
