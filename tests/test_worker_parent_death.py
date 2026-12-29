from __future__ import annotations

import os
import signal
import subprocess
import sys
import tempfile
import time
import unittest


@unittest.skipUnless(
    sys.platform.startswith("linux") and os.uname().machine.lower() in {
        "x86_64", "amd64", "aarch64", "arm64",
    },
    "Linux parent-death seccomp protection is supported only on listed architectures",
)
class WorkerParentDeathTests(unittest.TestCase):
    def test_parent_process_death_kills_worker_and_same_group_descendant(self):
        project_root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        with tempfile.TemporaryDirectory() as directory:
            marker = os.path.join(directory, "worker-pids.txt")
            helper_code = r"""
import os
import subprocess
import sys
import time
from orchestrator.worker_parent_death import current_linux_parent_thread_identity

tid, starttime = current_linux_parent_thread_identity()
environment = dict(os.environ)
environment["_FURNITUREPRO_PARENT_PID"] = str(os.getpid())
environment["_FURNITUREPRO_PARENT_TID"] = str(tid)
environment["_FURNITUREPRO_PARENT_STARTTIME"] = str(starttime)
marker = sys.argv[1]
worker_code = r'''
import os
import subprocess
import sys
import time
from orchestrator.worker_parent_death import install_linux_parent_death_signal

install_linux_parent_death_signal(
    os.environ["_FURNITUREPRO_PARENT_PID"],
    os.environ["_FURNITUREPRO_PARENT_TID"],
    os.environ["_FURNITUREPRO_PARENT_STARTTIME"],
)
descendant = subprocess.Popen(
    [sys.executable, "-c", "import time; time.sleep(30)"],
    stdin=subprocess.DEVNULL,
    stdout=subprocess.DEVNULL,
    stderr=subprocess.DEVNULL,
)
with open(sys.argv[1], "w", encoding="ascii") as output:
    output.write(f"{os.getpid()} {descendant.pid}")
    output.flush()
    os.fsync(output.fileno())
while True:
    time.sleep(1)
'''
worker = subprocess.Popen(
    [sys.executable, "-c", worker_code, marker],
    cwd=sys.argv[2],
    env=environment,
    stdin=subprocess.DEVNULL,
    stdout=subprocess.DEVNULL,
    stderr=subprocess.DEVNULL,
    close_fds=True,
    start_new_session=True,
)
deadline = time.monotonic() + 8
while time.monotonic() < deadline:
    if os.path.exists(marker):
        with open(marker, encoding="ascii") as source:
            if source.read().strip():
                os._exit(0)
    if worker.poll() is not None:
        os._exit(3)
    time.sleep(0.01)
os._exit(4)
"""
            helper_environment = dict(os.environ)
            helper_environment["PYTHONPATH"] = project_root
            helper = subprocess.Popen(
                [sys.executable, "-c", helper_code, marker, project_root],
                cwd=project_root,
                env=helper_environment,
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                close_fds=True,
            )
            worker_pid = descendant_pid = None
            try:
                self.assertEqual(helper.wait(timeout=12), 0)
                with open(marker, encoding="ascii") as source:
                    worker_pid, descendant_pid = map(int, source.read().split())

                deadline = time.monotonic() + 4
                while time.monotonic() < deadline:
                    if not self._process_is_running(worker_pid) and not self._process_is_running(descendant_pid):
                        break
                    time.sleep(0.02)
                self.assertFalse(self._process_is_running(worker_pid), "worker survived parent death")
                self.assertFalse(self._process_is_running(descendant_pid), "worker descendant survived parent death")
            finally:
                if worker_pid is not None:
                    try:
                        os.killpg(worker_pid, signal.SIGKILL)
                    except ProcessLookupError:
                        pass
                if helper.poll() is None:
                    helper.kill()
                    helper.wait(timeout=5)

    def test_parent_thread_death_kills_worker_and_descendant_while_parent_process_survives(self):
        project_root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        with tempfile.TemporaryDirectory() as directory:
            marker = os.path.join(directory, "thread-worker-pids.txt")
            helper_code = r"""
import os
import subprocess
import sys
import threading
import time
from orchestrator.worker_parent_death import current_linux_parent_thread_identity

marker = sys.argv[1]
project_root = sys.argv[2]

def spawn_from_thread():
    tid, starttime = current_linux_parent_thread_identity()
    environment = dict(os.environ)
    environment["_FURNITUREPRO_PARENT_PID"] = str(os.getpid())
    environment["_FURNITUREPRO_PARENT_TID"] = str(tid)
    environment["_FURNITUREPRO_PARENT_STARTTIME"] = str(starttime)
    worker_code = r'''
import os
import subprocess
import sys
import time
from orchestrator.worker_parent_death import install_linux_parent_death_signal

install_linux_parent_death_signal(
    os.environ["_FURNITUREPRO_PARENT_PID"],
    os.environ["_FURNITUREPRO_PARENT_TID"],
    os.environ["_FURNITUREPRO_PARENT_STARTTIME"],
)
descendant = subprocess.Popen(
    [sys.executable, "-c", "import time; time.sleep(30)"],
    stdin=subprocess.DEVNULL,
    stdout=subprocess.DEVNULL,
    stderr=subprocess.DEVNULL,
)
with open(sys.argv[1], "w", encoding="ascii") as output:
    output.write(f"{os.getpid()} {descendant.pid}")
    output.flush()
    os.fsync(output.fileno())
while True:
    time.sleep(1)
'''
    worker = subprocess.Popen(
        [sys.executable, "-c", worker_code, marker],
        cwd=project_root,
        env=environment,
        stdin=subprocess.DEVNULL,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        close_fds=True,
        start_new_session=True,
    )
    deadline = time.monotonic() + 8
    while time.monotonic() < deadline:
        if os.path.exists(marker):
            return  # This thread is the worker's parent; its exit must trigger PDEATHSIG.
        if worker.poll() is not None:
            os._exit(3)
        time.sleep(0.01)
    os._exit(4)

thread = threading.Thread(target=spawn_from_thread)
thread.start()
thread.join(timeout=10)
if thread.is_alive() or not os.path.exists(marker):
    os._exit(5)

with open(marker, encoding="ascii") as source:
    worker_pid, descendant_pid = map(int, source.read().split())

deadline = time.monotonic() + 5
while time.monotonic() < deadline:
    def running(pid):
        try:
            with open(f"/proc/{pid}/stat", encoding="ascii") as status:
                state = status.read().rsplit(")", 1)[1].strip().split()[0]
            return state not in {"Z", "X"}
        except FileNotFoundError:
            return False
    if not running(worker_pid) and not running(descendant_pid):
        os._exit(0)
    time.sleep(0.02)
os._exit(6)
"""
            helper_environment = dict(os.environ)
            helper_environment["PYTHONPATH"] = project_root
            helper = subprocess.Popen(
                [sys.executable, "-c", helper_code, marker, project_root],
                cwd=project_root,
                env=helper_environment,
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                close_fds=True,
            )
            try:
                self.assertEqual(
                    helper.wait(timeout=18),
                    0,
                    "worker or descendant survived parent-thread termination",
                )
            finally:
                if helper.poll() is None:
                    helper.kill()
                    helper.wait(timeout=5)

    @staticmethod
    def _process_is_running(pid: int) -> bool:
        try:
            with open(f"/proc/{pid}/stat", encoding="ascii") as status:
                state = status.read().rsplit(")", 1)[1].strip().split()[0]
            return state not in {"Z", "X"}
        except FileNotFoundError:
            return False


if __name__ == "__main__":
    unittest.main()
