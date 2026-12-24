"""Real Linux tests for the worker's PR_SET_PDEATHSIG bootstrap guard."""
import os
import signal
import subprocess
import sys
import tempfile
import time
import unittest


@unittest.skipUnless(sys.platform.startswith("linux"), "Linux PR_SET_PDEATHSIG only")
class LinuxParentDeathProtectionTests(unittest.TestCase):
    def _run_crash_helper(self, *, delay_before_install: float) -> tuple[int, bool]:
        project_root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        with tempfile.TemporaryDirectory() as directory:
            ready = os.path.join(directory, "ready")
            pid_file = os.path.join(directory, "child.pid")
            child_code = (
                "import os, sys, time\n"
                "from orchestrator.worker_parent_death import install_linux_parent_death_signal, ParentDeathProtectionError\n"
                f"time.sleep({delay_before_install!r})\n"
                "try:\n"
                "    install_linux_parent_death_signal(sys.argv[1])\n"
                "except ParentDeathProtectionError:\n"
                "    sys.exit(2)\n"
                "with open(sys.argv[2], 'w', encoding='ascii') as marker:\n"
                "    marker.write('READY')\n"
                "    marker.flush()\n"
                "    os.fsync(marker.fileno())\n"
                "time.sleep(60)\n"
            )
            helper_code = (
                "import os, subprocess, sys, time\n"
                "root, ready, pid_file, child_code = sys.argv[1:]\n"
                "env = dict(os.environ)\n"
                "env['PYTHONPATH'] = root\n"
                "child = subprocess.Popen(\n"
                "    (sys.executable, '-c', child_code, str(os.getpid()), ready),\n"
                "    cwd=root, env=env, close_fds=True, start_new_session=True\n"
                ")\n"
                "with open(pid_file, 'w', encoding='ascii') as marker:\n"
                "    marker.write(str(child.pid))\n"
                "    marker.flush()\n"
                "    os.fsync(marker.fileno())\n"
                "if " + repr(delay_before_install) + " == 0.0:\n"
                "    deadline = time.monotonic() + 5.0\n"
                "    while time.monotonic() < deadline and not os.path.exists(ready):\n"
                "        time.sleep(0.01)\n"
                "    if not os.path.exists(ready):\n"
                "        os._exit(91)\n"
                "os._exit(0)\n"
            )
            helper_env = dict(os.environ)
            helper_env["PYTHONPATH"] = project_root
            helper = subprocess.Popen(
                (sys.executable, "-c", helper_code, project_root, ready, pid_file, child_code),
                cwd=project_root,
                env=helper_env,
                close_fds=True,
            )
            child_pid = None
            try:
                deadline = time.monotonic() + 8.0
                while time.monotonic() < deadline:
                    if os.path.exists(pid_file):
                        with open(pid_file, encoding="ascii") as marker:
                            value = marker.read().strip()
                        if value:
                            child_pid = int(value)
                            break
                    if helper.poll() is not None:
                        break
                    time.sleep(0.01)
                self.assertIsNotNone(child_pid, "crash helper did not publish child PID")
                self.assertEqual(helper.wait(timeout=5.0), 0)
                ready_seen = os.path.exists(ready)
                return child_pid, ready_seen
            finally:
                if helper.poll() is None:
                    helper.kill()
                    helper.wait(timeout=5.0)

    @staticmethod
    def _process_state(pid: int) -> str | None:
        try:
            with open(f"/proc/{pid}/stat", encoding="ascii") as status:
                raw = status.read()
        except FileNotFoundError:
            return None
        return raw.rsplit(")", 1)[1].strip().split()[0]

    def test_parent_crash_after_install_kills_worker(self):
        child_pid, ready_seen = self._run_crash_helper(delay_before_install=0.0)
        try:
            self.assertTrue(ready_seen, "child did not confirm protection before parent exit")
            deadline = time.monotonic() + 3.0
            while time.monotonic() < deadline:
                state = self._process_state(child_pid)
                if state is None or state in {"Z", "X"}:
                    return
                time.sleep(0.02)
            self.fail("Worker remained alive after its parent process exited.")
        finally:
            try:
                os.killpg(child_pid, signal.SIGKILL)
            except ProcessLookupError:
                pass

    def test_parent_crash_before_install_is_detected_by_ppid_recheck(self):
        child_pid, ready_seen = self._run_crash_helper(delay_before_install=1.0)
        try:
            self.assertFalse(ready_seen, "child installed protection after its parent was gone")
            deadline = time.monotonic() + 3.0
            while time.monotonic() < deadline:
                state = self._process_state(child_pid)
                if state is None or state in {"Z", "X"}:
                    return
                time.sleep(0.02)
            self.fail("Late-starting worker did not fail closed after parent exit.")
        finally:
            try:
                os.killpg(child_pid, signal.SIGKILL)
            except ProcessLookupError:
                pass


if __name__ == "__main__":
    unittest.main()
