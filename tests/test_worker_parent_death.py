"""Real Linux tests for the worker's PR_SET_PDEATHSIG bootstrap guard."""
import os
import signal
import subprocess
import sys
import tempfile
import time
import unittest

from orchestrator.provider_usage import SQLiteProviderUsageLedger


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
                "    install_linux_parent_death_signal(sys.argv[1], sys.argv[2], sys.argv[3])\n"
                "except ParentDeathProtectionError:\n"
                "    sys.exit(2)\n"
                "with open(sys.argv[4], 'w', encoding='ascii') as marker:\n"
                "    marker.write('READY')\n"
                "    marker.flush()\n"
                "    os.fsync(marker.fileno())\n"
                "time.sleep(60)\n"
            )
            helper_code = (
                "import os, subprocess, sys, time\n"
                "root, ready, pid_file, child_code = sys.argv[1:]\n"
                "from orchestrator.worker_parent_death import current_linux_parent_thread_identity\n"
                "parent_tid, parent_starttime = current_linux_parent_thread_identity()\n"
                "env = dict(os.environ)\n"
                "env['PYTHONPATH'] = root\n"
                "child = subprocess.Popen(\n"
                "    (sys.executable, '-c', child_code, str(os.getpid()), str(parent_tid), str(parent_starttime), ready),\n"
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
        except (FileNotFoundError, ProcessLookupError):
            # The process can exit after the /proc path lookup but before open/read.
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

    def test_parent_crash_before_install_is_detected_by_parent_identity_recheck(self):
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


    def test_spawning_thread_exit_before_install_is_detected_while_process_lives(self):
        project_root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        with tempfile.TemporaryDirectory() as directory:
            ready = os.path.join(directory, "thread-ready")
            pid_file = os.path.join(directory, "thread-child.pid")
            child_code = (
                "import os, sys, time\n"
                "from orchestrator.worker_parent_death import install_linux_parent_death_signal, ParentDeathProtectionError\n"
                "time.sleep(0.5)\n"
                "try:\n"
                "    install_linux_parent_death_signal(sys.argv[1], sys.argv[2], sys.argv[3])\n"
                "except ParentDeathProtectionError:\n"
                "    sys.exit(2)\n"
                "with open(sys.argv[4], 'w', encoding='ascii') as marker: marker.write('READY')\n"
                "time.sleep(60)\n"
            )
            helper_code = (
                "import os, signal, subprocess, sys, threading\n"
                "from orchestrator.worker_parent_death import current_linux_parent_thread_identity\n"
                "root, ready, pid_file, child_code = sys.argv[1:]\n"
                "env = dict(os.environ); env['PYTHONPATH'] = root\n"
                "holder = {}\n"
                "def launch():\n"
                "    tid, start = current_linux_parent_thread_identity()\n"
                "    child = subprocess.Popen((sys.executable, '-c', child_code, str(os.getpid()), str(tid), str(start), ready), cwd=root, env=env, close_fds=True, start_new_session=True)\n"
                "    holder['child'] = child\n"
                "    with open(pid_file, 'w', encoding='ascii') as marker: marker.write(str(child.pid))\n"
                "thread = threading.Thread(target=launch)\n"
                "thread.start(); thread.join()\n"
                "try: code = holder['child'].wait(timeout=5.0)\n"
                "except subprocess.TimeoutExpired:\n"
                "    os.killpg(holder['child'].pid, signal.SIGKILL)\n"
                "    holder['child'].wait()\n"
                "    os._exit(93)\n"
                "if code != 2: os._exit(94)\n"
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
            try:
                self.assertEqual(helper.wait(timeout=10.0), 0)
                self.assertFalse(os.path.exists(ready))
            finally:
                if helper.poll() is None:
                    helper.kill()
                    helper.wait(timeout=5.0)

    def test_spawning_thread_exit_after_install_kills_worker_while_process_lives(self):
        project_root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        with tempfile.TemporaryDirectory() as directory:
            ready = os.path.join(directory, "thread-installed")
            child_code = (
                "import os, sys, time\n"
                "from orchestrator.worker_parent_death import install_linux_parent_death_signal\n"
                "install_linux_parent_death_signal(sys.argv[1], sys.argv[2], sys.argv[3])\n"
                "with open(sys.argv[4], 'w', encoding='ascii') as marker: marker.write('READY')\n"
                "time.sleep(60)\n"
            )
            helper_code = (
                "import os, signal, subprocess, sys, threading, time\n"
                "from orchestrator.worker_parent_death import current_linux_parent_thread_identity\n"
                "root, ready, child_code = sys.argv[1:]\n"
                "env = dict(os.environ); env['PYTHONPATH'] = root\n"
                "holder = {}\n"
                "def launch():\n"
                "    tid, start = current_linux_parent_thread_identity()\n"
                "    child = subprocess.Popen((sys.executable, '-c', child_code, str(os.getpid()), str(tid), str(start), ready), cwd=root, env=env, close_fds=True, start_new_session=True)\n"
                "    holder['child'] = child\n"
                "    deadline = time.monotonic() + 5.0\n"
                "    while time.monotonic() < deadline and not os.path.exists(ready): time.sleep(0.01)\n"
                "    if not os.path.exists(ready): os._exit(91)\n"
                "thread = threading.Thread(target=launch)\n"
                "thread.start(); thread.join()\n"
                "try: code = holder['child'].wait(timeout=3.0)\n"
                "except subprocess.TimeoutExpired:\n"
                "    os.killpg(holder['child'].pid, signal.SIGKILL)\n"
                "    holder['child'].wait()\n"
                "    os._exit(93)\n"
                "if code != -signal.SIGKILL: os._exit(94)\n"
                "os._exit(0)\n"
            )
            helper_env = dict(os.environ)
            helper_env["PYTHONPATH"] = project_root
            helper = subprocess.Popen(
                (sys.executable, "-c", helper_code, project_root, ready, child_code),
                cwd=project_root,
                env=helper_env,
                close_fds=True,
            )
            try:
                self.assertEqual(helper.wait(timeout=10.0), 0)
                self.assertTrue(os.path.exists(ready))
            finally:
                if helper.poll() is None:
                    helper.kill()
                    helper.wait(timeout=5.0)

    def test_parent_crash_after_durable_provider_start_keeps_attempt_ambiguous(self):
        project_root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        with tempfile.TemporaryDirectory() as directory:
            provider_db = os.path.join(directory, "provider.sqlite")
            ready = os.path.join(directory, "provider-started")
            pid_file = os.path.join(directory, "worker.pid")
            task_id = "parent-crash-provider-task"
            phase = "PLAN"
            with SQLiteProviderUsageLedger(provider_db):
                pass

            child_code = (
                "import os, sys, time\n"
                "from orchestrator.worker_parent_death import install_linux_parent_death_signal\n"
                "install_linux_parent_death_signal(sys.argv[1], sys.argv[2], sys.argv[3])\n"
                "from orchestrator.provider_usage import SQLiteProviderUsageLedger\n"
                "ledger = SQLiteProviderUsageLedger(sys.argv[5])\n"
                "ledger.begin_request(provider_id='offline', model_id='fixture', role='TECHNICAL_LEAD', task_id=sys.argv[6], phase=sys.argv[7])\n"
                "ledger.close()\n"
                "with open(sys.argv[4], 'w', encoding='ascii') as marker:\n"
                "    marker.write('STARTED')\n"
                "    marker.flush()\n"
                "    os.fsync(marker.fileno())\n"
                "time.sleep(60)\n"
            )
            helper_code = (
                "import os, subprocess, sys, time\n"
                "root, ready, pid_file, child_code, provider_db, task_id, phase = sys.argv[1:]\n"
                "from orchestrator.worker_parent_death import current_linux_parent_thread_identity\n"
                "parent_tid, parent_starttime = current_linux_parent_thread_identity()\n"
                "env = dict(os.environ); env['PYTHONPATH'] = root\n"
                "child = subprocess.Popen((sys.executable, '-c', child_code, str(os.getpid()), str(parent_tid), str(parent_starttime), ready, provider_db, task_id, phase), cwd=root, env=env, close_fds=True, start_new_session=True)\n"
                "with open(pid_file, 'w', encoding='ascii') as marker:\n"
                "    marker.write(str(child.pid)); marker.flush(); os.fsync(marker.fileno())\n"
                "deadline = time.monotonic() + 8.0\n"
                "while time.monotonic() < deadline and not os.path.exists(ready): time.sleep(0.01)\n"
                "if not os.path.exists(ready): os._exit(92)\n"
                "os._exit(0)\n"
            )
            helper_env = dict(os.environ)
            helper_env["PYTHONPATH"] = project_root
            helper = subprocess.Popen(
                (sys.executable, "-c", helper_code, project_root, ready, pid_file,
                 child_code, provider_db, task_id, phase),
                cwd=project_root,
                env=helper_env,
                close_fds=True,
            )
            worker_pid = None
            try:
                deadline = time.monotonic() + 10.0
                while time.monotonic() < deadline:
                    if os.path.exists(pid_file):
                        with open(pid_file, encoding="ascii") as marker:
                            value = marker.read().strip()
                        if value:
                            worker_pid = int(value)
                            break
                    if helper.poll() is not None:
                        break
                    time.sleep(0.01)
                self.assertIsNotNone(worker_pid, "parent-crash helper did not publish Worker PID")
                self.assertEqual(helper.wait(timeout=10.0), 0)

                deadline = time.monotonic() + 3.0
                while time.monotonic() < deadline:
                    state = self._process_state(worker_pid)
                    if state is None or state in {"Z", "X"}:
                        break
                    time.sleep(0.02)
                else:
                    self.fail("Worker survived abrupt supervisor exit after provider start.")

                with SQLiteProviderUsageLedger(provider_db) as ledger:
                    unresolved = ledger.unresolved_requests()
                    self.assertEqual(len(unresolved), 1)
                    self.assertEqual(unresolved[0]["task_id"], task_id)
                    self.assertIsNone(unresolved[0]["terminal_event_type"])
                    events = ledger.list_request_events(task_id=task_id, phase=phase)
                    self.assertEqual([event["event_type"] for event in events], ["started"])
            finally:
                if helper.poll() is None:
                    helper.kill()
                    helper.wait(timeout=5.0)
                if worker_pid is not None:
                    try:
                        os.killpg(worker_pid, signal.SIGKILL)
                    except ProcessLookupError:
                        pass


    def test_worker_parent_death_signal_kills_worker_and_grandchild(self):
        project_root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        with tempfile.TemporaryDirectory() as directory:
            marker_path = os.path.join(directory, "worker-and-grandchild.pid")
            worker_code = (
                "import os, subprocess, sys, time\n"
                "from orchestrator.worker_parent_death import install_linux_parent_death_signal\n"
                "install_linux_parent_death_signal(sys.argv[1], sys.argv[2], sys.argv[3])\n"
                "grandchild = subprocess.Popen((sys.executable, '-c', 'import time; time.sleep(60)'))\n"
                "with open(sys.argv[4], 'w', encoding='ascii') as marker:\n"
                "    marker.write(f'{os.getpid()} {grandchild.pid}')\n"
                "    marker.flush()\n"
                "    os.fsync(marker.fileno())\n"
                "time.sleep(60)\n"
            )
            helper_code = (
                "import os, subprocess, sys, time\n"
                "from orchestrator.worker_parent_death import current_linux_parent_thread_identity\n"
                "root, marker_path, worker_code = sys.argv[1:]\n"
                "tid, start = current_linux_parent_thread_identity()\n"
                "env = dict(os.environ); env['PYTHONPATH'] = root\n"
                "worker = subprocess.Popen((sys.executable, '-c', worker_code, str(os.getpid()), str(tid), str(start), marker_path), cwd=root, env=env, close_fds=True, start_new_session=True)\n"
                "deadline = time.monotonic() + 8.0\n"
                "while time.monotonic() < deadline and not os.path.exists(marker_path): time.sleep(0.01)\n"
                "if not os.path.exists(marker_path): os._exit(92)\n"
                "os._exit(0)\n"
            )
            helper_env = dict(os.environ)
            helper_env["PYTHONPATH"] = project_root
            helper = subprocess.Popen(
                (sys.executable, "-c", helper_code, project_root, marker_path, worker_code),
                cwd=project_root,
                env=helper_env,
                close_fds=True,
            )
            worker_pid = None
            grandchild_pid = None
            try:
                self.assertEqual(helper.wait(timeout=10.0), 0)
                with open(marker_path, encoding="ascii") as marker:
                    worker_pid, grandchild_pid = map(int, marker.read().split())
                for pid, label in ((worker_pid, "Worker"), (grandchild_pid, "Worker grandchild")):
                    deadline = time.monotonic() + 3.0
                    while time.monotonic() < deadline:
                        state = self._process_state(pid)
                        if state is None or state in {"Z", "X"}:
                            break
                        time.sleep(0.02)
                    else:
                        self.fail(f"{label} survived parent death.")
            finally:
                if helper.poll() is None:
                    helper.kill()
                    helper.wait(timeout=5.0)
                if worker_pid is not None:
                    try:
                        os.killpg(worker_pid, signal.SIGKILL)
                    except ProcessLookupError:
                        pass


    def test_worker_parent_death_does_not_contain_descendant_that_calls_setsid(self):
        """Pin the documented boundary: a new session escapes the worker PGID."""
        project_root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        with tempfile.TemporaryDirectory() as directory:
            marker_path = os.path.join(directory, "escaped-grandchild.pid")
            worker_code = (
                "import os, subprocess, sys, time\n"
                "from orchestrator.worker_parent_death import install_linux_parent_death_signal\n"
                "install_linux_parent_death_signal(sys.argv[1], sys.argv[2], sys.argv[3])\n"
                "grandchild = subprocess.Popen((sys.executable, '-c', 'import time; time.sleep(60)'), start_new_session=True)\n"
                "with open(sys.argv[4], 'w', encoding='ascii') as marker:\n"
                "    marker.write(str(os.getpid()) + ' ' + str(grandchild.pid)); marker.flush(); os.fsync(marker.fileno())\n"
                "time.sleep(60)\n"
            )
            helper_code = (
                "import os, subprocess, sys, time\n"
                "from orchestrator.worker_parent_death import current_linux_parent_thread_identity\n"
                "root, marker_path, worker_code = sys.argv[1:]\n"
                "tid, start = current_linux_parent_thread_identity()\n"
                "env = dict(os.environ); env['PYTHONPATH'] = root\n"
                "worker = subprocess.Popen((sys.executable, '-c', worker_code, str(os.getpid()), str(tid), str(start), marker_path), cwd=root, env=env, close_fds=True, start_new_session=True)\n"
                "deadline = time.monotonic() + 8.0\n"
                "while time.monotonic() < deadline and not os.path.exists(marker_path): time.sleep(0.01)\n"
                "if not os.path.exists(marker_path): os._exit(92)\n"
                "os._exit(0)\n"
            )
            helper_env = dict(os.environ)
            helper_env["PYTHONPATH"] = project_root
            helper = subprocess.Popen(
                (sys.executable, "-c", helper_code, project_root, marker_path, worker_code),
                cwd=project_root, env=helper_env, close_fds=True,
            )
            worker_pid = escaped_pid = None
            try:
                self.assertEqual(helper.wait(timeout=10.0), 0)
                with open(marker_path, encoding="ascii") as marker:
                    worker_pid, escaped_pid = map(int, marker.read().split())
                # PDEATHSIG must kill the Worker; its new-session descendant
                # remains alive because it no longer belongs to the Worker PGID.
                deadline = time.monotonic() + 3.0
                while time.monotonic() < deadline:
                    state = self._process_state(worker_pid)
                    if state is None or state in {"Z", "X"}:
                        break
                    time.sleep(0.02)
                else:
                    self.fail("Worker survived parent death despite its PDEATHSIG guard.")
                deadline = time.monotonic() + 3.0
                while time.monotonic() < deadline:
                    state = self._process_state(escaped_pid)
                    if state is not None and state not in {"Z", "X"}:
                        break
                    time.sleep(0.02)
                else:
                    self.fail("Expected escaped descendant to remain alive, documenting the containment boundary.")
            finally:
                if helper.poll() is None:
                    helper.kill()
                    helper.wait(timeout=5.0)
                if escaped_pid is not None:
                    try:
                        os.kill(escaped_pid, signal.SIGKILL)
                    except ProcessLookupError:
                        pass


    def test_worker_parent_death_does_not_contain_descendant_that_calls_setpgid(self):
        """Pin the documented boundary: a descendant can escape by changing its process group."""
        project_root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        with tempfile.TemporaryDirectory() as directory:
            marker_path = os.path.join(directory, "escaped-grandchild.pid")
            worker_code = (
                "import os, subprocess, sys, time\n"
                "from orchestrator.worker_parent_death import install_linux_parent_death_signal\n"
                "install_linux_parent_death_signal(sys.argv[1], sys.argv[2], sys.argv[3])\n"
                "grandchild = subprocess.Popen((sys.executable, '-c', 'import os, time; os.setpgid(0, 0); time.sleep(60)'))\n"
                "with open(sys.argv[4], 'w', encoding='ascii') as marker:\n"
                "    marker.write(str(os.getpid()) + ' ' + str(grandchild.pid)); marker.flush(); os.fsync(marker.fileno())\n"
                "time.sleep(60)\n"
            )
            helper_code = (
                "import os, subprocess, sys, time\n"
                "from orchestrator.worker_parent_death import current_linux_parent_thread_identity\n"
                "root, marker_path, worker_code = sys.argv[1:]\n"
                "tid, start = current_linux_parent_thread_identity()\n"
                "env = dict(os.environ); env['PYTHONPATH'] = root\n"
                "worker = subprocess.Popen((sys.executable, '-c', worker_code, str(os.getpid()), str(tid), str(start), marker_path), cwd=root, env=env, close_fds=True, start_new_session=True)\n"
                "deadline = time.monotonic() + 8.0\n"
                "while time.monotonic() < deadline and not os.path.exists(marker_path): time.sleep(0.01)\n"
                "if not os.path.exists(marker_path): os._exit(92)\n"
                "os._exit(0)\n"
            )
            helper_env = dict(os.environ)
            helper_env["PYTHONPATH"] = project_root
            helper = subprocess.Popen(
                (sys.executable, "-c", helper_code, project_root, marker_path, worker_code),
                cwd=project_root, env=helper_env, close_fds=True,
            )
            worker_pid = escaped_pid = None
            try:
                self.assertEqual(helper.wait(timeout=10.0), 0)
                with open(marker_path, encoding="ascii") as marker:
                    worker_pid, escaped_pid = map(int, marker.read().split())
                # PDEATHSIG must kill the Worker; its independently re-grouped descendant
                # remains alive because it no longer belongs to the Worker PGID.
                deadline = time.monotonic() + 3.0
                while time.monotonic() < deadline:
                    state = self._process_state(worker_pid)
                    if state is None or state in {"Z", "X"}:
                        break
                    time.sleep(0.02)
                else:
                    self.fail("Worker survived parent death despite its PDEATHSIG guard.")
                deadline = time.monotonic() + 3.0
                while time.monotonic() < deadline:
                    state = self._process_state(escaped_pid)
                    if state is not None and state not in {"Z", "X"}:
                        break
                    time.sleep(0.02)
                else:
                    self.fail("Expected re-grouped descendant to remain alive, documenting the containment boundary.")
            finally:
                if helper.poll() is None:
                    helper.kill()
                    helper.wait(timeout=5.0)
                if escaped_pid is not None:
                    try:
                        os.kill(escaped_pid, signal.SIGKILL)
                    except ProcessLookupError:
                        pass


if __name__ == "__main__":
    unittest.main()
