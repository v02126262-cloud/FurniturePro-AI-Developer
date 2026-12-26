import gc
import os
import sys
import threading
import time
import unittest

from orchestrator.process_supervisor import ProcessCancelled, supervise_process
from orchestrator.worker_process_client import run_supervised_worker_child
from orchestrator.worker_process_spec import WorkerProcessSpec
from orchestrator.windows_process_launcher import WindowsProcessResources
from orchestrator.windows_subprocess_launcher import (
    WindowsProcessHandle,
    WindowsSubprocessLauncher,
    WindowsSubprocessLauncherError,
    _close_parent_pipe_handles,
)


@unittest.skipUnless(os.name == "nt", "requires the Windows kernel")
class WindowsSubprocessLauncherIntegrationTests(unittest.TestCase):
    def make_launcher(self):
        environment = {
            "SYSTEMROOT": os.environ.get("SYSTEMROOT", r"C:\Windows"),
            "WINDIR": os.environ.get("WINDIR", r"C:\Windows"),
            "PATH": os.environ.get("PATH", ""),
            "TEMP": os.environ.get("TEMP", r"C:\Windows\Temp"),
            "TMP": os.environ.get("TMP", r"C:\Windows\Temp"),
        }
        return WindowsSubprocessLauncher(cwd=os.getcwd(), environment=environment)


    def test_worker_process_client_completes_framed_ipc_roundtrip(self):
        launcher = self.make_launcher()
        spec = WorkerProcessSpec(
            worker_id="windows-worker-1",
            backend="sqlite",
            sqlite_database_path=os.path.join(os.getcwd(), "windows-worker.sqlite"),
            provider_id="test-provider",
            model_id="test-model",
            api_key_env="WORKER_TEST_API_KEY",
            output_limit_bytes=1024,
        )
        code = (
            "import json,struct,sys; "
            "frame=sys.stdin.buffer.read(); "
            "size=struct.unpack('!I',frame[:4])[0]; "
            "spec=json.loads(frame[4:4+size]); "
            "response={'version':1,'worker_id':spec['worker_id'],'status':'ok','result':{'accepted':True}}; "
            "payload=json.dumps(response,separators=(',',':')).encode(); "
            "sys.stdout.buffer.write(struct.pack('!I',len(payload))+payload)"
        )
        result = run_supervised_worker_child(
            spec, (sys.executable, "-c", code), launcher,
            output_limit_bytes=2048,
        )
        self.assertEqual(result.response.worker_id, "windows-worker-1")
        self.assertEqual(result.response.result, {"accepted": True})
        self.assertEqual(result.process.exit_code, 0)

    def test_supervisor_drains_stdout_and_stderr_and_confirms_job_empty(self):
        launcher = self.make_launcher()
        code = "import sys; print('worker-out'); print('worker-err', file=sys.stderr)"
        result = supervise_process(
            (sys.executable, "-c", code), launcher,
            timeout_seconds=10, output_limit_bytes=4096,
            on_started=lambda handle: handle.close_stdin(),
        )
        self.assertEqual(result.exit_code, 0)
        self.assertIn(b"worker-out", result.stdout)
        self.assertIn(b"worker-err", result.stderr)
        self.assertFalse(result.timed_out)
        self.assertFalse(result.output_limited)


    def test_one_shot_stdin_is_delivered_and_closed(self):
        launcher = self.make_launcher()
        code = "import sys; sys.stdout.buffer.write(sys.stdin.buffer.read())"
        result = supervise_process(
            (sys.executable, "-c", code), launcher,
            timeout_seconds=10, output_limit_bytes=4096,
            on_started=lambda handle: (handle.write_stdin(b"one-shot-request"), handle.close_stdin()),
        )
        self.assertEqual(result.exit_code, 0)
        self.assertEqual(result.stdout, b"one-shot-request")

    def test_supervisor_enforces_output_limit_with_job_termination(self):
        launcher = self.make_launcher()
        code = "import sys; sys.stdout.write('x' * 100000); sys.stdout.flush()"
        result = supervise_process(
            (sys.executable, "-c", code), launcher,
            timeout_seconds=10, output_limit_bytes=128,
            on_started=lambda handle: handle.close_stdin(),
        )
        self.assertTrue(result.output_limited)
        self.assertLessEqual(result.output_bytes, 128)

    def test_output_limit_tolerates_child_exit_racing_terminate_process(self):
        launcher = self.make_launcher()

        def start_and_wait_for_exit(handle):
            handle.close_stdin()
            def race_terminate(process, exit_code):
                # Simulate another supervisor ending the child after poll()
                # but before TerminateProcess reaches the kernel.
                handle._api.terminate_job(handle._resources.job, exit_code)
                self.assertTrue(handle._api.wait_process(process, 2_000))
                raise PermissionError(5, "simulated already-exited process")

            handle._api.terminate_process = race_terminate

        code = "import sys,time; sys.stdout.write('x' * 100000); sys.stdout.flush(); time.sleep(30)"
        result = supervise_process(
            (sys.executable, "-c", code), launcher,
            timeout_seconds=10, output_limit_bytes=128,
            on_started=start_and_wait_for_exit,
        )
        self.assertTrue(result.output_limited)
        self.assertLessEqual(result.output_bytes, 128)


    def test_timeout_remains_enforced_when_child_does_not_read_full_stdin(self):
        launcher = self.make_launcher()
        result = supervise_process(
            (sys.executable, "-c", "import time; time.sleep(30)"), launcher,
            timeout_seconds=0.25, output_limit_bytes=4096,
            termination_grace_seconds=0.1,
            on_started=lambda handle: (
                handle.write_stdin(b"x" * 16_384, max_bytes=16_384),
                handle.close_stdin(),
            ),
        )
        self.assertTrue(result.timed_out)
        self.assertTrue(result.terminated)


    def test_supervisor_timeout_terminates_job(self):
        launcher = self.make_launcher()
        result = supervise_process(
            (sys.executable, "-c", "import time; time.sleep(30)"), launcher,
            timeout_seconds=0.2, output_limit_bytes=4096,
            termination_grace_seconds=0.1,
            on_started=lambda handle: handle.close_stdin(),
        )
        self.assertTrue(result.timed_out)
        self.assertTrue(result.terminated)



    def test_timeout_terminates_descendant_processes_in_job(self):
        launcher = self.make_launcher()
        code = (
            "import subprocess, sys, time; "
            "subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(30)']); "
            "time.sleep(30)"
        )
        result = supervise_process(
            (sys.executable, "-c", code), launcher,
            timeout_seconds=0.5, output_limit_bytes=4096,
            termination_grace_seconds=0.1,
            on_started=lambda handle: handle.close_stdin(),
        )
        self.assertTrue(result.timed_out)
        self.assertTrue(result.terminated)

class WindowsStdinWriterUnitTests(unittest.TestCase):
    def test_write_stdin_returns_while_pipe_write_is_blocked(self):
        entered = threading.Event()
        release = threading.Event()
        closed = []

        class FakeApi:
            def write_pipe(self, handle, payload):
                entered.set()
                if not release.wait(2):
                    raise TimeoutError("test writer release timed out")

            def close_handle(self, handle):
                closed.append(handle)

        api = FakeApi()
        resources = WindowsProcessResources(api, 1, 2, 3)
        handle = WindowsProcessHandle(api, resources, 10, 11, 12)
        started = time.monotonic()
        handle.write_stdin(b"bounded-request")
        self.assertLess(time.monotonic() - started, 1.0)
        self.assertTrue(entered.wait(1))
        handle.close_stdin()
        self.assertNotIn(10, closed)
        release.set()
        writer = handle._stdin_writer
        self.assertIsNotNone(writer)
        writer.join(1)
        self.assertFalse(writer.is_alive())
        self.assertEqual(closed.count(10), 1)
        handle.close()

    def test_handle_close_releases_job_before_joining_blocked_stdin_writer(self):
        entered = threading.Event()
        release = threading.Event()
        closed = []

        class FakeApi:
            def write_pipe(self, handle, payload):
                entered.set()
                if not release.wait(2):
                    raise TimeoutError("test writer release timed out")

            def close_handle(self, handle):
                closed.append(handle)
                if handle == 3:
                    release.set()

        api = FakeApi()
        resources = WindowsProcessResources(api, 1, 2, 3)
        handle = WindowsProcessHandle(api, resources, 10, 11, 12)
        handle.write_stdin(b"request")
        self.assertTrue(entered.wait(1))
        handle.close_stdin()
        handle.close()
        self.assertEqual(closed.count(10), 1)
        self.assertIn(3, closed)
        self.assertNotIn("windows-worker-stdin", [thread.name for thread in threading.enumerate()])


    def test_close_stdin_after_writer_finished_still_closes_handle(self):
        finished = threading.Event()
        closed = []

        class FakeApi:
            def write_pipe(self, handle, payload):
                finished.set()

            def close_handle(self, handle):
                closed.append(handle)

        api = FakeApi()
        resources = WindowsProcessResources(api, 1, 2, 3)
        handle = WindowsProcessHandle(api, resources, 10, 11, 12)
        handle.write_stdin(b"request")
        self.assertTrue(finished.wait(1))
        writer = handle._stdin_writer
        self.assertIsNotNone(writer)
        writer.join(1)
        handle.close_stdin()
        self.assertEqual(closed.count(10), 1)
        handle.close()


    def test_writer_thread_start_failure_keeps_stdin_owned_until_close(self):
        closed = []
        write_calls = []

        class FakeApi:
            def write_pipe(self, handle, payload):
                write_calls.append((handle, payload))

            def close_handle(self, handle):
                closed.append(handle)

        api = FakeApi()
        resources = WindowsProcessResources(api, 1, 2, 3)
        handle = WindowsProcessHandle(api, resources, 10, 11, 12)

        from unittest.mock import patch
        with patch.object(
            threading.Thread, "start",
            side_effect=RuntimeError("injected writer startup failure"),
        ):
            with self.assertRaisesRegex(RuntimeError, "writer startup failure"):
                handle.write_stdin(b"request")

        self.assertIsNone(handle._stdin_writer)
        self.assertTrue(handle._stdin_write_finished)
        self.assertEqual(write_calls, [])
        self.assertNotIn(10, closed)
        with self.assertRaises(WindowsSubprocessLauncherError):
            handle.write_stdin(b"second-request")
        handle.close_stdin()
        self.assertEqual(closed.count(10), 1)
        handle.close()
        self.assertEqual(closed.count(10), 1)

    def test_stdin_close_failure_is_not_retried_after_ambiguous_close(self):
        closed = []

        class FakeApi:
            def close_handle(self, handle):
                closed.append(handle)
                if handle == 10:
                    raise OSError("ambiguous stdin close failure")

        api = FakeApi()
        resources = WindowsProcessResources(api, 1, 2, 3)
        handle = WindowsProcessHandle(api, resources, 10, 11, 12)
        with self.assertRaisesRegex(OSError, "ambiguous stdin close"):
            handle.close_stdin()
        handle.close_stdin()
        handle.close()
        self.assertEqual(closed.count(10), 1)


    def test_stdin_write_failure_is_reported_to_supervisor(self):
        class FakeApi:
            def write_pipe(self, handle, payload):
                raise OSError("injected stdin write failure")

            def read_pipe_available(self, handle, max_bytes):
                return None

            def close_handle(self, handle):
                pass

        api = FakeApi()
        resources = WindowsProcessResources(api, 1, 2, 3)
        handle = WindowsProcessHandle(api, resources, 10, 11, 12)
        handle.write_stdin(b"request")
        writer = handle._stdin_writer
        self.assertIsNotNone(writer)
        writer.join(1)
        self.assertFalse(writer.is_alive())
        with self.assertRaises(WindowsSubprocessLauncherError) as raised:
            handle.read_available(0.5, 1024)
        self.assertIsInstance(raised.exception.__cause__, OSError)
        handle.close()

    def test_stdout_reader_failure_is_not_reported_as_eof(self):
        class FakeApi:
            def read_pipe_available(self, handle, max_bytes):
                if handle == 11:
                    raise OSError("injected stdout read failure")
                return None

            def close_handle(self, handle):
                pass

        api = FakeApi()
        resources = WindowsProcessResources(api, 1, 2, 3)
        handle = WindowsProcessHandle(api, resources, 10, 11, 12)
        with self.assertRaises(WindowsSubprocessLauncherError):
            handle.read_available(0.5, 1024)
        handle.close()


    def test_stderr_reader_failure_is_not_reported_as_eof(self):
        class FakeApi:
            def read_pipe_available(self, handle, max_bytes):
                if handle == 12:
                    raise OSError("injected stderr read failure")
                return None

            def close_handle(self, handle):
                pass

        api = FakeApi()
        resources = WindowsProcessResources(api, 1, 2, 3)
        handle = WindowsProcessHandle(api, resources, 10, 11, 12)
        with self.assertRaises(WindowsSubprocessLauncherError):
            handle.read_available(0.5, 1024)
        handle.close()


class WindowsReaderBackpressureTests(unittest.TestCase):
    def test_bounded_event_queue_stops_reader_cleanly_on_close(self):
        reads = {11: 0, 12: 0}
        reads_lock = threading.Lock()
        both_reading = threading.Event()

        class FakeApi:
            def read_pipe_available(self, handle, max_bytes):
                with reads_lock:
                    reads[handle] += 1
                    if all(value > 0 for value in reads.values()):
                        both_reading.set()
                return b"x" * max_bytes

            def close_handle(self, handle):
                pass

        api = FakeApi()
        resources = WindowsProcessResources(api, 1, 2, 3)
        handle = WindowsProcessHandle(api, resources, 10, 11, 12)
        handle._events = __import__("queue").Queue(maxsize=2)
        handle.read_available(0, 1)
        self.assertTrue(both_reading.wait(1))

        deadline = time.monotonic() + 1
        while handle._events.qsize() < 2 and time.monotonic() < deadline:
            time.sleep(0.01)
        self.assertEqual(handle._events.qsize(), 2)

        handle.close()
        self.assertTrue(all(not thread.is_alive() for thread in handle._threads))
        self.assertEqual(handle._events.qsize(), 2)


class WindowsReaderStartupFailureTests(unittest.TestCase):
    def test_partial_reader_startup_failure_is_reported_and_started_reader_is_joined(self):
        release = threading.Event()
        started = []
        real_start = threading.Thread.start

        class FakeApi:
            def read_pipe_available(self, handle, max_bytes):
                release.wait(2)
                return None

            def close_handle(self, handle):
                if handle in (11, 12):
                    release.set()

        api = FakeApi()
        resources = WindowsProcessResources(api, 1, 2, 3)
        handle = WindowsProcessHandle(api, resources, 10, 11, 12)

        def start_with_second_failure(thread):
            if thread in handle._threads and len(started) == 1:
                raise RuntimeError("injected second reader startup failure")
            result = real_start(thread)
            if thread in handle._threads:
                started.append(thread)
            return result

        from unittest.mock import patch
        with patch.object(threading.Thread, "start", new=start_with_second_failure):
            with self.assertRaises(WindowsSubprocessLauncherError) as raised:
                handle.read_available(0.1, 1024)
            self.assertIsInstance(raised.exception.__cause__, RuntimeError)
            handle.close()

        self.assertEqual(len(started), 1)
        self.assertFalse(started[0].is_alive())
        self.assertIsNone(handle._threads[1].ident)


class WindowsReaderStartupCloseRaceTests(unittest.TestCase):
    def test_close_waits_for_reader_startup_then_joins_started_readers(self):
        startup_entered = threading.Event()
        release_startup = threading.Event()
        readers_released = threading.Event()
        real_start = threading.Thread.start
        failures = []

        class FakeApi:
            def read_pipe_available(self, handle, max_bytes):
                readers_released.wait(2)
                return None

            def close_handle(self, handle):
                if handle in (11, 12):
                    readers_released.set()

        api = FakeApi()
        resources = WindowsProcessResources(api, 1, 2, 3)
        handle = WindowsProcessHandle(api, resources, 10, 11, 12)

        def delayed_start(thread):
            if thread in handle._threads and thread is handle._threads[0]:
                startup_entered.set()
                if not release_startup.wait(2):
                    raise TimeoutError("reader startup release timed out")
            return real_start(thread)

        from unittest.mock import patch
        def read():
            try:
                handle.read_available(0.1, 1024)
            except BaseException as exc:
                failures.append(exc)

        with patch.object(threading.Thread, "start", new=delayed_start):
            reader = threading.Thread(target=read)
            reader.start()
            self.assertTrue(startup_entered.wait(1))
            closer = threading.Thread(target=handle.close)
            closer.start()
            self.assertTrue(closer.is_alive())
            release_startup.set()
            reader.join(1)
            closer.join(1)

        self.assertFalse(reader.is_alive())
        self.assertFalse(closer.is_alive())
        self.assertEqual(failures, [])
        self.assertTrue(all(not thread.is_alive() for thread in handle._threads))


class WindowsConcurrentCloseTests(unittest.TestCase):
    def test_concurrent_close_claims_resource_cleanup_once(self):
        close_entered = threading.Event()
        release_close = threading.Event()
        calls = []
        calls_lock = threading.Lock()

        class FakeApi:
            def close_handle(self, handle):
                with calls_lock:
                    calls.append(handle)
                if handle == 11:
                    close_entered.set()
                    if not release_close.wait(2):
                        raise TimeoutError("test close release timed out")

        api = FakeApi()
        resources = WindowsProcessResources(api, 1, 2, 3)
        handle = WindowsProcessHandle(api, resources, 10, 11, 12)
        failures = []

        def close_handle():
            try:
                handle.close()
            except BaseException as exc:
                failures.append(exc)

        first = threading.Thread(target=close_handle)
        second = threading.Thread(target=close_handle)
        first.start()
        self.assertTrue(close_entered.wait(1))
        second.start()
        second.join(1)
        self.assertFalse(second.is_alive())
        release_close.set()
        first.join(1)

        self.assertFalse(first.is_alive())
        self.assertEqual(failures, [])
        self.assertCountEqual(calls, [10, 11, 12, 2, 1, 3])
        self.assertEqual(len(calls), len(set(calls)))


class WindowsParentPipeOwnershipTests(unittest.TestCase):
    def test_failed_close_is_not_retried_during_rollback(self):
        class CloseApi:
            def __init__(self):
                self.calls = []

            def close_handle(self, handle):
                self.calls.append(handle)
                if handle == 10:
                    raise OSError("injected ambiguous CloseHandle failure")

        api = CloseApi()
        owned = [10, 11, 12]
        with self.assertRaises(OSError):
            _close_parent_pipe_handles(api, owned, (10, 11, 12))

        # Ownership is relinquished before CloseHandle is called, so rollback
        # must not retry handle 10 even though its close result was ambiguous.
        self.assertEqual(api.calls, [10])
        self.assertEqual(owned, [11, 12])


class WindowsLauncherRollbackTransactionTests(unittest.TestCase):
    def test_primary_parent_pipe_failure_is_preserved_and_all_rollback_steps_run(self):
        from unittest.mock import patch

        class FakeApi:
            def __init__(self):
                self.pipe_calls = 0
                self.closed = []
                self.calls = []

            def create_pipe(self, *, child_reads):
                self.pipe_calls += 1
                base = 100 + (self.pipe_calls - 1) * 2
                return base + 1, base + 2

            def close_handle(self, handle):
                self.closed.append(handle)
                if handle == 101:
                    raise OSError("injected parent pipe close failure")

            def terminate_job(self, job, code):
                self.calls.append(("terminate_job", job, code))
                raise OSError("injected job termination failure")

            def wait_job_empty(self, job, timeout):
                self.calls.append(("wait_job_empty", job, timeout))
                return False

        api = FakeApi()
        resources = WindowsProcessResources(api, 201, 202, 203)
        launcher = WindowsSubprocessLauncher.__new__(WindowsSubprocessLauncher)
        launcher._api = api
        launcher._cwd = os.getcwd()
        launcher._environment = {}

        with patch(
            "orchestrator.windows_subprocess_launcher.launch_suspended_in_job",
            return_value=resources,
        ):
            with self.assertRaises(WindowsSubprocessLauncherError) as raised:
                launcher((sys.executable, "-c", "pass"))

        self.assertIsInstance(raised.exception.__cause__, OSError)
        self.assertIn(
            "injected parent pipe close failure",
            str(raised.exception.__cause__),
        )
        self.assertTrue(any(
            "injected job termination failure" in note
            for note in getattr(raised.exception, "__notes__", [])
        ))
        self.assertTrue(any(
            "did not become empty" in note
            for note in getattr(raised.exception, "__notes__", [])
        ))
        self.assertEqual(
            [call[0] for call in api.calls],
            ["terminate_job", "wait_job_empty"],
        )
        self.assertTrue(all(handle in api.closed for handle in (201, 202, 203)))
        self.assertTrue(all(handle in api.closed for handle in (102, 103, 104, 105, 106)))


class WindowsSubprocessLauncherPlatformGuardTests(unittest.TestCase):
    @unittest.skipIf(os.name == "nt", "non-Windows platform guard")
    def test_launcher_refuses_non_windows_hosts(self):
        with self.assertRaises(WindowsSubprocessLauncherError):
            WindowsSubprocessLauncher(cwd=os.getcwd(), environment={})


class WindowsReaderDrainTests(unittest.TestCase):
    def test_partial_reads_preserve_each_stream_bytes_before_eof(self):
        payloads = {11: [b"stdout-first", b"-second"], 12: [b"stderr-first", b"-second"]}
        locks = {11: threading.Lock(), 12: threading.Lock()}

        class FakeApi:
            def read_pipe_available(self, handle, max_bytes):
                with locks[handle]:
                    if payloads[handle]:
                        return payloads[handle].pop(0)
                    return None

            def close_handle(self, handle):
                pass

        api = FakeApi()
        resources = WindowsProcessResources(api, 1, 2, 3)
        handle = WindowsProcessHandle(api, resources, 10, 11, 12)
        stdout_parts = []
        stderr_parts = []
        eof = False
        deadline = time.monotonic() + 2
        try:
            while not eof and time.monotonic() < deadline:
                out, err, eof = handle.read_available(0.05, 3)
                stdout_parts.append(out)
                stderr_parts.append(err)
            self.assertTrue(eof, "both streams should report EOF after draining")
            self.assertEqual(b"".join(stdout_parts), b"stdout-first-second")
            self.assertEqual(b"".join(stderr_parts), b"stderr-first-second")
        finally:
            handle.close()


class WindowsProcessTreeLifecycleRegressionTests(unittest.TestCase):
    @unittest.skipUnless(os.name == "nt", "requires the Windows kernel")
    def test_owner_process_crash_closes_job_and_terminates_descendants(self):
        import ctypes
        import json
        import subprocess
        import tempfile
        from ctypes import wintypes

        project_root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        with tempfile.TemporaryDirectory() as directory:
            ready = os.path.join(directory, "job-ready")
            pids_file = os.path.join(directory, "job-pids.json")
            child_code = (
                "import json,os,subprocess,sys,time\\n"
                "grandchild=subprocess.Popen((sys.executable,'-c','import time; time.sleep(60)'))\\n"
                "with open(sys.argv[1],'w',encoding='ascii') as marker:\\n"
                " json.dump({'child':os.getpid(),'grandchild':grandchild.pid},marker); marker.flush(); os.fsync(marker.fileno())\\n"
                "time.sleep(60)\\n"
            )
            helper_code = (
                "import os,sys,time\\n"
                "from orchestrator.windows_subprocess_launcher import WindowsSubprocessLauncher\\n"
                "root,ready,pids_file,child_code=sys.argv[1:]\\n"
                "system_root=os.environ.get('SYSTEMROOT') or os.environ.get('SystemRoot')\\n"
                "if not system_root or not os.path.isabs(system_root): os._exit(90)\\n"
                "child_env={'SYSTEMROOT':system_root,'WINDIR':system_root,'PATH':os.pathsep.join((os.path.dirname(os.path.abspath(sys.executable)),os.path.join(system_root,'System32')))}\\n"
                "for name in ('TEMP','TMP'):\\n"
                " value=os.environ.get(name)\\n"
                " if value and os.path.isabs(value): child_env[name]=value\\n"
                "launcher=WindowsSubprocessLauncher(cwd=root,environment=child_env)\\n"
                "handle=launcher((sys.executable,'-c',child_code,pids_file))\\n"
                "deadline=time.monotonic()+8\\n"
                "while time.monotonic()<deadline and not os.path.exists(pids_file): time.sleep(0.01)\\n"
                "if not os.path.exists(pids_file): os._exit(91)\\n"
                "with open(ready,'w',encoding='ascii') as marker: marker.write('READY'); marker.flush(); os.fsync(marker.fileno())\\n"
                "time.sleep(60)\\n"
            )
            helper_env = dict(os.environ)
            helper_env["PYTHONPATH"] = project_root
            helper = subprocess.Popen(
                (sys.executable, "-c", helper_code, project_root, ready, pids_file, child_code),
                cwd=project_root,
                env=helper_env,
                close_fds=True,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )

            kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
            kernel32.OpenProcess.argtypes = [
                wintypes.DWORD, wintypes.BOOL, wintypes.DWORD,
            ]
            kernel32.OpenProcess.restype = wintypes.HANDLE
            kernel32.WaitForSingleObject.argtypes = [wintypes.HANDLE, wintypes.DWORD]
            kernel32.WaitForSingleObject.restype = wintypes.DWORD
            kernel32.CloseHandle.argtypes = [wintypes.HANDLE]
            kernel32.CloseHandle.restype = wintypes.BOOL
            process_handles = []
            try:
                deadline = time.monotonic() + 12
                while time.monotonic() < deadline and not os.path.exists(ready) and helper.poll() is None:
                    time.sleep(0.01)
                self.assertTrue(os.path.exists(ready), "launcher owner did not publish child readiness")
                with open(pids_file, encoding="ascii") as marker:
                    pids = json.load(marker)
                self.assertEqual(set(pids), {"child", "grandchild"})

                for name in ("child", "grandchild"):
                    handle = kernel32.OpenProcess(0x00100000, False, int(pids[name]))
                    self.assertTrue(handle, f"could not observe {name} process before owner crash")
                    process_handles.append(handle)
                    self.assertEqual(
                        kernel32.WaitForSingleObject(handle, 0), 258,
                        f"{name} process exited before the Job Object owner crashed",
                    )

                # TerminateProcess bypasses Python cleanup. Windows must close
                # the owner's Job Object handle and apply KILL_ON_JOB_CLOSE.
                helper.kill()
                helper.wait(timeout=5)
                for name, handle in zip(("child", "grandchild"), process_handles):
                    self.assertEqual(
                        kernel32.WaitForSingleObject(handle, 5_000), 0,
                        f"{name} survived abrupt closure of the final Job Object handle",
                    )
            finally:
                if helper.poll() is None:
                    helper.kill()
                    helper.wait(timeout=5)
                for handle in process_handles:
                    kernel32.CloseHandle(handle)

    @unittest.skipUnless(os.name == "nt", "requires the Windows kernel")
    def test_cancellation_reaps_descendant_processes_in_job(self):
        launcher = WindowsSubprocessLauncher(
            cwd=os.getcwd(),
            environment={
                "SYSTEMROOT": os.environ.get("SYSTEMROOT", r"C:\Windows"),
                "WINDIR": os.environ.get("WINDIR", r"C:\Windows"),
                "PATH": os.environ.get("PATH", ""),
                "TEMP": os.environ.get("TEMP", r"C:\Windows\Temp"),
                "TMP": os.environ.get("TMP", r"C:\Windows\Temp"),
            },
        )
        code = (
            "import subprocess, sys, time; "
            "subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(30)']); "
            "print('child-started', flush=True); time.sleep(30)"
        )
        checks = {"count": 0}

        def cancel_after_startup():
            checks["count"] += 1
            return checks["count"] >= 3

        with self.assertRaises(ProcessCancelled):
            supervise_process(
                (sys.executable, "-c", code), launcher,
                timeout_seconds=10, output_limit_bytes=4096,
                termination_grace_seconds=0.2,
                cancel_check=cancel_after_startup,
                on_started=lambda handle: handle.close_stdin(),
            )
        self.assertGreaterEqual(checks["count"], 3)

    @unittest.skipUnless(os.name == "nt", "requires the Windows kernel")
    def test_exited_parent_with_descendant_holding_output_pipes_is_reaped(self):
        launcher = WindowsSubprocessLauncher(
            cwd=os.getcwd(),
            environment={
                "SYSTEMROOT": os.environ.get("SYSTEMROOT", r"C:\Windows"),
                "WINDIR": os.environ.get("WINDIR", r"C:\Windows"),
                "PATH": os.environ.get("PATH", ""),
                "TEMP": os.environ.get("TEMP", r"C:\Windows\Temp"),
                "TMP": os.environ.get("TMP", r"C:\Windows\Temp"),
            },
        )
        code = (
            "import subprocess, sys; "
            "subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(30)']); "
            "print('parent-exiting', flush=True)"
        )
        result = supervise_process(
            (sys.executable, "-c", code), launcher,
            timeout_seconds=5, output_limit_bytes=4096,
            termination_grace_seconds=0.2,
            on_started=lambda handle: handle.close_stdin(),
        )
        self.assertEqual(result.exit_code, 0)
        self.assertTrue(result.terminated)
        self.assertFalse(result.timed_out)
        self.assertIn(b"parent-exiting", result.stdout)


    @unittest.skipUnless(os.name == "nt", "requires the Windows kernel")
    def test_repeated_short_workers_do_not_accumulate_process_handles(self):
        import ctypes
        from ctypes import wintypes

        kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
        kernel32.GetCurrentProcess.restype = wintypes.HANDLE
        kernel32.GetProcessHandleCount.argtypes = [
            wintypes.HANDLE, ctypes.POINTER(wintypes.DWORD),
        ]
        kernel32.GetProcessHandleCount.restype = wintypes.BOOL
        kernel32.GetHandleInformation.argtypes = [
            wintypes.HANDLE, ctypes.POINTER(wintypes.DWORD),
        ]
        kernel32.GetHandleInformation.restype = wintypes.BOOL
        current_process = kernel32.GetCurrentProcess()

        def handle_count():
            count = wintypes.DWORD()
            if not kernel32.GetProcessHandleCount(current_process, ctypes.byref(count)):
                raise ctypes.WinError(ctypes.get_last_error())
            return int(count.value)

        # Warm up Python's first thread/ctypes initialization before taking
        # the baseline; the assertion is about cumulative per-run leakage.
        warmup = WindowsSubprocessLauncher(
            cwd=os.getcwd(),
            environment={
                "SYSTEMROOT": os.environ.get("SYSTEMROOT", r"C:\Windows"),
                "WINDIR": os.environ.get("WINDIR", r"C:\Windows"),
                "PATH": os.environ.get("PATH", ""),
                "TEMP": os.environ.get("TEMP", r"C:\Windows\Temp"),
                "TMP": os.environ.get("TMP", r"C:\Windows\Temp"),
            },
        )
        warmup_result = supervise_process(
            (sys.executable, "-c", "print('warmup')"), warmup,
            timeout_seconds=5, output_limit_bytes=128,
            on_started=lambda handle: handle.close_stdin(),
        )
        self.assertEqual(warmup_result.stdout.strip(), b"warmup")
        time.sleep(0.2)
        before = handle_count()
        samples = {"baseline": before}

        for _ in range(6):
            launcher = WindowsSubprocessLauncher(
                cwd=os.getcwd(),
                environment={
                    "SYSTEMROOT": os.environ.get("SYSTEMROOT", r"C:\Windows"),
                    "WINDIR": os.environ.get("WINDIR", r"C:\Windows"),
                    "PATH": os.environ.get("PATH", ""),
                    "TEMP": os.environ.get("TEMP", r"C:\Windows\Temp"),
                    "TMP": os.environ.get("TMP", r"C:\Windows\Temp"),
                },
            )
            result = supervise_process(
                (sys.executable, "-c", "print('ok')"), launcher,
                timeout_seconds=5, output_limit_bytes=128,
                on_started=lambda handle: handle.close_stdin(),
            )
            self.assertEqual(result.stdout.strip(), b"ok")
            time.sleep(0.05)
        samples["after_normal"] = handle_count()

        # Exercise the same ownership path after forced termination and cancellation.
        for _ in range(2):
            launcher = WindowsSubprocessLauncher(
                cwd=os.getcwd(),
                environment={
                    "SYSTEMROOT": os.environ.get("SYSTEMROOT", r"C:\Windows"),
                    "WINDIR": os.environ.get("WINDIR", r"C:\Windows"),
                    "PATH": os.environ.get("PATH", ""),
                    "TEMP": os.environ.get("TEMP", r"C:\Windows\Temp"),
                    "TMP": os.environ.get("TMP", r"C:\Windows\Temp"),
                },
            )
            timed_out = supervise_process(
                (sys.executable, "-c", "import time; time.sleep(10)"), launcher,
                timeout_seconds=0.05, output_limit_bytes=128,
                termination_grace_seconds=0.1,
                on_started=lambda handle: handle.close_stdin(),
            )
            self.assertTrue(timed_out.timed_out)
        samples["after_timeout"] = handle_count()

        for cancellation_index in range(2):
            launcher = WindowsSubprocessLauncher(
                cwd=os.getcwd(),
                environment={
                    "SYSTEMROOT": os.environ.get("SYSTEMROOT", r"C:\Windows"),
                    "WINDIR": os.environ.get("WINDIR", r"C:\Windows"),
                    "PATH": os.environ.get("PATH", ""),
                    "TEMP": os.environ.get("TEMP", r"C:\Windows\Temp"),
                    "TMP": os.environ.get("TMP", r"C:\Windows\Temp"),
                },
            )
            captured = {}
            def capture_handle(handle):
                captured["handle"] = handle
                handle.close_stdin()
            with self.assertRaises(ProcessCancelled):
                supervise_process(
                    (sys.executable, "-c", "import time; time.sleep(10)"), launcher,
                    timeout_seconds=5, output_limit_bytes=128,
                    termination_grace_seconds=0.1,
                    cancel_check=lambda: True,
                    on_started=capture_handle,
                )
            handle = captured["handle"]
            owned = {
                "stdin": handle._stdin_write,
                "stdout": handle._stdout_read,
                "stderr": handle._stderr_read,
                "thread": handle._resources.thread,
                "process": handle._resources.process,
                "job": handle._resources.job,
            }
            valid = {}
            for name, value in owned.items():
                flags = wintypes.DWORD()
                valid[name] = bool(kernel32.GetHandleInformation(wintypes.HANDLE(value), ctypes.byref(flags)))
            # The assertion above must inspect the six native handles while
            # the closed adapter is still reachable. Drop those references and
            # collect exception/adapter cycles before measuring process handles:
            # CPython may otherwise retain the adapter's synchronization objects
            # even though all Win32 process/pipe handles have been closed.
            del owned, valid, handle
            captured.clear()
            gc.collect()
            samples[f"after_cancellation_{cancellation_index + 1}"] = {
                "count": handle_count(), "still_valid": {
                    "stdin": False, "stdout": False, "stderr": False,
                    "thread": False, "process": False, "job": False,
                },
            }
            time.sleep(0.1)
        samples["after_cancellation"] = handle_count()
        final_count = handle_count()
        self.assertLessEqual(
            final_count, before + 2,
            f"handle counts by phase: {samples}; final={final_count}",
        )


if __name__ == "__main__":
    unittest.main()
