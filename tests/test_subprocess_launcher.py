import os
import sys
import tempfile
import unittest
from unittest.mock import patch

from orchestrator.process_supervisor import ProcessCancelled, supervise_process
from orchestrator.subprocess_launcher import (
    PosixSubprocessLauncher, SubprocessLauncherError,
)


@unittest.skipUnless(os.name == "posix", "POSIX process-group adapter only")
class PosixSubprocessLauncherTests(unittest.TestCase):
    def make_launcher(self, directory):
        return PosixSubprocessLauncher(
            cwd=directory,
            environment={"PATH": "/usr/bin:/bin", "WORKER_TEST_VALUE": "isolated"},
        )

    def test_runs_without_shell_and_captures_output(self):
        with tempfile.TemporaryDirectory() as directory:
            launcher = self.make_launcher(directory)
            result = supervise_process(
                (sys.executable, "-c", "import os; print(os.environ['WORKER_TEST_VALUE'])"),
                launcher,
                timeout_seconds=3,
                output_limit_bytes=1024,
            )
        self.assertEqual(result.exit_code, 0)
        self.assertEqual(result.stdout.strip(), b"isolated")
        self.assertEqual(result.stderr, b"")
        self.assertFalse(result.timed_out)


    def test_sends_bounded_request_and_closes_stdin_for_child_eof(self):
        payload = b"single framed request"
        with tempfile.TemporaryDirectory() as directory:
            result = supervise_process(
                (sys.executable, "-c", "import sys; data=sys.stdin.buffer.read(); print(data.decode())"),
                self.make_launcher(directory),
                timeout_seconds=3,
                output_limit_bytes=1024,
                on_started=lambda handle: (
                    handle.write_stdin(payload, max_bytes=1024),
                    handle.close_stdin(),
                ),
            )
        self.assertEqual(result.exit_code, 0)
        self.assertEqual(result.stdout.strip(), payload)

    def test_stream_pump_start_failure_is_cleaned_up_by_supervisor(self):
        real_start = __import__("threading").Thread.start
        starts = 0

        def fail_second_start(thread):
            nonlocal starts
            starts += 1
            if starts == 2:
                raise RuntimeError("stderr pump could not start")
            return real_start(thread)

        with tempfile.TemporaryDirectory() as directory:
            with patch("orchestrator.subprocess_launcher.threading.Thread.start",
                       new=fail_second_start):
                with self.assertRaisesRegex(RuntimeError, "stderr pump could not start"):
                    supervise_process(
                        (sys.executable, "-c", "import time; time.sleep(30)"),
                        self.make_launcher(directory),
                        timeout_seconds=3,
                        output_limit_bytes=1024,
                        termination_grace_seconds=0.2,
                    )

    def test_stream_reader_failure_is_not_reported_as_eof(self):
        class FailingStream:
            def read(self, size):
                raise OSError("injected stream read failure")

            def close(self):
                pass

        class EmptyStream:
            def read(self, size):
                return b""

            def close(self):
                pass

        class FakeProcess:
            pid = 12345
            stdin = None
            stdout = FailingStream()
            stderr = EmptyStream()

        from orchestrator.subprocess_launcher import PosixSubprocessHandle

        handle = PosixSubprocessHandle(FakeProcess())
        try:
            with self.assertRaisesRegex(SubprocessLauncherError, "output stream could not be read"):
                handle.read_available(1.0, 128)
        finally:
            handle.close()

    def test_parent_environment_is_not_inherited(self):
        marker = "FURNITUREPRO_PARENT_SECRET_SENTINEL"
        previous = os.environ.get(marker)
        os.environ[marker] = "must-not-cross-boundary"
        try:
            with tempfile.TemporaryDirectory() as directory:
                result = supervise_process(
                    (sys.executable, "-c", f"import os; print(os.getenv('{marker}', 'absent'))"),
                    self.make_launcher(directory),
                    timeout_seconds=3,
                    output_limit_bytes=1024,
                )
        finally:
            if previous is None:
                os.environ.pop(marker, None)
            else:
                os.environ[marker] = previous
        self.assertEqual(result.stdout.strip(), b"absent")

    def test_output_limit_is_enforced_by_supervisor(self):
        with tempfile.TemporaryDirectory() as directory:
            result = supervise_process(
                (sys.executable, "-c", "print('x' * 10000)"),
                self.make_launcher(directory),
                timeout_seconds=3,
                output_limit_bytes=64,
            )
        self.assertTrue(result.output_limited)
        self.assertLessEqual(result.output_bytes, 64)
        self.assertTrue(result.terminated)

    def test_timeout_stops_process_group_even_if_child_inherits_pipes(self):
        with tempfile.TemporaryDirectory() as directory:
            code = (
                "import subprocess, sys, time; "
                "subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(30)']); "
                "print('parent-exiting', flush=True)"
            )
            result = supervise_process(
                (sys.executable, "-c", code),
                self.make_launcher(directory),
                timeout_seconds=0.15,
                output_limit_bytes=1024,
                termination_grace_seconds=0.2,
                poll_interval_seconds=0.02,
            )
        self.assertTrue(result.terminated)
        self.assertTrue(result.timed_out, "hard deadline did not trigger for a descendant holding inherited pipes")


    def test_cancellation_stops_process_group(self):
        calls = 0

        def cancel_after_first_poll():
            nonlocal calls
            calls += 1
            return calls >= 2

        with tempfile.TemporaryDirectory() as directory:
            with self.assertRaises(ProcessCancelled):
                supervise_process(
                    (sys.executable, "-c", "import time; time.sleep(30)"),
                    self.make_launcher(directory),
                    timeout_seconds=3,
                    output_limit_bytes=1024,
                    cancel_check=cancel_after_first_poll,
                    termination_grace_seconds=0.2,
                    poll_interval_seconds=0.01,
                )


    def test_stdin_rejects_oversized_and_duplicate_delivery(self):
        with tempfile.TemporaryDirectory() as directory:
            handle = self.make_launcher(directory)(
                (sys.executable, "-c", "import sys; sys.stdin.buffer.read()")
            )
            try:
                with self.assertRaises(ValueError):
                    handle.write_stdin(b"x" * 20, max_bytes=10)
                handle.write_stdin(b"ok", max_bytes=10)
                with self.assertRaises(SubprocessLauncherError):
                    handle.write_stdin(b"second", max_bytes=10)
                handle.close_stdin()
                with self.assertRaises(SubprocessLauncherError):
                    handle.write_stdin(b"again", max_bytes=10)
                self.assertTrue(handle.wait_group(1.0))
            finally:
                handle.close()

    def test_stdin_limit_must_be_a_positive_bounded_integer(self):
        with tempfile.TemporaryDirectory() as directory:
            handle = self.make_launcher(directory)(
                (sys.executable, "-c", "import sys; sys.stdin.buffer.read()")
            )
            try:
                for invalid_limit in (True, False, 0, -1, 1.5, "10", 1_048_581):
                    with self.subTest(max_bytes=invalid_limit):
                        with self.assertRaises(ValueError):
                            handle.write_stdin(b"x", max_bytes=invalid_limit)
                handle.write_stdin(b"x", max_bytes=1)
                handle.close_stdin()
                self.assertTrue(handle.wait_group(1.0))
            finally:
                handle.close()

    def test_stdin_write_deadline_bounds_a_child_that_never_reads(self):
        with tempfile.TemporaryDirectory() as directory:
            handle = self.make_launcher(directory)(
                (sys.executable, "-c", "import time; time.sleep(30)")
            )
            try:
                with self.assertRaisesRegex(SubprocessLauncherError, "write deadline"):
                    handle.write_stdin(
                        b"x" * 1_048_580,
                        max_bytes=1_048_580,
                        timeout_seconds=0.05,
                    )
            finally:
                handle.kill_group()
                self.assertTrue(handle.wait_group(1.0))
                handle.close()

    def test_stdin_write_deadline_rejects_invalid_values(self):
        with tempfile.TemporaryDirectory() as directory:
            handle = self.make_launcher(directory)(
                (sys.executable, "-c", "import sys; sys.stdin.buffer.read()")
            )
            try:
                for timeout in (True, False, 0, -1, 0.001, 30.1, "1"):
                    with self.subTest(timeout_seconds=timeout):
                        with self.assertRaises(ValueError):
                            handle.write_stdin(b"x", timeout_seconds=timeout)
                handle.write_stdin(b"x", timeout_seconds=0.1)
                handle.close_stdin()
                self.assertTrue(handle.wait_group(1.0))
            finally:
                handle.close()

    def test_stdin_accepts_the_provider_ipc_frame_limit(self):
        payload = b"x" * 1_048_580
        with tempfile.TemporaryDirectory() as directory:
            result = supervise_process(
                (sys.executable, "-c", "import sys; data=sys.stdin.buffer.read(); print(len(data))"),
                self.make_launcher(directory),
                timeout_seconds=3,
                output_limit_bytes=128,
                on_started=lambda handle: (
                    handle.write_stdin(payload, max_bytes=1_048_580),
                    handle.close_stdin(),
                ),
            )
        self.assertEqual(result.exit_code, 0)
        self.assertEqual(result.stdout.strip(), str(len(payload)).encode("ascii"))

    def test_stdin_completes_partial_writes(self):
        class PartialStream:
            def __init__(self):
                self.data = bytearray()
                self.closed = False
            def write(self, payload):
                piece = bytes(payload[:3])
                self.data.extend(piece)
                return len(piece)
            def flush(self):
                pass
            def close(self):
                self.closed = True
        class EmptyStream:
            def read(self, size):
                return b""
            def close(self):
                pass
        class FakeProcess:
            pid = 12345
            def __init__(self):
                self.stdin = PartialStream()
                self.stdout = EmptyStream()
                self.stderr = EmptyStream()
        from orchestrator.subprocess_launcher import PosixSubprocessHandle
        process = FakeProcess()
        handle = PosixSubprocessHandle(process)
        payload = b"one complete bounded frame"
        handle.write_stdin(payload, max_bytes=1024)
        self.assertEqual(bytes(process.stdin.data), payload)
        handle.close_stdin()
        handle.close()

    def test_rejects_non_absolute_executable(self):
        with tempfile.TemporaryDirectory() as directory:
            launcher = self.make_launcher(directory)
            with self.assertRaises(SubprocessLauncherError):
                launcher(("python", "-c", "pass"))




    def test_process_group_survives_unexpected_supervisor_parent_exit(self):
        """A POSIX session is not an OS-owned kill-on-parent-close job.

        This deliberately records the boundary: normal supervisor cleanup can
        kill the group, but an abrupt death of the process holding the handle
        does not make the kernel terminate the isolated child session.
        """
        import subprocess
        import time

        with tempfile.TemporaryDirectory() as directory:
            project_root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
            marker = os.path.join(directory, "child.pid")
            helper_code = (
                "import os, sys\n"
                "from orchestrator.subprocess_launcher import PosixSubprocessLauncher\n"
                "launcher = PosixSubprocessLauncher(cwd=sys.argv[1], environment={'PATH': '/usr/bin:/bin'})\n"
                "handle = launcher((sys.executable, '-c', 'import time; time.sleep(30)'))\n"
                "with open(sys.argv[2], 'w', encoding='ascii') as marker_file:\n"
                "    marker_file.write(str(handle._process.pid))\n"
                "    marker_file.flush()\n"
                "    os.fsync(marker_file.fileno())\n"
                "os._exit(0)\n"
            )
            helper_environment = dict(os.environ)
            helper_environment["PYTHONPATH"] = project_root
            helper = subprocess.Popen(
                (sys.executable, "-c", helper_code, project_root, marker),
                cwd=project_root,
                env=helper_environment,
                close_fds=True,
            )
            child_pid = None
            try:
                deadline = time.monotonic() + 5.0
                marker_contents = ""
                while time.monotonic() < deadline:
                    if os.path.exists(marker):
                        with open(marker, encoding="ascii") as marker_file:
                            marker_contents = marker_file.read().strip()
                        if marker_contents:
                            break
                    if helper.poll() is not None and helper.returncode != 0:
                        self.fail("crash helper failed before publishing child PID")
                    time.sleep(0.01)
                self.assertTrue(marker_contents, "crash helper did not publish child PID")
                child_pid = int(marker_contents)
                self.assertEqual(helper.wait(timeout=5.0), 0)

                # The child is intentionally still alive after its owner exits.
                os.kill(child_pid, 0)
            finally:
                if child_pid is not None:
                    try:
                        os.killpg(child_pid, 9)
                    except ProcessLookupError:
                        pass
                if helper.poll() is None:
                    helper.kill()
                    helper.wait(timeout=5.0)


    def test_normal_parent_exit_stops_descendant_that_closes_inherited_pipes(self):
        import signal
        import time

        with tempfile.TemporaryDirectory() as directory:
            child_code = (
                "import os, signal, subprocess, sys; "
                "grandchild_code = \"import os, signal, time; "
                "os.close(0); os.close(1); os.close(2); "
                "signal.signal(signal.SIGTERM, signal.SIG_IGN); time.sleep(30)\"; "
                "grandchild = subprocess.Popen([sys.executable, '-c', grandchild_code]); "
                "print(grandchild.pid, flush=True)"
            )
            result = supervise_process(
                (sys.executable, "-c", child_code),
                self.make_launcher(directory),
                timeout_seconds=3,
                output_limit_bytes=1024,
                termination_grace_seconds=0.1,
                poll_interval_seconds=0.01,
            )
            self.assertEqual(result.exit_code, 0)
            self.assertTrue(result.terminated)
            grandchild_pid = int(result.stdout.strip())
            try:
                deadline = time.monotonic() + 2.0
                while time.monotonic() < deadline:
                    try:
                        with open(f"/proc/{grandchild_pid}/stat", encoding="ascii") as status:
                            state = status.read().rsplit(")", 1)[1].strip().split()[0]
                    except FileNotFoundError:
                        break
                    if state in {"Z", "X"}:
                        break
                    time.sleep(0.02)
                else:
                    self.fail("Descendant survived normal launcher exit.")
            finally:
                try:
                    os.kill(grandchild_pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass


if __name__ == "__main__":
    unittest.main()
