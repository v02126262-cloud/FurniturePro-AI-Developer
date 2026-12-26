import os
import sys
import tempfile
import unittest
from unittest.mock import patch

from orchestrator.process_supervisor import supervise_process
from orchestrator.docker_socket_security import DockerSocketSecurityError
from orchestrator.subprocess_adapter import (
    PosixSubprocessLauncher,
    SubprocessAdapterError,
)


@unittest.skipUnless(os.name == "posix", "POSIX process-group adapter")
class PosixSubprocessAdapterTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.executable = os.path.realpath(sys.executable)
        self.launcher = PosixSubprocessLauncher(
            allowed_executables=(self.executable,),
            cwd=self.temp.name,
        )

    def tearDown(self):
        self.temp.cleanup()

    def test_runs_without_shell_and_captures_both_streams(self):
        code = "import sys; print('out'); print('err', file=sys.stderr)"
        result = supervise_process(
            (self.executable, "-c", code), self.launcher,
            timeout_seconds=5, output_limit_bytes=1024,
        )
        self.assertEqual(result.exit_code, 0)
        self.assertEqual(result.stdout, b"out\n")
        self.assertEqual(result.stderr, b"err\n")
        self.assertFalse(result.timed_out)
        self.assertFalse(result.output_limited)

    def test_enforces_aggregate_output_limit(self):
        code = "import sys; sys.stdout.write('x' * 100000); sys.stdout.flush()"
        result = supervise_process(
            (self.executable, "-c", code), self.launcher,
            timeout_seconds=5, output_limit_bytes=128,
        )
        self.assertTrue(result.output_limited)
        self.assertEqual(result.output_bytes, 128)
        self.assertTrue(result.terminated)

    @unittest.skipUnless(sys.platform.startswith("linux"), "Linux seccomp guard only")
    def test_descendants_cannot_escape_group_with_setpgid_or_setsid(self):
        marker = os.path.join(self.temp.name, "escape-attempts")
        code = chr(10).join((
            "import os, time",
            "pid = os.fork()",
            "if pid == 0:",
            "    outcomes = []",
            "    for operation in (os.setpgid, os.setsid):",
            "        try:",
            "            operation(0, 0) if operation is os.setpgid else operation()",
            "            outcomes.append('UNEXPECTED_SUCCESS')",
            "        except PermissionError as exc:",
            "            outcomes.append(str(exc.errno))",
            "    open(" + repr(marker) + ", 'w').write(','.join(outcomes))",
            "    time.sleep(30)",
            "    os._exit(0)",
            "os._exit(0)",
        ))
        result = supervise_process(
            (self.executable, "-c", code), self.launcher,
            timeout_seconds=0.5, output_limit_bytes=1024,
            termination_grace_seconds=0.2,
        )
        self.assertTrue(result.terminated)
        with open(marker, encoding="ascii") as stream:
            self.assertEqual(stream.read(), "1,1")

    @unittest.skipUnless(sys.platform == "linux" and __import__("platform").machine().lower() in ("x86_64", "amd64"), "x86-64 Linux x32 ABI guard only")
    def test_seccomp_rejects_x32_process_group_syscall_numbers(self):
        # x32 uses AUDIT_ARCH_X86_64 but sets __X32_SYSCALL_BIT in nr.
        # An exact 64-bit syscall-number comparison would otherwise miss these.
        code = chr(10).join((
            "import ctypes, errno",
            "libc = ctypes.CDLL(None, use_errno=True)",
            "outcomes = []",
            "for number in (0x40000000 + 109, 0x40000000 + 112):",
            "    ctypes.set_errno(0)",
            "    result = libc.syscall(ctypes.c_long(number), ctypes.c_long(0), ctypes.c_long(0))",
            "    outcomes.append((result, ctypes.get_errno()))",
            "print(outcomes)",
            "assert all(result == -1 and error == errno.EPERM for result, error in outcomes), outcomes",
        ))
        result = supervise_process(
            (self.executable, "-c", code), self.launcher,
            timeout_seconds=5, output_limit_bytes=1024,
        )
        self.assertEqual(result.exit_code, 0, result.stderr.decode("utf-8", errors="replace"))

    def test_close_kills_descendant_that_closed_both_output_pipes(self):
        marker = os.path.join(self.temp.name, "descendant-survived")
        code = chr(10).join((
            "import os, time",
            "pid = os.fork()",
            "if pid == 0:",
            "    os.close(1)",
            "    os.close(2)",
            "    time.sleep(0.5)",
            "    open(" + repr(marker) + ", 'w').write('alive')",
            "    os._exit(0)",
            "os._exit(0)",
        ))
        result = supervise_process(
            (self.executable, "-c", code), self.launcher,
            timeout_seconds=5, output_limit_bytes=1024,
        )
        self.assertEqual(result.exit_code, 0, result.stderr.decode('utf-8', errors='replace'))
        import time
        time.sleep(0.7)
        self.assertFalse(os.path.exists(marker))

    def test_handle_initialization_failure_kills_launched_process_and_closes_pipes(self):
        launched = []
        real_popen = __import__("subprocess").Popen

        def recording_popen(*args, **kwargs):
            process = real_popen(*args, **kwargs)
            launched.append(process)
            return process

        selector_closed = []

        class FailingSelector:
            def register(self, *args, **kwargs):
                raise OSError("selector registration failed")

            def close(self):
                selector_closed.append(True)

        with patch("orchestrator.subprocess_adapter.subprocess.Popen", side_effect=recording_popen), \
                patch("orchestrator.subprocess_adapter.selectors.DefaultSelector", FailingSelector):
            with self.assertRaises(SubprocessAdapterError):
                self.launcher((self.executable, "-c", "import time; time.sleep(30)"))

        self.assertEqual(len(launched), 1)
        process = launched[0]
        self.assertIsNotNone(process.poll())
        self.assertTrue(process.stdout.closed)
        self.assertTrue(process.stderr.closed)
        self.assertEqual(selector_closed, [True])

    def test_unexpected_handle_initialization_error_still_kills_launched_process(self):
        launched = []
        real_popen = __import__("subprocess").Popen

        def recording_popen(*args, **kwargs):
            process = real_popen(*args, **kwargs)
            launched.append(process)
            return process

        class FailingSelector:
            def register(self, *args, **kwargs):
                raise RuntimeError("unexpected selector failure")

            def close(self):
                pass

        with patch("orchestrator.subprocess_adapter.subprocess.Popen", side_effect=recording_popen), \
                patch("orchestrator.subprocess_adapter.selectors.DefaultSelector", FailingSelector):
            with self.assertRaisesRegex(RuntimeError, "unexpected selector failure"):
                self.launcher((self.executable, "-c", "import time; time.sleep(30)"))

        self.assertEqual(len(launched), 1)
        process = launched[0]
        self.assertIsNotNone(process.poll())
        self.assertTrue(process.stdout.closed)
        self.assertTrue(process.stderr.closed)

    def test_selector_cleanup_failure_does_not_mask_initialization_error(self):
        launched = []
        real_popen = __import__("subprocess").Popen

        def recording_popen(*args, **kwargs):
            process = real_popen(*args, **kwargs)
            launched.append(process)
            return process

        class FailingSelector:
            def register(self, *args, **kwargs):
                raise RuntimeError("original registration failure")

            def close(self):
                raise OSError("selector close failure")

        with patch("orchestrator.subprocess_adapter.subprocess.Popen", side_effect=recording_popen), \
                patch("orchestrator.subprocess_adapter.selectors.DefaultSelector", FailingSelector):
            with self.assertRaisesRegex(RuntimeError, "original registration failure") as raised:
                self.launcher((self.executable, "-c", "import time; time.sleep(30)"))

        self.assertTrue(any("Selector cleanup also failed" in note for note in raised.exception.__notes__))
        self.assertEqual(len(launched), 1)
        process = launched[0]
        self.assertIsNotNone(process.poll())
        self.assertTrue(process.stdout.closed)
        self.assertTrue(process.stderr.closed)

    def test_launcher_reports_process_group_kill_failure_without_masking_original_error(self):
        launched = []
        real_popen = __import__("subprocess").Popen

        def recording_popen(*args, **kwargs):
            process = real_popen(*args, **kwargs)
            launched.append(process)
            return process

        class FailingSelector:
            def register(self, *args, **kwargs):
                raise RuntimeError("original selector failure")

            def close(self):
                pass

        with patch("orchestrator.subprocess_adapter.subprocess.Popen", side_effect=recording_popen), \
                patch("orchestrator.subprocess_adapter.selectors.DefaultSelector", FailingSelector), \
                patch("orchestrator.subprocess_adapter.os.killpg", side_effect=PermissionError("kill denied")):
            with self.assertRaisesRegex(RuntimeError, "original selector failure") as raised:
                self.launcher((self.executable, "-c", "import time; time.sleep(30)"))

        self.assertEqual(len(launched), 1)
        process = launched[0]
        try:
            self.assertTrue(any("Process-group kill also failed" in note for note in raised.exception.__notes__))
            self.assertIsNone(process.poll(), "the injected kill failure should leave cleanup unconfirmed")
            self.assertTrue(process.stdout.closed)
            self.assertTrue(process.stderr.closed)
        finally:
            if process.poll() is None:
                process.kill()
                process.wait(timeout=5.0)

    def test_rejects_executable_outside_exact_allowlist(self):
        with self.assertRaises(SubprocessAdapterError):
            self.launcher(("/bin/echo", "unsafe"))

    def test_rejects_non_allowlisted_environment(self):
        with self.assertRaises(ValueError):
            PosixSubprocessLauncher(
                allowed_executables=(self.executable,),
                cwd=self.temp.name,
                environment={"API_KEY": "must-not-pass"},
            )

    def test_rejects_missing_docker_socket_before_process_launch(self):
        launcher = PosixSubprocessLauncher(
            allowed_executables=(self.executable,),
            cwd=self.temp.name,
            environment={"DOCKER_HOST": "unix://" + os.path.join(self.temp.name, "missing.sock")},
        )
        with self.assertRaises(DockerSocketSecurityError):
            launcher((self.executable, "-c", "raise SystemExit(0)"))

    def test_rejects_remote_docker_host(self):
        with self.assertRaises(ValueError):
            PosixSubprocessLauncher(
                allowed_executables=(self.executable,),
                cwd=self.temp.name,
                environment={"DOCKER_HOST": "tcp://example.invalid:2375"},
            )


if __name__ == "__main__":
    unittest.main()
