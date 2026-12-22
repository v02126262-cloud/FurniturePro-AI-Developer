import os
import sys
import tempfile
import unittest

from orchestrator.process_supervisor import supervise_process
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

    def test_close_kills_descendant_that_closed_both_output_pipes(self):
        marker = os.path.join(self.temp.name, "descendant-survived")
        code = (
            "import os, subprocess, sys\\n"
            "child = " + repr(
                "import time; time.sleep(0.5); open(" + repr(marker) + ", 'w').write('alive')"
            ) + "\\n"
            "subprocess.Popen([sys.executable, '-c', child], "
            "stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, "
            "stderr=subprocess.DEVNULL, close_fds=True)\\n"
            "os._exit(0)\\n"
        )
        result = supervise_process(
            (self.executable, "-c", code), self.launcher,
            timeout_seconds=5, output_limit_bytes=1024,
        )
        self.assertEqual(result.exit_code, 0, result.stderr.decode('utf-8', errors='replace'))
        import time
        time.sleep(0.7)
        self.assertFalse(os.path.exists(marker))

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

    def test_rejects_remote_docker_host(self):
        with self.assertRaises(ValueError):
            PosixSubprocessLauncher(
                allowed_executables=(self.executable,),
                cwd=self.temp.name,
                environment={"DOCKER_HOST": "tcp://example.invalid:2375"},
            )


if __name__ == "__main__":
    unittest.main()
