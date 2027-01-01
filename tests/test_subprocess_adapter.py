import os
import sys
import tempfile
import unittest

from orchestrator.process_supervisor import supervise_process
from orchestrator.docker_endpoint import DockerDaemonEndpoint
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


    def test_pinned_docker_endpoint_sets_exact_docker_host(self):
        endpoint = DockerDaemonEndpoint("/run/user/1000/docker.sock")
        launcher = PosixSubprocessLauncher(
            allowed_executables=(self.executable,),
            cwd=self.temp.name,
            docker_endpoint=endpoint,
        )
        self.assertEqual(launcher.docker_endpoint, endpoint)
        self.assertEqual(launcher._environment["DOCKER_HOST"], endpoint.docker_host)

    def test_pinned_docker_endpoint_rejects_conflicting_environment(self):
        endpoint = DockerDaemonEndpoint("/run/user/1000/docker.sock")
        with self.assertRaises(ValueError):
            PosixSubprocessLauncher(
                allowed_executables=(self.executable,),
                cwd=self.temp.name,
                environment={"DOCKER_HOST": "unix:///var/run/docker.sock"},
                docker_endpoint=endpoint,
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
