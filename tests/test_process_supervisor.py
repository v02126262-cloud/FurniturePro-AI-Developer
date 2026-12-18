import unittest

from orchestrator.process_supervisor import (
    ProcessSupervisorError, supervise_process,
)


class FakeProcess:
    def __init__(self, chunks=(), exit_code=0, never_exit=False, stubborn=False):
        self.chunks = list(chunks)
        self.exit_code = exit_code
        self.never_exit = never_exit
        self.stubborn = stubborn
        self.terminated = False
        self.killed = False
        self.closed = False
        self.read_count = 0

    def poll(self):
        if self.never_exit and not self.killed:
            return None
        return self.exit_code

    def read_available(self, wait_seconds, max_bytes):
        self.read_count += 1
        if self.chunks:
            out, err = self.chunks.pop(0)
            return out[:max_bytes], err[:max_bytes], not self.chunks
        return b"", b"", True

    def terminate_group(self):
        self.terminated = True
        if not self.stubborn:
            self.never_exit = False

    def kill_group(self):
        self.killed = True
        self.never_exit = False

    def wait(self, timeout_seconds):
        return None if self.never_exit else self.exit_code

    def close(self):
        self.closed = True


class FakeClock:
    def __init__(self):
        self.value = 0.0

    def __call__(self):
        self.value += 0.02
        return self.value


class ProcessSupervisorTests(unittest.TestCase):
    def test_captures_both_streams_with_aggregate_accounting(self):
        process = FakeProcess([(b"hello", b"warn")])
        result = supervise_process(
            ("trusted-tool", "--check"), lambda argv: process,
            timeout_seconds=2, output_limit_bytes=32,
        )
        self.assertEqual(result.stdout, b"hello")
        self.assertEqual(result.stderr, b"warn")
        self.assertEqual(result.output_bytes, 9)
        self.assertEqual(result.exit_code, 0)
        self.assertFalse(result.terminated)
        self.assertTrue(process.closed)

    def test_output_limit_terminates_process_and_truncates_capture(self):
        process = FakeProcess([(b"123456", b"789")], never_exit=True)
        result = supervise_process(
            ("trusted-tool",), lambda argv: process,
            timeout_seconds=2, output_limit_bytes=5,
        )
        self.assertTrue(result.output_limited)
        self.assertTrue(result.terminated)
        self.assertEqual(result.output_bytes, 5)
        self.assertEqual(result.stdout, b"12345")
        self.assertEqual(result.exit_code, 0)
        self.assertTrue(process.terminated)
        self.assertTrue(process.closed)

    def test_timeout_terminates_process_group(self):
        process = FakeProcess(never_exit=True)
        result = supervise_process(
            ("trusted-tool",), lambda argv: process,
            timeout_seconds=0.05, output_limit_bytes=20,
            clock=FakeClock(),
        )
        self.assertTrue(result.timed_out)
        self.assertTrue(result.terminated)
        self.assertTrue(process.terminated)
        self.assertTrue(process.closed)

    def test_escalates_to_kill_when_process_ignores_termination(self):
        process = FakeProcess(never_exit=True, stubborn=True)
        result = supervise_process(
            ("trusted-tool",), lambda argv: process,
            timeout_seconds=0.05, output_limit_bytes=20,
            clock=FakeClock(),
        )
        self.assertTrue(process.killed)
        self.assertTrue(result.timed_out)

    def test_fails_closed_when_process_cannot_be_stopped(self):
        class Unstoppable(FakeProcess):
            def wait(self, timeout_seconds):
                return None
            def kill_group(self):
                self.killed = True
        process = Unstoppable(never_exit=True, stubborn=True)
        with self.assertRaises(ProcessSupervisorError):
            supervise_process(
                ("trusted-tool",), lambda argv: process,
                timeout_seconds=0.05, output_limit_bytes=20,
                clock=FakeClock(),
            )
        self.assertTrue(process.closed)

    def test_rejects_invalid_command_and_limits_before_launch(self):
        called = []
        def launcher(argv):
            called.append(argv)
            return FakeProcess()
        with self.assertRaises(ValueError):
            supervise_process((), launcher, timeout_seconds=1, output_limit_bytes=20)
        with self.assertRaises(ValueError):
            supervise_process(("tool",), launcher, timeout_seconds=1, output_limit_bytes=0)
        self.assertEqual(called, [])


if __name__ == "__main__":
    unittest.main()
