import unittest

from orchestrator.process_supervisor import (
    ProcessCancelled, ProcessSupervisorError, supervise_process,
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

    def poll(self):
        if self.never_exit and not self.killed:
            return None
        return self.exit_code

    def read_available(self, wait_seconds, max_bytes):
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

    def wait_group(self, timeout_seconds):
        return not self.never_exit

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

    def test_fails_closed_when_process_group_cannot_be_stopped(self):
        class Unstoppable(FakeProcess):
            def wait_group(self, timeout_seconds):
                return False
        process = Unstoppable(never_exit=True, stubborn=True)
        with self.assertRaises(ProcessSupervisorError):
            supervise_process(
                ("trusted-tool",), lambda argv: process,
                timeout_seconds=0.05, output_limit_bytes=20,
                clock=FakeClock(),
            )
        self.assertTrue(process.closed)

    def test_cancellation_stops_process_group_and_raises(self):
        process = FakeProcess(never_exit=True)
        with self.assertRaises(ProcessCancelled):
            supervise_process(
                ("trusted-tool",), lambda argv: process,
                timeout_seconds=2, output_limit_bytes=20,
                cancel_check=lambda: True,
            )
        self.assertTrue(process.terminated)
        self.assertFalse(process.killed)
        self.assertTrue(process.closed)

    def test_cancellation_escalates_when_process_ignores_termination(self):
        process = FakeProcess(never_exit=True, stubborn=True)
        with self.assertRaises(ProcessCancelled):
            supervise_process(
                ("trusted-tool",), lambda argv: process,
                timeout_seconds=2, output_limit_bytes=20,
                cancel_check=lambda: True,
            )
        self.assertTrue(process.killed)
        self.assertTrue(process.closed)

    def test_callback_exception_stops_process_group_before_close(self):
        process = FakeProcess(never_exit=True)
        def broken_check():
            raise RuntimeError("cancel source unavailable")
        with self.assertRaisesRegex(RuntimeError, "cancel source unavailable"):
            supervise_process(
                ("trusted-tool",), lambda argv: process,
                timeout_seconds=2, output_limit_bytes=20,
                cancel_check=broken_check,
            )
        self.assertTrue(process.terminated)
        self.assertTrue(process.closed)

    def test_invalid_callback_result_stops_process_group_before_close(self):
        process = FakeProcess(never_exit=True)
        with self.assertRaisesRegex(ProcessSupervisorError, "invalid result"):
            supervise_process(
                ("trusted-tool",), lambda argv: process,
                timeout_seconds=2, output_limit_bytes=20,
                cancel_check=lambda: "yes",
            )
        self.assertTrue(process.terminated)
        self.assertTrue(process.closed)

    def test_callback_exception_preserved_when_group_cannot_be_stopped(self):
        class Unstoppable(FakeProcess):
            def wait_group(self, timeout_seconds):
                return False
        process = Unstoppable(never_exit=True, stubborn=True)
        with self.assertRaisesRegex(RuntimeError, "callback failed") as raised:
            supervise_process(
                ("trusted-tool",), lambda argv: process,
                timeout_seconds=2, output_limit_bytes=20,
                cancel_check=lambda: (_ for _ in ()).throw(RuntimeError("callback failed")),
            )
        self.assertIsInstance(raised.exception.__cause__, ProcessSupervisorError)
        self.assertIn("termination escalation", str(raised.exception.__cause__))
        self.assertTrue(process.killed)
        self.assertTrue(process.closed)

    def test_close_failure_does_not_mask_primary_callback_exception(self):
        class CloseFails(FakeProcess):
            def close(self):
                raise OSError("close failed")

        process = CloseFails(never_exit=True)

        def broken_check():
            raise RuntimeError("original callback failure")

        with self.assertRaisesRegex(RuntimeError, "original callback failure"):
            supervise_process(
                ("trusted-tool",), lambda argv: process,
                timeout_seconds=2, output_limit_bytes=20,
                cancel_check=broken_check,
            )

    def test_close_failure_is_reported_after_successful_execution(self):
        class CloseFails(FakeProcess):
            def close(self):
                raise OSError("close failed")

        process = CloseFails()
        with self.assertRaisesRegex(ProcessSupervisorError, "could not be closed"):
            supervise_process(
                ("trusted-tool",), lambda argv: process,
                timeout_seconds=2, output_limit_bytes=20,
            )

    def test_clock_failure_after_launch_stops_and_closes_process(self):
        process = FakeProcess(never_exit=True)

        def broken_clock():
            raise RuntimeError("monotonic clock unavailable")

        with self.assertRaisesRegex(RuntimeError, "monotonic clock unavailable"):
            supervise_process(
                ("trusted-tool",), lambda argv: process,
                timeout_seconds=2, output_limit_bytes=20,
                clock=broken_clock,
            )
        self.assertTrue(process.terminated)
        self.assertTrue(process.closed)

    def test_rejects_invalid_cancellation_check_before_launch(self):
        called = []
        with self.assertRaises(ValueError):
            supervise_process(
                ("trusted-tool",), lambda argv: called.append(argv),
                timeout_seconds=1, output_limit_bytes=20, cancel_check=True,
            )
        self.assertEqual(called, [])


    def test_startup_callback_exception_stops_process_before_close(self):
        process = FakeProcess(never_exit=True)

        def failed_handoff(handle):
            raise RuntimeError("request handoff failed")

        with self.assertRaisesRegex(RuntimeError, "request handoff failed"):
            supervise_process(
                ("trusted-tool",), lambda argv: process,
                timeout_seconds=2, output_limit_bytes=20,
                on_started=failed_handoff,
            )
        self.assertTrue(process.terminated)
        self.assertTrue(process.closed)

    def test_rejects_invalid_startup_callback_before_launch(self):
        called = []
        with self.assertRaises(ValueError):
            supervise_process(
                ("trusted-tool",), lambda argv: called.append(argv),
                timeout_seconds=1, output_limit_bytes=20, on_started=True,
            )
        self.assertEqual(called, [])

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
