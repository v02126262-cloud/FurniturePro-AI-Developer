import unittest

from orchestrator.windows_process_api import _close_pipe_handles_after_setup_error


class WindowsPipeSetupCleanupTests(unittest.TestCase):
    def test_attempts_both_handles_even_when_first_close_fails(self):
        calls = []
        primary = OSError("SetHandleInformation failed")

        def close(handle):
            calls.append(handle)
            if handle == 11:
                raise OSError("CloseHandle(11) failed")

        with self.assertRaises(OSError) as raised:
            _close_pipe_handles_after_setup_error(close, (11, 12), primary)

        self.assertEqual(calls, [11, 12])
        self.assertIs(raised.exception.__cause__, primary)
        self.assertIn("handle 11", str(raised.exception))

    def test_successful_cleanup_reraises_original_setup_error(self):
        calls = []
        primary = OSError("SetHandleInformation failed")

        with self.assertRaises(OSError) as raised:
            _close_pipe_handles_after_setup_error(calls.append, (21, 22), primary)

        self.assertEqual(calls, [21, 22])
        self.assertIs(raised.exception, primary)

    def test_failed_handle_close_is_never_retried(self):
        calls = []

        def close(handle):
            calls.append(handle)
            raise OSError("ambiguous close result")

        with self.assertRaises(OSError):
            _close_pipe_handles_after_setup_error(
                close, (31, 32), RuntimeError("pipe setup failed")
            )

        self.assertEqual(calls, [31, 32])


if __name__ == "__main__":
    unittest.main()
