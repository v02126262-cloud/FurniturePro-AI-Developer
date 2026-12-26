import unittest

from orchestrator.windows_process_api import (
    _cleanup_created_process_after_attribute_failure,
    _close_pipe_handles_after_setup_error,
)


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


    def test_attribute_list_cleanup_failure_reaps_created_suspended_process(self):
        calls = []

        def terminate(process, code):
            calls.append(("terminate", process, code))

        def wait(process, timeout):
            calls.append(("wait", process, timeout))
            return True

        def close(handle):
            calls.append(("close", handle))

        primary = OSError("DeleteProcThreadAttributeList failed")
        with self.assertRaises(OSError) as raised:
            _cleanup_created_process_after_attribute_failure(
                terminate, wait, close, 101, 102, primary,
            )

        self.assertIs(raised.exception.__cause__, primary)
        self.assertEqual(calls, [
            ("terminate", 101, 1),
            ("wait", 101, 5000),
            ("close", 102),
            ("close", 101),
        ])

    def test_attribute_cleanup_rollback_attempts_every_step_after_failures(self):
        calls = []

        def terminate(process, code):
            calls.append(("terminate", process))
            raise OSError("terminate failed")

        def wait(process, timeout):
            calls.append(("wait", process))
            return False

        def close(handle):
            calls.append(("close", handle))
            if handle == 102:
                raise OSError("thread close failed")

        with self.assertRaises(OSError) as raised:
            _cleanup_created_process_after_attribute_failure(
                terminate, wait, close, 101, 102, RuntimeError("delete failed"),
            )

        self.assertEqual(calls, [
            ("terminate", 101), ("wait", 101), ("close", 102), ("close", 101),
        ])
        self.assertEqual(len(getattr(raised.exception, "__notes__", [])), 3)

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
