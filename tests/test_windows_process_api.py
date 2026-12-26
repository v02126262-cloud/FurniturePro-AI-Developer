import os
import sys
import unittest
from unittest.mock import patch

from orchestrator.windows_process_launcher import launch_suspended_in_job
from orchestrator.windows_process_api import (
    CtypesWindowsProcessApi,
    build_windows_command_line,
    quote_windows_argument,
)


class WindowsArgumentQuotingTests(unittest.TestCase):
    def test_leaves_simple_argument_unquoted(self):
        self.assertEqual(quote_windows_argument("worker.exe"), "worker.exe")

    def test_quotes_empty_and_whitespace_arguments(self):
        self.assertEqual(quote_windows_argument(""), '""')
        self.assertEqual(quote_windows_argument("two words"), '"two words"')
        self.assertEqual(quote_windows_argument(" leading"), '" leading"')

    def test_escapes_embedded_quotes_and_preceding_backslashes(self):
        self.assertEqual(quote_windows_argument('a"b'), r'"a\"b"')
        self.assertEqual(quote_windows_argument('a\\"b'), r'"a\\\"b"')

    def test_doubles_trailing_backslashes_before_closing_quote(self):
        self.assertEqual(quote_windows_argument("folder with space\\"), r'"folder with space\\"')

    def test_builds_argument_vector_without_shell(self):
        self.assertEqual(
            build_windows_command_line((r"C:\Program Files\worker.exe", "--label", "two words")),
            r'"C:\Program Files\worker.exe" --label "two words"',
        )

    def test_rejects_empty_or_invalid_argument_vectors(self):
        for argv in ((), [], ("worker.exe", ""), ("worker.exe", "bad\x00arg")):
            with self.subTest(argv=argv), self.assertRaises(ValueError):
                build_windows_command_line(argv)

    def test_rejects_non_string_and_nul_arguments(self):
        for value in (None, 42, "bad\x00arg"):
            with self.subTest(value=value), self.assertRaises(ValueError):
                quote_windows_argument(value)

    def test_enforces_create_process_command_line_limit(self):
        with self.assertRaises(ValueError):
            build_windows_command_line(("worker.exe", "x" * 32760))



class WindowsPipeInheritanceFailureTests(unittest.TestCase):
    def test_set_handle_information_failure_closes_both_pipe_endpoints(self):
        from orchestrator.windows_process_api import _set_parent_pipe_non_inheritable

        calls = []

        def fail_set(handle):
            calls.append(("set", handle))
            raise OSError("injected SetHandleInformation failure")

        def close(handle):
            calls.append(("close", handle))

        with self.assertRaisesRegex(OSError, "SetHandleInformation failure"):
            _set_parent_pipe_non_inheritable(fail_set, close, 202, (101, 202))

        self.assertEqual(calls, [("set", 202), ("close", 101), ("close", 202)])

    def test_failed_create_pipe_closes_any_partial_handles_and_preserves_error(self):
        from orchestrator.windows_process_api import _close_partial_pipe_handles

        primary = OSError(5, "injected CreatePipe failure")
        closed = []

        def close(handle):
            closed.append(handle)

        with self.assertRaises(OSError) as raised:
            _close_partial_pipe_handles(close, (101, 0), primary)

        self.assertIs(raised.exception, primary)
        self.assertEqual(closed, [101])

    def test_failed_create_pipe_preserves_primary_error_if_partial_close_fails(self):
        from orchestrator.windows_process_api import _close_partial_pipe_handles

        primary = OSError(5, "injected CreatePipe failure")
        closed = []

        def close(handle):
            closed.append(handle)
            raise OSError("injected CloseHandle failure")

        with self.assertRaisesRegex(OSError, "cleanup was incomplete") as raised:
            _close_partial_pipe_handles(close, (101, 102), primary)

        self.assertIs(raised.exception.__cause__, primary)
        self.assertEqual(closed, [101, 102])

    def test_pipe_setup_failure_preserves_primary_error_when_close_fails(self):
        from orchestrator.windows_process_api import _set_parent_pipe_non_inheritable

        primary = OSError("injected SetHandleInformation failure")
        closed = []

        def fail_set(handle):
            raise primary

        def fail_close(handle):
            closed.append(handle)
            if handle == 101:
                raise OSError("injected CloseHandle failure")

        with self.assertRaisesRegex(OSError, "cleanup was incomplete") as raised:
            _set_parent_pipe_non_inheritable(fail_set, fail_close, 202, (101, 202))

        self.assertIs(raised.exception.__cause__, primary)
        self.assertEqual(closed, [101, 202])


class WindowsNativeApiSmokeTests(unittest.TestCase):
    @unittest.skipUnless(os.name == "nt", "requires the Windows kernel")
    def test_ctypes_adapter_creates_pipe_with_valid_handles(self):
        api = CtypesWindowsProcessApi()
        read_handle, write_handle = api.create_pipe(child_reads=True)
        try:
            self.assertGreater(read_handle, 0)
            self.assertGreater(write_handle, 0)
            self.assertNotEqual(read_handle, write_handle)
        finally:
            api.close_handle(read_handle)
            api.close_handle(write_handle)


    @unittest.skipUnless(os.name == "nt", "requires the Windows kernel")
    def test_update_attribute_failure_deletes_initialized_attribute_list(self):
        api = CtypesWindowsProcessApi()
        deleted = []
        original_delete = api._delete_process_attribute_list

        def record_delete(attribute_list):
            deleted.append(attribute_list)
            original_delete(attribute_list)

        def fail_update(*arguments):
            api._ctypes.set_last_error(5)  # ERROR_ACCESS_DENIED
            return 0

        stdin_read, stdin_write = api.create_pipe(child_reads=True)
        stdout_read, stdout_write = api.create_pipe(child_reads=False)
        stderr_read, stderr_write = api.create_pipe(child_reads=False)
        try:
            with patch.object(api, "_delete_process_attribute_list", side_effect=record_delete):
                with patch.object(api, "_update_process_attribute", side_effect=fail_update):
                    with self.assertRaises(OSError):
                        api.create_process_suspended(
                            sys.executable, build_windows_command_line((sys.executable, "-c", "pass")),
                            os.getcwd(), dict(os.environ),
                            stdin_read, stdout_write, stderr_write,
                        )
            self.assertEqual(len(deleted), 1)
        finally:
            for handle in (stdin_read, stdin_write, stdout_read, stdout_write, stderr_read, stderr_write):
                api.close_handle(handle)

    @unittest.skipUnless(os.name == "nt", "requires the Windows kernel")
    def test_create_process_failure_deletes_initialized_attribute_list(self):
        api = CtypesWindowsProcessApi()
        original_check = api._check
        deleted = []
        original_delete = api._delete_process_attribute_list

        def record_delete(attribute_list):
            deleted.append(attribute_list)
            original_delete(attribute_list)

        def fail_create(*arguments):
            api._ctypes.set_last_error(2)  # ERROR_FILE_NOT_FOUND
            return 0

        stdin_read, stdin_write = api.create_pipe(child_reads=True)
        stdout_read, stdout_write = api.create_pipe(child_reads=False)
        stderr_read, stderr_write = api.create_pipe(child_reads=False)
        try:
            with patch.object(api, "_delete_process_attribute_list", side_effect=record_delete):
                with patch.object(api, "_create_process", side_effect=fail_create):
                    with self.assertRaises(OSError):
                        api.create_process_suspended(
                            sys.executable, build_windows_command_line((sys.executable, "-c", "pass")),
                            os.getcwd(), dict(os.environ),
                            stdin_read, stdout_write, stderr_write,
                        )
            self.assertEqual(len(deleted), 1)
        finally:
            for handle in (stdin_read, stdin_write, stdout_read, stdout_write, stderr_read, stderr_write):
                api.close_handle(handle)

    @unittest.skipUnless(os.name == "nt", "requires the Windows kernel")
    def test_native_set_handle_information_failure_closes_real_pipe_handles(self):
        api = CtypesWindowsProcessApi()
        original_check = api._check
        closed_handles = []

        def inject_native_failure(ok, operation):
            if operation == "SetHandleInformation":
                api._ctypes.set_last_error(5)  # ERROR_ACCESS_DENIED
                return original_check(0, operation)
            if operation == "CloseHandle":
                # These are real CloseHandle calls; record each attempt before
                # delegating to the native Win32 result checker.
                closed_handles.append(operation)
            return original_check(ok, operation)

        # CreatePipe and CloseHandle remain real kernel calls. Fault injection
        # is placed at the narrow ctypes result-checking boundary.
        with patch.object(api, "_check", side_effect=inject_native_failure):
            with self.assertRaises(OSError):
                api.create_pipe(child_reads=True)

        self.assertEqual(closed_handles, ["CloseHandle", "CloseHandle"])


    @unittest.skipUnless(os.name == "nt", "requires the Windows kernel")
    def test_nested_job_assignment_when_runner_is_already_in_a_job(self):
        """Exercise nested Job Object assignment when the runner has an outer job."""
        api = CtypesWindowsProcessApi()
        kernel32 = api._kernel32
        kernel32.GetCurrentProcess.argtypes = []
        kernel32.GetCurrentProcess.restype = api._wintypes.HANDLE
        kernel32.IsProcessInJob.argtypes = [
            api._wintypes.HANDLE, api._wintypes.HANDLE,
            api._ctypes.POINTER(api._wintypes.BOOL),
        ]
        kernel32.IsProcessInJob.restype = api._wintypes.BOOL
        in_outer_job = api._wintypes.BOOL()
        api._check(
            kernel32.IsProcessInJob(
                kernel32.GetCurrentProcess(), None, api._ctypes.byref(in_outer_job)
            ),
            "IsProcessInJob",
        )
        if not in_outer_job.value:
            self.skipTest("The Windows runner is not inside an outer Job Object.")

        stdin_read, stdin_write = api.create_pipe(child_reads=True)
        stdout_read, stdout_write = api.create_pipe(child_reads=False)
        stderr_read, stderr_write = api.create_pipe(child_reads=False)
        owned_pipes = [stdin_read, stdin_write, stdout_read, stdout_write, stderr_read, stderr_write]
        resources = None
        try:
            environment = {
                "SYSTEMROOT": os.environ.get("SYSTEMROOT", r"C:\Windows"),
                "WINDIR": os.environ.get("WINDIR", r"C:\Windows"),
                "PATH": os.environ.get("PATH", ""),
                "TEMP": os.environ.get("TEMP", r"C:\Windows\Temp"),
                "TMP": os.environ.get("TMP", r"C:\Windows\Temp"),
            }
            resources = launch_suspended_in_job(
                api, (sys.executable, "-c", "pass"),
                cwd=os.getcwd(), environment=environment,
                stdin_read=stdin_read, stdout_write=stdout_write,
                stderr_write=stderr_write,
            )
            # Relinquish ownership before CloseHandle: a failed close is ambiguous.
            for handle in (stdin_read, stdout_write, stderr_write):
                owned_pipes.remove(handle)
                api.close_handle(handle)
            self.assertTrue(api.wait_process(resources.process, 10_000))
            self.assertTrue(api.wait_job_empty(resources.job, 10_000))
            self.assertEqual(api.get_exit_code(resources.process), 0)
        finally:
            if resources is not None:
                resources.close()
            for handle in owned_pipes:
                try:
                    api.close_handle(handle)
                except OSError:
                    pass


    @unittest.skipUnless(os.name == "nt", "requires the Windows kernel")
    def test_real_child_is_created_suspended_assigned_and_reaped(self):
        api = CtypesWindowsProcessApi()
        stdin_read, stdin_write = api.create_pipe(child_reads=True)
        stdout_read, stdout_write = api.create_pipe(child_reads=False)
        stderr_read, stderr_write = api.create_pipe(child_reads=False)
        owned_pipes = [stdin_read, stdin_write, stdout_read, stdout_write, stderr_read, stderr_write]
        resources = None
        try:
            environment = {
                "SYSTEMROOT": os.environ.get("SYSTEMROOT", r"C:\Windows"),
                "WINDIR": os.environ.get("WINDIR", r"C:\Windows"),
                "PATH": os.environ.get("PATH", ""),
                "TEMP": os.environ.get("TEMP", r"C:\Windows\Temp"),
                "TMP": os.environ.get("TMP", r"C:\Windows\Temp"),
            }
            resources = launch_suspended_in_job(
                api, (sys.executable, "-c", "pass"),
                cwd=os.getcwd(), environment=environment,
                stdin_read=stdin_read, stdout_write=stdout_write,
                stderr_write=stderr_write,
            )
            # Relinquish ownership before CloseHandle: a failed close is ambiguous.
            for handle in (stdin_read, stdout_write, stderr_write):
                owned_pipes.remove(handle)
                api.close_handle(handle)
            self.assertTrue(api.wait_process(resources.process, 10_000))
            self.assertTrue(api.wait_job_empty(resources.job, 10_000))
            self.assertEqual(api.get_exit_code(resources.process), 0)
        finally:
            if resources is not None:
                resources.close()
            for handle in owned_pipes:
                try:
                    api.close_handle(handle)
                except OSError:
                    pass

if __name__ == "__main__":
    unittest.main()
