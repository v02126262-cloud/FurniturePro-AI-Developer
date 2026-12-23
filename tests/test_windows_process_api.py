import os
import unittest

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

if __name__ == "__main__":
    unittest.main()
