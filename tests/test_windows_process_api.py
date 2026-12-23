import unittest

from orchestrator.windows_process_api import (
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
        self.assertEqual(quote_windows_argument('a"b'), '"a\\\"b"')
        self.assertEqual(quote_windows_argument('a\\\\\\\"b'), '"a\\\\\\\\\\\\\\\"b"')

    def test_doubles_trailing_backslashes_before_closing_quote(self):
        self.assertEqual(quote_windows_argument("folder with space\\\\"), '"folder with space\\\\\\\\"')

    def test_builds_argument_vector_without_shell(self):
        self.assertEqual(
            build_windows_command_line((r"C:\\Program Files\\worker.exe", "--label", "two words")),
            '"C:\\Program Files\\worker.exe" --label "two words"',
        )

    def test_rejects_empty_or_invalid_argument_vectors(self):
        for argv in ((), [], ("worker.exe", ""), ("worker.exe", "bad\\x00arg")):
            with self.subTest(argv=argv), self.assertRaises(ValueError):
                build_windows_command_line(argv)

    def test_rejects_non_string_and_nul_arguments(self):
        for value in (None, 42, "bad\\x00arg"):
            with self.subTest(value=value), self.assertRaises(ValueError):
                quote_windows_argument(value)

    def test_enforces_create_process_command_line_limit(self):
        with self.assertRaises(ValueError):
            build_windows_command_line(("worker.exe", "x" * 32760))


if __name__ == "__main__":
    unittest.main()
