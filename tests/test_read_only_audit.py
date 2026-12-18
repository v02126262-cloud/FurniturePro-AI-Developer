import unittest

from orchestrator.read_only_audit import (
    AuditFile,
    AuditInputError,
    MAX_FILE_BYTES,
    prepare_files,
)


class ReadOnlyAuditInputTests(unittest.TestCase):
    def test_accepts_allowlisted_text_file(self):
        result = prepare_files([AuditFile("shared/src/commonMain/Database.kt", "class Database")])
        self.assertEqual(result[0].path, "shared/src/commonMain/Database.kt")
        self.assertEqual(result[0].content, "class Database")

    def test_rejects_path_traversal(self):
        with self.assertRaises(AuditInputError):
            prepare_files([AuditFile("../.env", "x")])

    def test_rejects_local_properties_and_gradle_properties(self):
        for path in ("local.properties", "gradle.properties"):
            with self.subTest(path=path), self.assertRaises(AuditInputError):
                prepare_files([AuditFile(path, "secret=value")])

    def test_rejects_build_and_git_directories(self):
        for path in ("shared/build/output.kt", ".git/config.txt"):
            with self.subTest(path=path), self.assertRaises(AuditInputError):
                prepare_files([AuditFile(path, "data")])

    def test_rejects_binary_database_and_keystore(self):
        for path in ("app.db", "release.jks", "cache.sqlite"):
            with self.subTest(path=path), self.assertRaises(AuditInputError):
                prepare_files([AuditFile(path, "bytes")])

    def test_redacts_assignment_style_secret(self):
        result = prepare_files([AuditFile("README.md", "api_key=abc123 password: hunter2")])
        self.assertNotIn("abc123", result[0].content)
        self.assertNotIn("hunter2", result[0].content)
        self.assertEqual(result[0].redactions, 2)

    def test_redacts_github_token_shape(self):
        token = "ghp_" + "A" * 36
        result = prepare_files([AuditFile("notes.txt", "token " + token)])
        self.assertNotIn(token, result[0].content)
        self.assertEqual(result[0].redactions, 1)

    def test_rejects_oversized_file(self):
        with self.assertRaises(AuditInputError):
            prepare_files([AuditFile("large.txt", "x" * (MAX_FILE_BYTES + 1))])

    def test_rejects_duplicate_paths(self):
        with self.assertRaises(AuditInputError):
            prepare_files([AuditFile("README.md", "a"), AuditFile("README.md", "b")])

    def test_rejects_non_audit_file_type(self):
        with self.assertRaises(AuditInputError):
            prepare_files([AuditFile("image.png", "not text")])


if __name__ == "__main__":
    unittest.main()
