import unittest

import furniturepro_ai_developer as runner


class FileFilterTests(unittest.TestCase):
    def test_source_and_database_files_are_included(self):
        for path in (
            "shared/src/commonMain/kotlin/Database.kt",
            "shared/src/commonMain/sqldelight/com/example/Queries.sq",
            "shared/src/commonMain/sqldelight/com/example/migration.sqm",
            ".github/workflows/ci.yml",
        ):
            with self.subTest(path=path):
                self.assertTrue(runner.allowed(path))

    def test_local_secrets_and_generated_files_are_excluded(self):
        for path in (
            "local.properties",
            ".env",
            "androidApp/src/main/assets/credentials.json",
            "shared/build/generated/Database.kt",
            "app/release/key.jks",
            "config/google-services.json",
        ):
            with self.subTest(path=path):
                self.assertFalse(runner.allowed(path))

    def test_common_credentials_are_redacted(self):
        sample = 'api_key="gsk_abcdefghijklmnopqrstuvwxyz123456"'
        cleaned = runner.redact(sample)
        self.assertNotIn("gsk_", cleaned)
        self.assertIn("[REDACTED_SECRET]", cleaned)

    def test_expected_role_pipeline_is_present(self):
        names = [name for name, _ in runner.ROLES]
        self.assertEqual(len(names), 7)
        self.assertEqual(names[-1], "Independent Code Reviewer")


if __name__ == "__main__":
    unittest.main()
