import sqlite3
import tempfile
import unittest
from pathlib import Path

from orchestrator.docker_create_attempt_journal import SQLiteDockerCreateAttemptJournal
from orchestrator.sqlite_schema_preflight import (
    SQLiteSchemaPreflightError,
    inspect_sqlite_schema_read_only,
)


class SQLiteSchemaPreflightTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.path = Path(self.temp.name) / "journal.sqlite"

    def tearDown(self):
        self.temp.cleanup()

    def test_existing_journal_is_inspected_without_changing_database_bytes(self):
        with SQLiteDockerCreateAttemptJournal(self.path):
            pass
        before = self.path.read_bytes()

        result = inspect_sqlite_schema_read_only(self.path)
        self.assertEqual(len(result.schema_sha256), 64)
        self.assertEqual(result.descriptor["objects"] and len(result.descriptor["objects"]), 6)
        self.assertEqual(self.path.read_bytes(), before)

    def test_exact_expected_fingerprint_is_accepted(self):
        with SQLiteDockerCreateAttemptJournal(self.path):
            pass
        expected = inspect_sqlite_schema_read_only(self.path).schema_sha256
        result = inspect_sqlite_schema_read_only(
            self.path, expected_sha256=expected
        )
        self.assertEqual(result.schema_sha256, expected)

    def test_wrong_expected_fingerprint_fails_closed_without_mutation(self):
        with SQLiteDockerCreateAttemptJournal(self.path):
            pass
        before = self.path.read_bytes()
        with self.assertRaisesRegex(SQLiteSchemaPreflightError, "fingerprint mismatch"):
            inspect_sqlite_schema_read_only(self.path, expected_sha256="0" * 64)
        self.assertEqual(self.path.read_bytes(), before)

    def test_existing_empty_database_is_classified_by_empty_descriptor(self):
        with sqlite3.connect(self.path):
            pass
        before = self.path.read_bytes()
        result = inspect_sqlite_schema_read_only(self.path)
        self.assertEqual(result.descriptor["objects"], [])
        self.assertEqual(result.descriptor["tables"], {})
        self.assertEqual(self.path.read_bytes(), before)

    def test_missing_database_is_rejected_without_creating_file(self):
        self.assertFalse(self.path.exists())
        with self.assertRaisesRegex(SQLiteSchemaPreflightError, "does not exist"):
            inspect_sqlite_schema_read_only(self.path)
        self.assertFalse(self.path.exists())

    def test_extra_schema_object_changes_fingerprint_and_is_rejected(self):
        with SQLiteDockerCreateAttemptJournal(self.path):
            pass
        expected = inspect_sqlite_schema_read_only(self.path).schema_sha256
        with sqlite3.connect(self.path) as connection:
            connection.execute("CREATE TABLE unexpected_extra (value TEXT)")
        before = self.path.read_bytes()
        with self.assertRaisesRegex(SQLiteSchemaPreflightError, "fingerprint mismatch"):
            inspect_sqlite_schema_read_only(self.path, expected_sha256=expected)
        self.assertEqual(self.path.read_bytes(), before)

    def test_corrupt_non_sqlite_file_is_rejected(self):
        self.path.write_bytes(b"not a sqlite database")
        before = self.path.read_bytes()
        with self.assertRaises(SQLiteSchemaPreflightError):
            inspect_sqlite_schema_read_only(self.path)
        self.assertEqual(self.path.read_bytes(), before)


    def test_active_wal_is_read_without_changing_wal_bytes(self):
        with SQLiteDockerCreateAttemptJournal(self.path):
            pass
        writer = sqlite3.connect(self.path)
        try:
            self.assertEqual(
                writer.execute("PRAGMA journal_mode=WAL").fetchone()[0], "wal"
            )
            writer.execute("PRAGMA wal_autocheckpoint=0")
            writer.execute(
                "INSERT INTO docker_create_attempts VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                ("a" * 32, "daemon", "execution", "task", "worker", 1, 1, "b" * 64, 1),
            )
            wal_path = Path(str(self.path) + "-wal")
            shm_path = Path(str(self.path) + "-shm")
            self.assertTrue(wal_path.exists())
            self.assertTrue(shm_path.exists())
            wal_before = wal_path.read_bytes()
            inspect_sqlite_schema_read_only(self.path)
            self.assertEqual(wal_path.read_bytes(), wal_before)
            self.assertTrue(shm_path.exists())
        finally:
            writer.close()

    def test_trigger_definition_change_changes_schema_fingerprint(self):
        with SQLiteDockerCreateAttemptJournal(self.path):
            pass
        expected = inspect_sqlite_schema_read_only(self.path).schema_sha256
        with sqlite3.connect(self.path) as connection:
            connection.execute("DROP TRIGGER docker_create_attempts_no_update")
            connection.execute("""
                CREATE TRIGGER docker_create_attempts_no_update
                BEFORE UPDATE ON docker_create_attempts
                BEGIN SELECT RAISE(ABORT, 'changed immutable rule'); END
            """)
        before = self.path.read_bytes()
        with self.assertRaisesRegex(SQLiteSchemaPreflightError, "fingerprint mismatch"):
            inspect_sqlite_schema_read_only(self.path, expected_sha256=expected)
        self.assertEqual(self.path.read_bytes(), before)


if __name__ == "__main__":
    unittest.main()
