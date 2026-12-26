import json
import sqlite3
import tempfile
import unittest
import zipfile
from pathlib import Path

from orchestrator.state_snapshot import (
    StateSnapshotError,
    create_snapshot,
    restore_snapshot,
    verify_snapshot,
)


class StateSnapshotTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.database = self.root / "shared.sqlite"
        with sqlite3.connect(self.database) as connection:
            connection.executescript("""
                CREATE TABLE queued_tasks(task_id TEXT PRIMARY KEY, task_text TEXT NOT NULL);
                CREATE TABLE artifacts(artifact_id TEXT PRIMARY KEY, content TEXT NOT NULL);
                PRAGMA user_version = 7;
                PRAGMA application_id = 12345;
            """)
            connection.execute(
                "INSERT INTO queued_tasks VALUES (?, ?)",
                ("task-1", "private task description"),
            )
            connection.execute(
                "INSERT INTO artifacts VALUES (?, ?)",
                ("artifact-1", "generated source content"),
            )

    def tearDown(self):
        self.temp.cleanup()

    def test_create_verify_and_restore_round_trip(self):
        snapshot = self.root / "state-backup.zip"
        restored = self.root / "restored.sqlite"
        result = create_snapshot(self.database, snapshot)
        self.assertTrue(result["verified"])
        metadata = verify_snapshot(snapshot)
        self.assertEqual(metadata["integrity_check"], "ok")
        self.assertEqual(metadata["sqlite_user_version"], 7)
        self.assertEqual(metadata["sqlite_application_id"], 12345)
        self.assertEqual(metadata["tables"], ["artifacts", "queued_tasks"])
        restore = restore_snapshot(snapshot, restored)
        self.assertEqual(restore["integrity_check"], "ok")
        with sqlite3.connect(restored) as connection:
            self.assertEqual(
                connection.execute("SELECT task_text FROM queued_tasks").fetchone()[0],
                "private task description",
            )
            self.assertEqual(
                connection.execute("SELECT content FROM artifacts").fetchone()[0],
                "generated source content",
            )

    def test_online_backup_includes_committed_wal_data_while_writer_is_open(self):
        snapshot = self.root / "wal-backup.zip"
        with sqlite3.connect(self.database) as writer:
            writer.execute("PRAGMA journal_mode=WAL")
            writer.execute("PRAGMA wal_autocheckpoint=0")
            writer.execute(
                "INSERT INTO queued_tasks VALUES (?, ?)",
                ("task-wal", "committed while writer stays open"),
            )
            writer.commit()
            create_snapshot(self.database, snapshot)
            metadata = verify_snapshot(snapshot)
            self.assertEqual(metadata["integrity_check"], "ok")
            restored = self.root / "wal-restored.sqlite"
            restore_snapshot(snapshot, restored)
            with sqlite3.connect(restored) as reader:
                self.assertEqual(
                    reader.execute(
                        "SELECT task_text FROM queued_tasks WHERE task_id='task-wal'"
                    ).fetchone()[0],
                    "committed while writer stays open",
                )

    def test_snapshot_does_not_modify_source_database(self):
        before = self.database.read_bytes()
        create_snapshot(self.database, self.root / "backup.zip")
        self.assertEqual(self.database.read_bytes(), before)

    def test_existing_snapshot_and_restore_targets_are_never_overwritten(self):
        snapshot = self.root / "backup.zip"
        create_snapshot(self.database, snapshot)
        with self.assertRaises(StateSnapshotError):
            create_snapshot(self.database, snapshot)
        existing = self.root / "existing.sqlite"
        existing.write_text("keep me", encoding="utf-8")
        with self.assertRaises(StateSnapshotError):
            restore_snapshot(snapshot, existing)
        self.assertEqual(existing.read_text(encoding="utf-8"), "keep me")

    def test_tampered_snapshot_is_rejected(self):
        snapshot = self.root / "backup.zip"
        create_snapshot(self.database, snapshot)
        altered = self.root / "tampered.zip"
        with zipfile.ZipFile(snapshot, "r") as source:
            manifest = json.loads(source.read("manifest.json"))
            database = bytearray(source.read("state.sqlite"))
        database[-1] ^= 0x01
        with zipfile.ZipFile(altered, "w", compression=zipfile.ZIP_STORED) as target:
            target.writestr("manifest.json", json.dumps(manifest))
            target.writestr("state.sqlite", database)
        with self.assertRaises(StateSnapshotError):
            verify_snapshot(altered)

    def test_unexpected_archive_members_are_rejected(self):
        snapshot = self.root / "bad.zip"
        with zipfile.ZipFile(snapshot, "w", compression=zipfile.ZIP_STORED) as target:
            target.writestr("../outside", "no")
            target.writestr("manifest.json", "{}")
            target.writestr("state.sqlite", b"")
        with self.assertRaises(StateSnapshotError):
            verify_snapshot(snapshot)

    def test_missing_source_and_symlink_source_are_rejected(self):
        with self.assertRaises(StateSnapshotError):
            create_snapshot(self.root / "missing.sqlite", self.root / "out.zip")
        link = self.root / "link.sqlite"
        try:
            link.symlink_to(self.database)
        except (OSError, NotImplementedError):
            self.skipTest("Symlinks are unavailable on this platform.")
        with self.assertRaises(StateSnapshotError):
            create_snapshot(link, self.root / "out.zip")


if __name__ == "__main__":
    unittest.main()
