"""Portable, integrity-checked snapshots of the shared SQLite state database.

Snapshots are backups, not a distributed database or a live synchronization
mechanism. They contain task descriptions and generated artifacts; protect them
as sensitive project data and never commit them to this public repository.
"""
from __future__ import annotations

import argparse
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import sys
import tempfile
import zipfile

_FORMAT_VERSION = 1
_MAX_DATABASE_BYTES = 512 * 1024 * 1024
_MAX_MANIFEST_BYTES = 64 * 1024
_DATABASE_MEMBER = "state.sqlite"
_MANIFEST_MEMBER = "manifest.json"


class StateSnapshotError(ValueError):
    """Raised when a state snapshot is unsafe, corrupt, or cannot be restored."""


def _safe_existing_file(value: str | Path, label: str) -> Path:
    if not isinstance(value, (str, Path)) or not str(value).strip():
        raise StateSnapshotError(f"An explicit {label} path is required.")
    path = Path(value).expanduser()
    if path.is_symlink() or not path.is_file():
        raise StateSnapshotError(f"The {label} must be an existing regular, non-symlink file.")
    return path.resolve()


def _safe_new_file(value: str | Path, label: str) -> Path:
    if not isinstance(value, (str, Path)) or not str(value).strip():
        raise StateSnapshotError(f"An explicit {label} path is required.")
    path = Path(value).expanduser()
    if path.exists() or path.is_symlink():
        raise StateSnapshotError(f"The {label} already exists; refusing to overwrite it.")
    parent = path.parent.resolve()
    if not parent.is_dir():
        raise StateSnapshotError(f"The {label} parent directory must already exist.")
    return parent / path.name


def _connect_readonly(path: Path) -> sqlite3.Connection:
    connection = sqlite3.connect(path.as_uri() + "?mode=ro", uri=True, timeout=5)
    connection.execute("PRAGMA query_only=ON")
    return connection


def _inspect_database(path: Path) -> dict:
    try:
        connection = _connect_readonly(path)
        try:
            integrity = connection.execute("PRAGMA integrity_check").fetchone()
            if integrity is None or integrity[0] != "ok":
                raise StateSnapshotError("SQLite integrity_check did not return 'ok'.")
            tables = sorted(
                row[0] for row in connection.execute(
                    "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'"
                )
            )
            return {
                "sqlite_user_version": int(connection.execute("PRAGMA user_version").fetchone()[0]),
                "sqlite_application_id": int(connection.execute("PRAGMA application_id").fetchone()[0]),
                "tables": tables,
            }
        finally:
            connection.close()
    except sqlite3.Error as exc:
        raise StateSnapshotError(f"Could not inspect SQLite database: {type(exc).__name__}") from exc


def _copy_database(source: Path, destination: Path) -> dict:
    try:
        source_connection = _connect_readonly(source)
        target_connection = sqlite3.connect(destination)
        try:
            source_connection.backup(target_connection, pages=128, sleep=0.05)
            target_connection.commit()
        finally:
            target_connection.close()
            source_connection.close()
        return _inspect_database(destination)
    except sqlite3.Error as exc:
        raise StateSnapshotError(f"Could not create consistent SQLite backup: {type(exc).__name__}") from exc


def _sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _write_archive(database: Path, archive: Path, metadata: dict) -> None:
    digest = _sha256_file(database)
    manifest = {
        "format_version": _FORMAT_VERSION,
        "created_at": datetime.now(timezone.utc).isoformat(),
        "source_filename": metadata["source_filename"],
        "database_bytes": database.stat().st_size,
        "database_sha256": digest,
        "sqlite_user_version": metadata["sqlite_user_version"],
        "sqlite_application_id": metadata["sqlite_application_id"],
        "tables": metadata["tables"],
    }
    encoded = (json.dumps(manifest, ensure_ascii=False, sort_keys=True, indent=2) + "\n").encode("utf-8")
    try:
        with zipfile.ZipFile(archive, "w", compression=zipfile.ZIP_STORED) as output:
            output.writestr(_MANIFEST_MEMBER, encoded)
            output.write(database, _DATABASE_MEMBER)
    except (OSError, zipfile.BadZipFile) as exc:
        raise StateSnapshotError(f"Could not write snapshot archive: {type(exc).__name__}") from exc


def _extract_verified_database(snapshot: Path, destination: Path) -> dict:
    try:
        with zipfile.ZipFile(snapshot, "r") as archive:
            entries = archive.infolist()
            names = [entry.filename for entry in entries]
            if sorted(names) != sorted((_MANIFEST_MEMBER, _DATABASE_MEMBER)) or len(names) != 2:
                raise StateSnapshotError("Snapshot must contain exactly manifest.json and state.sqlite.")
            by_name = {entry.filename: entry for entry in entries}
            manifest_info = by_name[_MANIFEST_MEMBER]
            database_info = by_name[_DATABASE_MEMBER]
            if manifest_info.file_size > _MAX_MANIFEST_BYTES:
                raise StateSnapshotError("Snapshot manifest exceeds the size limit.")
            if database_info.file_size > _MAX_DATABASE_BYTES:
                raise StateSnapshotError("Snapshot database exceeds the size limit.")
            if manifest_info.compress_type != zipfile.ZIP_STORED or database_info.compress_type != zipfile.ZIP_STORED:
                raise StateSnapshotError("Compressed snapshot members are not accepted.")
            if any(info.flag_bits & 0x1 for info in entries):
                raise StateSnapshotError("Encrypted ZIP members are not accepted; encrypt the complete snapshot externally.")
            manifest = json.loads(archive.read(manifest_info).decode("utf-8"))
            if not isinstance(manifest, dict) or manifest.get("format_version") != _FORMAT_VERSION:
                raise StateSnapshotError("Unsupported or malformed snapshot manifest.")
            expected = manifest.get("database_sha256")
            if not isinstance(expected, str) or len(expected) != 64:
                raise StateSnapshotError("Snapshot SHA-256 metadata is missing.")
            actual_size = 0
            digest = hashlib.sha256()
            with archive.open(database_info, "r") as source, destination.open("xb") as target:
                while True:
                    chunk = source.read(1024 * 1024)
                    if not chunk:
                        break
                    actual_size += len(chunk)
                    if actual_size > _MAX_DATABASE_BYTES:
                        raise StateSnapshotError("Snapshot database exceeds the size limit.")
                    digest.update(chunk)
                    target.write(chunk)
            if actual_size != manifest.get("database_bytes") or actual_size != database_info.file_size:
                raise StateSnapshotError("Snapshot database size does not match its manifest.")
            if digest.hexdigest() != expected:
                raise StateSnapshotError("Snapshot database SHA-256 does not match its manifest.")
        inspected = _inspect_database(destination)
        if inspected["sqlite_user_version"] != manifest.get("sqlite_user_version"):
            raise StateSnapshotError("SQLite user_version does not match the snapshot manifest.")
        if inspected["sqlite_application_id"] != manifest.get("sqlite_application_id"):
            raise StateSnapshotError("SQLite application_id does not match the snapshot manifest.")
        if inspected["tables"] != manifest.get("tables"):
            raise StateSnapshotError("SQLite table catalog does not match the snapshot manifest.")
        return {
            **manifest,
            "verified": True,
            "integrity_check": "ok",
        }
    except StateSnapshotError:
        raise
    except (OSError, sqlite3.Error, zipfile.BadZipFile, json.JSONDecodeError, UnicodeDecodeError, KeyError) as exc:
        raise StateSnapshotError(f"Snapshot verification failed: {type(exc).__name__}") from exc


def create_snapshot(db_path: str | Path, snapshot_path: str | Path) -> dict:
    """Create a consistent, no-overwrite snapshot of one SQLite database file."""
    source = _safe_existing_file(db_path, "source database")
    target = _safe_new_file(snapshot_path, "snapshot output")
    if source == target:
        raise StateSnapshotError("Source database and snapshot output must be different files.")
    if source.stat().st_size > _MAX_DATABASE_BYTES:
        raise StateSnapshotError("Source database exceeds the snapshot size limit.")
    with tempfile.TemporaryDirectory(prefix=".ai-state-snapshot-", dir=target.parent) as temp_dir:
        temp = Path(temp_dir)
        database = temp / _DATABASE_MEMBER
        metadata = _copy_database(source, database)
        metadata["source_filename"] = source.name
        archive = temp / "snapshot.zip"
        _write_archive(database, archive, metadata)
        verified = _extract_verified_database(archive, temp / "verify.sqlite")
        try:
            # A hard link publishes the fully written archive atomically and
            # fails rather than replacing a destination created concurrently.
            os.link(archive, target)
        except FileExistsError as exc:
            raise StateSnapshotError("Snapshot output appeared during creation; refusing to overwrite it.") from exc
        except OSError as exc:
            raise StateSnapshotError(f"Could not atomically publish snapshot: {type(exc).__name__}") from exc
    return {
        "snapshot": target.name,
        "database_bytes": verified["database_bytes"],
        "database_sha256": verified["database_sha256"],
        "table_count": len(verified["tables"]),
        "verified": True,
    }


def verify_snapshot(snapshot_path: str | Path) -> dict:
    """Verify archive structure, content digest, SQLite integrity and schema catalog."""
    snapshot = _safe_existing_file(snapshot_path, "snapshot")
    with tempfile.TemporaryDirectory(prefix=".ai-state-verify-") as temp_dir:
        return _extract_verified_database(snapshot, Path(temp_dir) / "verified.sqlite")


def restore_snapshot(snapshot_path: str | Path, output_db_path: str | Path) -> dict:
    """Restore a verified snapshot to a new database path; never overwrites a file."""
    snapshot = _safe_existing_file(snapshot_path, "snapshot")
    target = _safe_new_file(output_db_path, "restore output")
    with tempfile.TemporaryDirectory(prefix=".ai-state-restore-", dir=target.parent) as temp_dir:
        extracted = Path(temp_dir) / "restored.sqlite"
        metadata = _extract_verified_database(snapshot, extracted)
        try:
            os.link(extracted, target)
        except FileExistsError as exc:
            raise StateSnapshotError("Restore output appeared during restore; refusing to overwrite it.") from exc
        except OSError as exc:
            raise StateSnapshotError(f"Could not atomically publish restored database: {type(exc).__name__}") from exc
    return {
        "restored_database": target.name,
        "database_sha256": metadata["database_sha256"],
        "integrity_check": metadata["integrity_check"],
        "table_count": len(metadata["tables"]),
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Create, verify, or restore a portable SQLite state snapshot."
    )
    commands = parser.add_subparsers(dest="command", required=True)
    create = commands.add_parser("create", help="Create a consistent snapshot without overwriting.")
    create.add_argument("--db", required=True)
    create.add_argument("--output", required=True)
    verify = commands.add_parser("verify", help="Verify a snapshot without changing it.")
    verify.add_argument("--snapshot", required=True)
    restore = commands.add_parser("restore", help="Restore to a new database path without overwriting.")
    restore.add_argument("--snapshot", required=True)
    restore.add_argument("--output-db", required=True)
    args = parser.parse_args(argv)
    try:
        if args.command == "create":
            result = create_snapshot(args.db, args.output)
        elif args.command == "verify":
            result = verify_snapshot(args.snapshot)
        else:
            result = restore_snapshot(args.snapshot, args.output_db)
        sys.stdout.write(json.dumps(result, ensure_ascii=False, sort_keys=True, indent=2) + "\n")
        return 0
    except (StateSnapshotError, OSError) as exc:
        print(f"state snapshot error: {type(exc).__name__}: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
