"""Standalone read-only SQLite schema preflight.

This module never initializes, migrates, or changes journal settings. It is
intended for diagnostics and exact descriptor comparison only; a later
migration must revalidate under BEGIN IMMEDIATE on its own write connection.
"""
from __future__ import annotations

from dataclasses import dataclass
import hashlib
import json
from pathlib import Path
import sqlite3


class SQLiteSchemaPreflightError(RuntimeError):
    """Raised when a read-only schema inspection cannot be trusted."""


@dataclass(frozen=True)
class SQLiteSchemaPreflight:
    database_path: str
    sqlite_version: str
    sqlite_source_id: str
    schema_sha256: str
    descriptor: dict


def _quote_identifier(identifier: str) -> str:
    return '"' + identifier.replace('"', '""') + '"'


def _schema_descriptor(connection: sqlite3.Connection) -> tuple[str, dict]:
    objects = connection.execute(
        """
        SELECT type, name, tbl_name, sql
        FROM sqlite_master
        WHERE name NOT LIKE 'sqlite_%'
        ORDER BY type, name, tbl_name
        """
    ).fetchall()
    tables: dict[str, dict] = {}
    for kind, name, _table_name, _sql in objects:
        if kind != "table":
            continue
        quoted_table = _quote_identifier(name)
        indexes = []
        for index in sorted(
            connection.execute(f"PRAGMA index_list({quoted_table})").fetchall(),
            key=lambda row: row[1],
        ):
            index_name = index[1]
            quoted_index = _quote_identifier(index_name)
            indexes.append({
                "list": list(index[1:]),
                "columns": [
                    list(row) for row in connection.execute(
                        f"PRAGMA index_xinfo({quoted_index})"
                    ).fetchall()
                ],
            })
        tables[name] = {
            "columns": [
                list(row) for row in connection.execute(
                    f"PRAGMA table_xinfo({quoted_table})"
                ).fetchall()
            ],
            "indexes": indexes,
            "foreign_keys": [
                list(row) for row in connection.execute(
                    f"PRAGMA foreign_key_list({quoted_table})"
                ).fetchall()
            ],
        }
    table_list = connection.execute("PRAGMA table_list").fetchall()
    payload = {
        "objects": [list(row) for row in objects],
        "table_list": sorted(
            [list(row) for row in table_list if not row[1].startswith("sqlite_")],
            key=lambda row: (row[0], row[1], row[2]),
        ),
        "tables": tables,
        "user_version": connection.execute(
            "PRAGMA user_version"
        ).fetchone()[0],
        "application_id": connection.execute(
            "PRAGMA application_id"
        ).fetchone()[0],
    }
    canonical_payload = json.loads(json.dumps(payload, sort_keys=True))
    canonical = json.dumps(
        canonical_payload, sort_keys=True, separators=(",", ":")
    ).encode("utf-8")
    return hashlib.sha256(canonical).hexdigest(), canonical_payload


def inspect_sqlite_schema_read_only(
    db_path: str | Path,
    *,
    expected_sha256: str | None = None,
) -> SQLiteSchemaPreflight:
    """Inspect an existing SQLite file without creating or mutating it.

    If expected_sha256 is supplied, any schema mismatch fails closed. This
    function deliberately does not embed production/legacy allowlists.
    """
    if not isinstance(db_path, (str, Path)) or not str(db_path).strip():
        raise SQLiteSchemaPreflightError("An explicit database path is required.")
    if expected_sha256 is not None and (
        not isinstance(expected_sha256, str)
        or len(expected_sha256) != 64
        or any(char not in "0123456789abcdef" for char in expected_sha256)
    ):
        raise SQLiteSchemaPreflightError("expected_sha256 must be a lowercase SHA-256 digest.")

    path = Path(db_path).expanduser().resolve()
    if not path.is_file():
        raise SQLiteSchemaPreflightError("Database file does not exist; read-only preflight will not create it.")
    if sqlite3.sqlite_version_info < (3, 37, 0):
        raise SQLiteSchemaPreflightError(
            f"SQLite >= 3.37.0 is required; found {sqlite3.sqlite_version}."
        )

    connection = None
    try:
        connection = sqlite3.connect(
            path.as_uri() + "?mode=ro",
            uri=True,
            timeout=10,
            isolation_level=None,
        )
        connection.row_factory = sqlite3.Row
        connection.execute("PRAGMA query_only=ON")
        integrity = connection.execute("PRAGMA integrity_check").fetchall()
        if len(integrity) != 1 or integrity[0][0] != "ok":
            raise SQLiteSchemaPreflightError("SQLite integrity_check failed.")
        foreign_key_errors = connection.execute("PRAGMA foreign_key_check").fetchall()
        if foreign_key_errors:
            raise SQLiteSchemaPreflightError("SQLite foreign_key_check found violations.")
        digest, descriptor = _schema_descriptor(connection)
        if expected_sha256 is not None and digest != expected_sha256:
            raise SQLiteSchemaPreflightError(
                f"SQLite schema fingerprint mismatch: expected {expected_sha256}, found {digest}."
            )
        source_id = connection.execute("SELECT sqlite_source_id()").fetchone()[0]
        return SQLiteSchemaPreflight(
            database_path=str(path),
            sqlite_version=sqlite3.sqlite_version,
            sqlite_source_id=source_id,
            schema_sha256=digest,
            descriptor=descriptor,
        )
    except SQLiteSchemaPreflightError:
        raise
    except (OSError, sqlite3.Error, ValueError, TypeError) as exc:
        raise SQLiteSchemaPreflightError(
            f"Read-only SQLite schema inspection failed: {exc}"
        ) from exc
    finally:
        if connection is not None:
            connection.close()
