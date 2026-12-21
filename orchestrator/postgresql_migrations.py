"""Transactional PostgreSQL migration runner with immutable SHA-256 checksums.

Migrations are applied only through this runner. Each migration's SQL and its
checksum-ledger row commit in the same transaction under a global advisory lock.
"""
from __future__ import annotations

from dataclasses import dataclass
import hashlib
from pathlib import Path
import re
from typing import Any, Callable


_MIGRATION_FILE = re.compile(r"^(\d{4})_([a-z0-9_]+)\.sql$")


class MigrationError(RuntimeError):
    """Raised when a migration is malformed, incompatible, or has drifted."""


@dataclass(frozen=True)
class MigrationRecord:
    version: int
    migration_name: str
    checksum_sha256: str


class PostgreSQLMigrationRunner:
    """Apply ordered SQL migrations with checksum verification and serialization."""

    def __init__(
        self,
        connection_factory: Callable[[], Any],
        migration_dir: str | Path,
    ):
        if not callable(connection_factory):
            raise MigrationError("An explicit PostgreSQL connection factory is required.")
        if not isinstance(migration_dir, (str, Path)):
            raise MigrationError("migration_dir must be an explicit filesystem path.")
        self._connection_factory = connection_factory
        self.migration_dir = Path(migration_dir)

    def _migration_files(self) -> tuple[tuple[MigrationRecord, Path, str], ...]:
        if not self.migration_dir.is_dir():
            raise MigrationError("PostgreSQL migration directory does not exist.")
        items = []
        seen = set()
        for path in sorted(self.migration_dir.glob("*.sql")):
            match = _MIGRATION_FILE.fullmatch(path.name)
            if match is None:
                raise MigrationError(f"Invalid PostgreSQL migration filename: {path.name}")
            version = int(match.group(1))
            name = path.stem
            if version in seen:
                raise MigrationError("Duplicate PostgreSQL migration version.")
            seen.add(version)
            raw = path.read_bytes()
            try:
                source = raw.decode("utf-8")
            except UnicodeDecodeError as exc:
                raise MigrationError(f"Migration {name} is not valid UTF-8.") from exc
            checksum = hashlib.sha256(raw).hexdigest()
            record = MigrationRecord(version, name, checksum)
            items.append((record, path, source))
        if not items:
            raise MigrationError("No PostgreSQL migrations were found.")
        versions = [item[0].version for item in items]
        if versions != list(range(1, len(versions) + 1)):
            raise MigrationError("PostgreSQL migration versions must be contiguous from 0001.")
        return tuple(items)

    @staticmethod
    def _transaction_body(source: str, migration_name: str) -> str:
        lines = source.splitlines()
        begin = [i for i, line in enumerate(lines) if line.strip().upper() == "BEGIN;"]
        commit = [i for i, line in enumerate(lines) if line.strip().upper() == "COMMIT;"]
        if len(begin) != 1 or len(commit) != 1 or begin[0] >= commit[0]:
            raise MigrationError(
                f"Migration {migration_name} must contain exactly one outer BEGIN/COMMIT pair."
            )
        if any(line.strip() for line in lines[commit[0] + 1:]):
            raise MigrationError(f"Migration {migration_name} has SQL after COMMIT.")
        return "\n".join(lines[:begin[0]] + lines[begin[0] + 1:commit[0]]) + "\n"

    def apply_all(self) -> tuple[MigrationRecord, ...]:
        """Verify applied checksums and transactionally apply every missing version."""
        migrations = self._migration_files()
        known = {record.version: record for record, _, _ in migrations}
        applied_now = []
        for record, _, source in migrations:
            connection = None
            cursor = None
            try:
                connection = self._connection_factory()
                # The migration body and its checksum-ledger insert must share
                # one transaction. With autocommit enabled, the server can
                # commit the DDL batch before the ledger row is written.
                if getattr(connection, "autocommit", False):
                    raise MigrationError(
                        "PostgreSQL migration connections must have autocommit disabled."
                    )
                cursor = connection.cursor()
                cursor.execute("SELECT pg_advisory_xact_lock(%s,%s)", (731904221, 0))
                cursor.execute(
                    """CREATE TABLE IF NOT EXISTS schema_migrations (
                           version integer PRIMARY KEY CHECK (version > 0),
                           migration_name text NOT NULL UNIQUE,
                           checksum_sha256 char(64) NOT NULL
                               CHECK (checksum_sha256 ~ '^[0-9a-f]{64}$'),
                           applied_at timestamptz NOT NULL DEFAULT now()
                       )"""
                )
                cursor.execute(
                    """SELECT version,migration_name,checksum_sha256
                       FROM schema_migrations ORDER BY version"""
                )
                rows = cursor.fetchall()
                existing = {row[0]: (row[1], row[2].strip()) for row in rows}
                unknown = set(existing) - set(known)
                if unknown:
                    raise MigrationError(
                        f"Database contains migration versions absent from this build: {sorted(unknown)}"
                    )
                applied_versions = sorted(existing)
                if applied_versions != list(range(1, len(applied_versions) + 1)):
                    raise MigrationError(
                        "Database migration ledger has a version gap; refusing automatic repair."
                    )
                # Validate the complete applied prefix before applying any new
                # migration. A later version must never mask a missing earlier one.
                for version in applied_versions:
                    expected = known[version]
                    if existing[version] != (
                        expected.migration_name, expected.checksum_sha256
                    ):
                        raise MigrationError(
                            f"Migration {expected.migration_name} checksum or identity mismatch."
                        )
                previous = existing.get(record.version)
                if previous is not None:
                    connection.commit()
                    continue
                expected_next = len(applied_versions) + 1
                if record.version != expected_next:
                    raise MigrationError(
                        "Refusing to apply migrations out of order; ledger is not a valid prefix."
                    )

                body = self._transaction_body(source, record.migration_name)
                # psycopg 3's simple-query mode permits a trusted migration file
                # containing multiple statements to execute in this transaction.
                cursor.execute(body, prepare=False)
                cursor.execute(
                    """INSERT INTO schema_migrations(
                           version,migration_name,checksum_sha256
                       ) VALUES (%s,%s,%s)""",
                    (record.version, record.migration_name, record.checksum_sha256),
                )
                connection.commit()
                applied_now.append(record)
            except Exception as exc:
                if connection is not None:
                    try:
                        connection.rollback()
                    except Exception:
                        pass
                if isinstance(exc, MigrationError):
                    raise
                raise MigrationError(
                    f"Could not apply PostgreSQL migration {record.migration_name}: {type(exc).__name__}"
                ) from exc
            finally:
                if cursor is not None:
                    try:
                        cursor.close()
                    except Exception:
                        pass
                if connection is not None:
                    connection.close()
        return tuple(applied_now)
