"""Emit reproducible descriptors for the current Docker recovery SQLite schemas.

This probe creates disposable databases only. It never opens user data and never
performs Docker operations. Run it in the CI Python environment before designing
a legacy-schema migration.
"""
from __future__ import annotations

import hashlib
import json
import sqlite3
import sys
import tempfile
from pathlib import Path

# Direct script execution places scripts/, not the repository root, on sys.path.
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from orchestrator.docker_create_attempt_journal import (
    DockerCreateIntent,
    SQLiteDockerCreateAttemptJournal,
)
from orchestrator.docker_create_attempt_observations import (
    SQLiteDockerCreateObservationJournal,
)


def _quote_identifier(identifier: str) -> str:
    return '"' + identifier.replace('"', '""') + '"'


def schema_descriptor(connection: sqlite3.Connection) -> dict:
    objects = connection.execute(
        """
        SELECT type, name, tbl_name, sql
        FROM sqlite_master
        WHERE name NOT LIKE 'sqlite_%'
        ORDER BY type, name, tbl_name
        """
    ).fetchall()
    tables = {}
    for kind, name, _table_name, sql in objects:
        if kind != "table":
            continue
        quoted_table = _quote_identifier(name)
        indexes = []
        index_rows = connection.execute(
            f"PRAGMA index_list({quoted_table})"
        ).fetchall()
        for index in sorted(index_rows, key=lambda row: row[1]):
            index_name = index[1]
            quoted_index = _quote_identifier(index_name)
            indexes.append({
                "list": index[1:],  # omit PRAGMA sequence ordinal; retain name/unique/origin/partial.
                # xinfo includes expression/rowid slots, collation, sort order,
                # and whether each column participates in the index key.
                "columns": connection.execute(
                    f"PRAGMA index_xinfo({quoted_index})"
                ).fetchall(),
            })
        tables[name] = {
            "sql": sql,
            # xinfo also records generated and hidden columns omitted by table_info.
            "columns": connection.execute(
                f"PRAGMA table_xinfo({quoted_table})"
            ).fetchall(),
            "indexes": indexes,
            "foreign_keys": connection.execute(
                f"PRAGMA foreign_key_list({quoted_table})"
            ).fetchall(),
        }
    # table_list exposes SQLite's STRICT and WITHOUT ROWID flags directly;
    # retain these semantic properties rather than relying on SQL text alone.
    table_list = connection.execute("PRAGMA table_list").fetchall()
    payload = {
        "objects": [list(row) for row in objects],
        "table_list": sorted(
            [list(row) for row in table_list if not row[1].startswith("sqlite_")],
            key=lambda row: (row[0], row[1], row[2]),
        ),
        "tables": tables,
        "user_version": connection.execute("PRAGMA user_version").fetchone()[0],
        "application_id": connection.execute("PRAGMA application_id").fetchone()[0],
    }
    # Materialize sqlite3.Row objects as JSON-native lists before returning
    # the descriptor; the same plain payload is hashed and printed.
    payload = json.loads(json.dumps(payload, sort_keys=True, default=list))
    canonical = json.dumps(payload, sort_keys=True, separators=(",", ":"))
    return {
        "sha256": hashlib.sha256(canonical.encode("utf-8")).hexdigest(),
        "descriptor": payload,
    }


def verify_creation_order_invariance() -> str:
    """Prove canonical descriptors ignore table/index creation order."""
    schemas = (
        (
            "CREATE TABLE alpha (id INTEGER PRIMARY KEY, value TEXT NOT NULL)",
            "CREATE TABLE beta (id INTEGER PRIMARY KEY, alpha_id INTEGER REFERENCES alpha(id))",
        )
    )
    index_statements = (
        "CREATE INDEX alpha_value_idx ON alpha(value)",
        "CREATE INDEX beta_alpha_idx ON beta(alpha_id)",
    )
    descriptors = []
    for reverse in (False, True):
        with sqlite3.connect(":memory:") as connection:
            table_statements = schemas if not reverse else tuple(reversed(schemas))
            for statement in table_statements:
                connection.execute(statement)
            ordered_indexes = index_statements if not reverse else tuple(reversed(index_statements))
            for statement in ordered_indexes:
                connection.execute(statement)
            connection.execute("PRAGMA user_version=7")
            connection.execute("PRAGMA application_id=4242")
            descriptors.append(schema_descriptor(connection)["sha256"])
    if descriptors[0] != descriptors[1]:
        raise SystemExit(
            "Canonical schema descriptor depends on table/index creation order."
        )
    return descriptors[0]


def verify_semantic_schema_differences() -> dict:
    """Ensure the descriptor changes for meaningful schema differences."""
    variants = {
        "baseline": (
            "CREATE TABLE item (id INTEGER PRIMARY KEY, value TEXT NOT NULL)",
            "CREATE INDEX item_value_idx ON item(value)",
        ),
        "column_order": (
            "CREATE TABLE item (value TEXT NOT NULL, id INTEGER PRIMARY KEY)",
            "CREATE INDEX item_value_idx ON item(value)",
        ),
        "unique_index": (
            "CREATE TABLE item (id INTEGER PRIMARY KEY, value TEXT NOT NULL)",
            "CREATE UNIQUE INDEX item_value_idx ON item(value)",
        ),
        "check_constraint": (
            "CREATE TABLE item (id INTEGER PRIMARY KEY, value TEXT NOT NULL CHECK(length(value) > 0))",
            "CREATE INDEX item_value_idx ON item(value)",
        ),
        "partial_index": (
            "CREATE TABLE item (id INTEGER PRIMARY KEY, value TEXT NOT NULL)",
            "CREATE INDEX item_value_idx ON item(value) WHERE id > 0",
        ),
        "foreign_key": (
            "CREATE TABLE parent (id INTEGER PRIMARY KEY)",
            "CREATE TABLE item (id INTEGER PRIMARY KEY, parent_id INTEGER REFERENCES parent(id), value TEXT NOT NULL)",
            "CREATE INDEX item_value_idx ON item(value)",
        ),
        "trigger": (
            "CREATE TABLE item (id INTEGER PRIMARY KEY, value TEXT NOT NULL)",
            "CREATE INDEX item_value_idx ON item(value)",
            "CREATE TRIGGER item_no_delete BEFORE DELETE ON item BEGIN SELECT RAISE(ABORT, 'immutable'); END",
        ),
        "view": (
            "CREATE TABLE item (id INTEGER PRIMARY KEY, value TEXT NOT NULL)",
            "CREATE INDEX item_value_idx ON item(value)",
            "CREATE VIEW item_values AS SELECT value FROM item",
        ),
        "generated_column": (
            "CREATE TABLE item (id INTEGER PRIMARY KEY, value TEXT NOT NULL, value_length INTEGER GENERATED ALWAYS AS (length(value)) STORED)",
            "CREATE INDEX item_value_idx ON item(value)",
        ),
        "table_unique_constraint": (
            "CREATE TABLE item (id INTEGER PRIMARY KEY, value TEXT NOT NULL UNIQUE)",
            "CREATE INDEX item_value_idx ON item(value)",
        ),
        "strict_table": (
            "CREATE TABLE item (id INTEGER PRIMARY KEY, value TEXT NOT NULL) STRICT",
            "CREATE INDEX item_value_idx ON item(value)",
        ),
        "without_rowid": (
            "CREATE TABLE item (id TEXT PRIMARY KEY, value TEXT NOT NULL) WITHOUT ROWID",
            "CREATE INDEX item_value_idx ON item(value)",
        ),
    }
    fingerprints = {}
    for name, statements in variants.items():
        with sqlite3.connect(":memory:") as connection:
            for statement in statements:
                connection.execute(statement)
            fingerprints[name] = schema_descriptor(connection)["sha256"]
    if len(set(fingerprints.values())) != len(fingerprints):
        raise SystemExit(
            "Canonical schema descriptor failed to distinguish a meaningful schema change."
        )
    return fingerprints



def verify_sqlite_runtime_floor() -> str:
    """Fail closed when required table_list/STRICT metadata is unavailable."""
    if sqlite3.sqlite_version_info < (3, 37, 0):
        raise SystemExit(
            "SQLite >= 3.37.0 is required for PRAGMA table_list and STRICT schema checks; "
            f"found {sqlite3.sqlite_version}."
        )
    with sqlite3.connect(":memory:") as connection:
        connection.execute("PRAGMA table_list").fetchall()
    return sqlite3.sqlite_version


def verify_virtual_table_descriptor() -> dict:
    """Check virtual-table and shadow-table metadata when FTS5 is available."""
    with sqlite3.connect(":memory:") as connection:
        connection.execute(
            "CREATE TABLE ordinary_item (id INTEGER PRIMARY KEY, value TEXT)"
        )
        ordinary_fingerprint = schema_descriptor(connection)["sha256"]
        try:
            connection.execute(
                "CREATE VIRTUAL TABLE searchable_item USING fts5(value)"
            )
        except sqlite3.OperationalError as exc:
            if "no such module: fts5" not in str(exc).lower():
                raise
            return {
                "available": False,
                "skipped": "SQLite build does not provide FTS5",
            }

        descriptor = schema_descriptor(connection)
        objects = descriptor["descriptor"]["objects"]
        table_list = descriptor["descriptor"]["table_list"]
        virtual_names = {
            row[1] for row in table_list if row[2] == "virtual"
        }
        shadow_names = {
            row[1] for row in table_list if row[2] == "shadow"
        }
        expected_shadows = {
            "searchable_item_data",
            "searchable_item_idx",
            "searchable_item_content",
            "searchable_item_docsize",
            "searchable_item_config",
        }
        object_names = {row[1] for row in objects}
        if "searchable_item" not in virtual_names:
            raise SystemExit("FTS5 virtual table is missing from PRAGMA table_list.")
        if not expected_shadows.issubset(shadow_names):
            raise SystemExit("FTS5 shadow tables are missing from PRAGMA table_list.")
        if not expected_shadows.issubset(object_names):
            raise SystemExit("FTS5 shadow tables are missing from sqlite_master objects.")
        if descriptor["sha256"] == ordinary_fingerprint:
            raise SystemExit("Virtual-table schema did not change the descriptor.")
        return {
            "available": True,
            "pass": True,
            "virtual_table": "searchable_item",
            "shadow_tables": sorted(expected_shadows),
            "sha256": descriptor["sha256"],
        }


def verify_read_only(path: Path, expected_sha256: str) -> None:
    """Prove mode=ro permits inspection but rejects DDL without changing bytes."""
    before = hashlib.sha256(path.read_bytes()).hexdigest()
    uri = path.resolve().as_uri() + "?mode=ro"
    with sqlite3.connect(uri, uri=True) as connection:
        actual = schema_descriptor(connection)["sha256"]
        if actual != expected_sha256:
            raise SystemExit(f"Read-only descriptor mismatch for {path.name}.")
        try:
            connection.execute(
                'CREATE TABLE "__read_only_probe" (value INTEGER)'
            )
        except sqlite3.OperationalError as exc:
            if "readonly" not in str(exc).lower():
                raise SystemExit(
                    f"Read-only DDL failed for an unexpected reason: {exc}"
                ) from exc
        else:
            raise SystemExit("Read-only connection unexpectedly accepted DDL.")

    after = hashlib.sha256(path.read_bytes()).hexdigest()
    if before != after:
        raise SystemExit(f"Read-only inspection changed {path.name} bytes.")


def main() -> None:
    sqlite_runtime_floor = verify_sqlite_runtime_floor()
    virtual_table_probe = verify_virtual_table_descriptor()
    with tempfile.TemporaryDirectory(prefix="docker-recovery-schema-") as temp:
        root = Path(temp)
        primary_path = root / "primary.sqlite"
        supplemental_path = root / "supplemental.sqlite"
        intent = DockerCreateIntent(
            attempt_id="a" * 32,
            daemon_id="daemon-pinned-001",
            execution_id="task-001",
            task_id="task-001",
            worker_id="worker-a",
            lease_generation=3,
            worker_registration_generation=7,
            invocation_fingerprint="b" * 64,
            created_at=100,
        )
        with SQLiteDockerCreateAttemptJournal(primary_path) as primary:
            primary_empty = schema_descriptor(primary._db)
            primary.record_intent(intent)
            primary.record_resolution(
                intent.attempt_id,
                candidate_ids=("c" * 64,),
                inventory_complete=True,
                observed_daemon_id="daemon-pinned-001",
                resolved_at=101,
            )
            primary_populated = schema_descriptor(primary._db)

        with SQLiteDockerCreateAttemptJournal(primary_path) as primary:
            with SQLiteDockerCreateObservationJournal(supplemental_path) as supplemental:
                supplemental_empty = schema_descriptor(supplemental._db)
                supplemental.append_observation(
                    primary,
                    intent.attempt_id,
                    observation_id="1" * 32,
                    candidate_ids=("c" * 64,),
                    inventory_complete=True,
                    observed_daemon_id="daemon-pinned-001",
                    observed_at=101,
                    source="resolver",
                )
                supplemental_populated = schema_descriptor(supplemental._db)

        if primary_empty["sha256"] != primary_populated["sha256"]:
            raise SystemExit("Primary schema changed after inserting fixture rows.")
        if supplemental_empty["sha256"] != supplemental_populated["sha256"]:
            raise SystemExit("Supplemental schema changed after inserting fixture rows.")

        # Use only disposable fixture files. This is a probe of SQLite's read-only
        # URI mode, not a migration preflight against a user's database.
        verify_read_only(primary_path, primary_populated["sha256"])
        verify_read_only(supplemental_path, supplemental_populated["sha256"])

        with sqlite3.connect(":memory:") as probe:
            sqlite_source_id = probe.execute("SELECT sqlite_source_id()").fetchone()[0]
        creation_order_fingerprint = verify_creation_order_invariance()
        semantic_fingerprints = verify_semantic_schema_differences()
        print(json.dumps({
            "python_version": sys.version,
            "creation_order_invariance": {
                "pass": True,
                "sha256": creation_order_fingerprint,
            },
            "semantic_schema_differences": {
                "pass": True,
                "sha256_by_variant": semantic_fingerprints,
            },
            "sqlite_version": sqlite3.sqlite_version,
            "sqlite_runtime_floor": {"required": "3.37.0", "actual": sqlite_runtime_floor, "pass": True},
            "virtual_table_descriptor": virtual_table_probe,
            "sqlite_source_id": sqlite_source_id,
            "primary_empty": primary_empty,
            "primary_populated": primary_populated,
            "supplemental_empty": supplemental_empty,
            "supplemental_populated": supplemental_populated,
            "read_only_preflight": {
                "primary": "pass",
                "supplemental": "pass",
                "ddl_rejected": True,
                "database_bytes_unchanged": True,
            },
            "row_counts": {
                "primary_intents": 1,
                "primary_resolutions": 1,
                "supplemental_observations": 1,
            },
        }, sort_keys=True, indent=2))


if __name__ == "__main__":
    main()
