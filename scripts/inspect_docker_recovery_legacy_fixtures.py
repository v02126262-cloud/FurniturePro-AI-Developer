"""Build disposable fixtures from the historical Docker journal schema snapshots.

These are repository-history fixtures, not a claim that every snapshot was
released or deployed. The script never opens user databases or calls Docker.
"""
from __future__ import annotations

import hashlib
import json
import sqlite3
import sys
import tempfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from scripts.inspect_docker_recovery_schema import schema_descriptor, verify_read_only


PRIMARY_TABLES = (
    """
    CREATE TABLE docker_create_attempts (
        attempt_id TEXT PRIMARY KEY,
        daemon_id TEXT NOT NULL,
        execution_id TEXT NOT NULL,
        task_id TEXT NOT NULL,
        worker_id TEXT NOT NULL,
        lease_generation INTEGER NOT NULL CHECK(lease_generation >= 1),
        worker_registration_generation INTEGER NOT NULL CHECK(worker_registration_generation >= 1),
        invocation_fingerprint TEXT NOT NULL,
        created_at INTEGER NOT NULL
    )
    """,
    """
    CREATE TABLE docker_create_attempt_resolutions (
        attempt_id TEXT PRIMARY KEY REFERENCES docker_create_attempts(attempt_id),
        status TEXT NOT NULL CHECK(status IN ('matched','not_found','ambiguous')),
        container_id TEXT,
        candidate_ids_json TEXT NOT NULL,
        inventory_complete INTEGER NOT NULL CHECK(inventory_complete IN (0,1)),
        observed_daemon_id TEXT NOT NULL,
        resolved_at INTEGER NOT NULL
    )
    """,
)

PRIMARY_RESOLUTION_TRIGGERS = (
    """
    CREATE TRIGGER docker_create_attempt_resolutions_no_update
    BEFORE UPDATE ON docker_create_attempt_resolutions
    BEGIN SELECT RAISE(ABORT, 'create attempt resolutions are immutable'); END
    """,
    """
    CREATE TRIGGER docker_create_attempt_resolutions_no_delete
    BEFORE DELETE ON docker_create_attempt_resolutions
    BEGIN SELECT RAISE(ABORT, 'create attempt resolutions are immutable'); END
    """,
)

PRIMARY_INTENT_TRIGGERS = (
    """
    CREATE TRIGGER docker_create_attempts_no_update
    BEFORE UPDATE ON docker_create_attempts
    BEGIN SELECT RAISE(ABORT, 'create attempt intents are immutable'); END
    """,
    """
    CREATE TRIGGER docker_create_attempts_no_delete
    BEFORE DELETE ON docker_create_attempts
    BEGIN SELECT RAISE(ABORT, 'create attempt intents are immutable'); END
    """,
)

# Test-owned fingerprints for the exact embedded historical source-snapshot DDL.
# These detect accidental fixture drift; they are NOT production migration allowlists.
EXPECTED_HISTORICAL_FIXTURE_SHA256 = {
    "primary_p0": "9435b673739b1b3dc27fd72552dc85368a282d05f7ce26bbd9882689f9680bca",
    "primary_p1": "ec94481b07e261f293c98f1fb024ca7b01304d071fe502f8afd79f1e1fe8b515",
    "supplemental_s0": "14e0dd9f06c666256875432df952c3ab720eae65228f67757458794a543590a7",
}


SUPPLEMENTAL_SCHEMA = (
    """
    CREATE TABLE docker_create_attempt_observations (
        observation_id TEXT PRIMARY KEY,
        attempt_id TEXT NOT NULL,
        status TEXT NOT NULL CHECK(status IN ('matched','not_found','ambiguous')),
        candidate_ids_json TEXT NOT NULL,
        inventory_complete INTEGER NOT NULL CHECK(inventory_complete IN (0,1)),
        observed_daemon_id TEXT NOT NULL,
        observed_at INTEGER NOT NULL,
        source TEXT NOT NULL CHECK(source IN ('resolver','operator','reconciler')),
        reason TEXT NOT NULL,
        evidence_sha256 TEXT NOT NULL CHECK(length(evidence_sha256)=64)
    )
    """,
    """
    CREATE TRIGGER docker_create_attempt_observations_no_update
    BEFORE UPDATE ON docker_create_attempt_observations
    BEGIN SELECT RAISE(ABORT, 'recovery observations are immutable'); END
    """,
    """
    CREATE TRIGGER docker_create_attempt_observations_no_delete
    BEFORE DELETE ON docker_create_attempt_observations
    BEGIN SELECT RAISE(ABORT, 'recovery observations are immutable'); END
    """,
)


def build_primary(path: Path, *, intent_triggers: bool) -> dict:
    with sqlite3.connect(path) as connection:
        connection.execute("PRAGMA foreign_keys=ON")
        for statement in PRIMARY_TABLES + PRIMARY_RESOLUTION_TRIGGERS:
            connection.execute(statement)
        if intent_triggers:
            for statement in PRIMARY_INTENT_TRIGGERS:
                connection.execute(statement)
        connection.execute(
            """
            INSERT INTO docker_create_attempts VALUES
            (?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            ("a" * 32, "daemon-pinned-001", "exec-001", "task-001",
             "worker-a", 3, 7, "b" * 64, 100),
        )
        connection.execute(
            """
            INSERT INTO docker_create_attempt_resolutions VALUES
            (?, ?, ?, ?, ?, ?, ?)
            """,
            ("a" * 32, "matched", "c" * 64, json.dumps(["c" * 64], separators=(",", ":")),
             1, "daemon-pinned-001", 101),
        )
        connection.commit()
        return schema_descriptor(connection)


def _observation_evidence() -> dict:
    return {
        "observation_id": "1" * 32,
        "attempt_id": "a" * 32,
        "status": "matched",
        "candidate_ids": ["c" * 64],
        "inventory_complete": True,
        "observed_daemon_id": "daemon-pinned-001",
        "observed_at": 101,
        "source": "resolver",
        "reason": "",
    }


def _observation_digest(evidence: dict) -> str:
    canonical = json.dumps(evidence, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def build_supplemental(path: Path) -> dict:
    evidence = _observation_evidence()
    with sqlite3.connect(path) as connection:
        for statement in SUPPLEMENTAL_SCHEMA:
            connection.execute(statement)
        connection.execute(
            """
            INSERT INTO docker_create_attempt_observations VALUES
            (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                evidence["observation_id"], evidence["attempt_id"], evidence["status"],
                json.dumps(evidence["candidate_ids"], separators=(",", ":")),
                int(evidence["inventory_complete"]), evidence["observed_daemon_id"],
                evidence["observed_at"], evidence["source"], evidence["reason"],
                _observation_digest(evidence),
            ),
        )
        connection.commit()
        return schema_descriptor(connection)


def _assert_immutable(
    connection: sqlite3.Connection,
    statement: str,
    expected_fragment: str,
    parameters: tuple[object, ...] = (),
) -> None:
    connection.execute("SAVEPOINT immutability_probe")
    try:
        try:
            connection.execute(statement, parameters)
        except sqlite3.IntegrityError as exc:
            if expected_fragment not in str(exc):
                raise SystemExit(f"Unexpected immutable-trigger error: {exc}") from exc
        else:
            raise SystemExit(f"Expected immutable trigger to reject: {statement}")
    finally:
        connection.execute("ROLLBACK TO immutability_probe")
        connection.execute("RELEASE immutability_probe")


def verify_primary_fixture(path: Path, *, intent_triggers: bool, expected_sha256: str) -> None:
    with sqlite3.connect(path) as connection:
        connection.row_factory = sqlite3.Row
        connection.execute("PRAGMA foreign_keys=ON")
        descriptor = schema_descriptor(connection)
        if descriptor["sha256"] != expected_sha256:
            raise SystemExit(f"Primary schema changed after reopen: {path.name}")
        intent = connection.execute(
            "SELECT * FROM docker_create_attempts WHERE attempt_id=?", ("a" * 32,)
        ).fetchone()
        resolution = connection.execute(
            "SELECT * FROM docker_create_attempt_resolutions WHERE attempt_id=?", ("a" * 32,)
        ).fetchone()
        if intent is None or intent["created_at"] != 100:
            raise SystemExit(f"Primary intent fixture was not preserved: {path.name}")
        if resolution is None or resolution["resolved_at"] != 101:
            raise SystemExit(f"Primary resolution fixture was not preserved: {path.name}")
        if connection.execute("PRAGMA foreign_key_check").fetchall():
            raise SystemExit(f"Primary fixture has a foreign-key violation: {path.name}")
        _assert_immutable(
            connection,
            "UPDATE docker_create_attempt_resolutions SET resolved_at=? WHERE attempt_id=?",
            "create attempt resolutions are immutable",
            (102, "a" * 32),
        )
        _assert_immutable(
            connection,
            "DELETE FROM docker_create_attempt_resolutions WHERE attempt_id=?",
            "create attempt resolutions are immutable",
            ("a" * 32,),
        )
        if intent_triggers:
            _assert_immutable(
                connection,
                "UPDATE docker_create_attempts SET created_at=? WHERE attempt_id=?",
                "create attempt intents are immutable",
                (102, "a" * 32),
            )
            _assert_immutable(
                connection,
                "DELETE FROM docker_create_attempts WHERE attempt_id=?",
                "create attempt intents are immutable",
                ("a" * 32,),
            )


def verify_supplemental_fixture(path: Path, expected_sha256: str) -> None:
    with sqlite3.connect(path) as connection:
        descriptor = schema_descriptor(connection)
        if descriptor["sha256"] != expected_sha256:
            raise SystemExit("Supplemental schema changed after reopen.")
        row = connection.execute(
            "SELECT * FROM docker_create_attempt_observations WHERE observation_id=?",
            ("1" * 32,),
        ).fetchone()
        if row is None:
            raise SystemExit("Supplemental observation fixture was not preserved.")
        try:
            candidate_ids = json.loads(row[3])
        except (TypeError, ValueError) as exc:
            raise SystemExit("Supplemental candidate evidence is malformed.") from exc
        evidence = {
            "observation_id": row[0],
            "attempt_id": row[1],
            "status": row[2],
            "candidate_ids": candidate_ids,
            "inventory_complete": bool(row[4]),
            "observed_daemon_id": row[5],
            "observed_at": row[6],
            "source": row[7],
            "reason": row[8],
        }
        if evidence != _observation_evidence() or _observation_digest(evidence) != row[9]:
            raise SystemExit("Supplemental observation evidence digest or payload is invalid.")
        _assert_immutable(
            connection,
            "UPDATE docker_create_attempt_observations SET observed_at=? WHERE observation_id=?",
            "recovery observations are immutable",
            (102, "1" * 32),
        )
        _assert_immutable(
            connection,
            "DELETE FROM docker_create_attempt_observations WHERE observation_id=?",
            "recovery observations are immutable",
            ("1" * 32,),
        )


HISTORICAL_SOURCE_BLOBS = {
    "primary_p0": (
        "7402b98e036aafd3ca641b7571c52580437f6cd9",
        "orchestrator/docker_create_attempt_journal.py",
        "0ae20cb7b81d7bb37f46f9b302f5a18502d4fb2b",
    ),
    "primary_p1": (
        "251b0eab134475895fead1eb8da54b5e3890cdc2",
        "orchestrator/docker_create_attempt_journal.py",
        "893eb80e7103a8b604c4b5cc869d154a7107882e",
    ),
    "supplemental_s0": (
        "f4c62ee745c59871e52cc897a9c545d591e3ff38",
        "orchestrator/docker_create_attempt_observations.py",
        "e4a926e31fde17cc2370e8e85c61f04d5745626c",
    ),
}


def verify_historical_source_blobs() -> dict:
    """Verify fixture provenance refs resolve to the reviewed Git source blobs."""
    import subprocess

    verified = {}
    for name, (commit, path, expected_blob) in HISTORICAL_SOURCE_BLOBS.items():
        result = subprocess.run(
            ["git", "rev-parse", f"{commit}:{path}"],
            check=False,
            capture_output=True,
            text=True,
        )
        actual_blob = result.stdout.strip()
        if result.returncode != 0 or actual_blob != expected_blob:
            raise SystemExit(
                f"Historical source blob mismatch for {name}: "
                f"expected {expected_blob}, got {actual_blob or result.stderr.strip()}"
            )
        verified[name] = {"commit": commit, "path": path, "blob": actual_blob}
    return verified


def main() -> None:
    verified_source_blobs = verify_historical_source_blobs()
    with tempfile.TemporaryDirectory(prefix="docker-recovery-legacy-") as temp:
        root = Path(temp)
        primary_p0 = root / "primary-p0.sqlite"
        primary_p1 = root / "primary-p1.sqlite"
        supplemental_s0 = root / "supplemental-s0.sqlite"

        p0 = build_primary(primary_p0, intent_triggers=False)
        p1 = build_primary(primary_p1, intent_triggers=True)
        s0 = build_supplemental(supplemental_s0)

        if p0["sha256"] == p1["sha256"]:
            raise SystemExit("Primary P0 and P1 must have distinct schema fingerprints.")
        actual_fingerprints = {
            "primary_p0": p0["sha256"],
            "primary_p1": p1["sha256"],
            "supplemental_s0": s0["sha256"],
        }
        if actual_fingerprints != EXPECTED_HISTORICAL_FIXTURE_SHA256:
            raise SystemExit(
                "Historical fixture fingerprint drift: "
                + json.dumps(actual_fingerprints, sort_keys=True)
            )

        verify_primary_fixture(primary_p0, intent_triggers=False, expected_sha256=p0["sha256"])
        verify_primary_fixture(primary_p1, intent_triggers=True, expected_sha256=p1["sha256"])
        verify_supplemental_fixture(supplemental_s0, s0["sha256"])

        verify_read_only(primary_p0, p0["sha256"])
        verify_read_only(primary_p1, p1["sha256"])
        verify_read_only(supplemental_s0, s0["sha256"])

        print(json.dumps({
            "fixture_source_commits": verified_source_blobs,
            "fixtures": {
                "primary_p0": p0,
                "primary_p1": p1,
                "supplemental_s0": s0,
            },
            "checks": {
                "primary_generations_have_distinct_fingerprints": True,
                "read_only_ddl_rejected": True,
                "database_bytes_unchanged": True,
                "rows_preserved_after_reopen": True,
                "immutable_triggers_enforced": True,
                "primary_foreign_keys_valid": True,
            },
            "warning": (
                "Historical source snapshots only; not a production allowlist. "
                "No user database or Docker daemon was accessed."
            ),
        }, sort_keys=True, indent=2))


if __name__ == "__main__":
    main()
