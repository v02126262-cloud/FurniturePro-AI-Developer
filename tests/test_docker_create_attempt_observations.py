import sqlite3
import tempfile
import unittest
from pathlib import Path

from scripts.inspect_docker_recovery_legacy_fixtures import build_supplemental
from orchestrator.sqlite_schema_preflight import inspect_sqlite_schema_read_only

from orchestrator.docker_create_attempt_journal import (
    DockerCreateIntent,
    SQLiteDockerCreateAttemptJournal,
)
from orchestrator.docker_create_attempt_observations import (
    DockerCreateObservationError,
    SQLiteDockerCreateObservationJournal,
)


class DockerCreateAttemptObservationTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        root = Path(self.temp.name)
        self.base_path = root / "attempts.sqlite"
        self.observation_path = root / "observations.sqlite"
        self.intent = DockerCreateIntent(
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
        self.base = SQLiteDockerCreateAttemptJournal(self.base_path)
        self.base.record_intent(self.intent)
        self.journal = SQLiteDockerCreateObservationJournal(self.observation_path)

    def tearDown(self):
        if self.journal is not None:
            self.journal.close()
        self.base.close()
        self.temp.cleanup()

    def append(self, *, observation_id="1" * 32, candidate_ids=(),
               complete=True, daemon="daemon-pinned-001", at=101,
               source="resolver", reason="", force_ambiguous=False):
        return self.journal.append_observation(
            self.base, self.intent.attempt_id,
            observation_id=observation_id, candidate_ids=candidate_ids,
            inventory_complete=complete, observed_daemon_id=daemon,
            observed_at=at, source=source, reason=reason,
            force_ambiguous=force_ambiguous,
        )

    def test_historical_s0_read_only_open_accepts_schema_without_mutation(self):
        fixture_path = Path(self.temp.name) / "historical-s0.sqlite"
        build_supplemental(fixture_path)
        before_bytes = fixture_path.read_bytes()
        before_schema = inspect_sqlite_schema_read_only(fixture_path)

        with SQLiteDockerCreateObservationJournal(
            fixture_path, read_only=True
        ) as journal:
            observations = journal.list_observations("a" * 32)
            self.assertEqual(len(observations), 1)
            self.assertEqual(observations[0].observation_id, "1" * 32)
            self.assertEqual(observations[0].status, "matched")
            self.assertEqual(observations[0].candidate_ids, ("c" * 64,))

        after_schema = inspect_sqlite_schema_read_only(fixture_path)
        self.assertEqual(after_schema.schema_sha256, before_schema.schema_sha256)
        self.assertEqual(fixture_path.read_bytes(), before_bytes)

    def test_historical_s0_write_open_preserves_observation_and_schema(self):
        fixture_path = Path(self.temp.name) / "historical-s0-write.sqlite"
        build_supplemental(fixture_path)
        before_schema = inspect_sqlite_schema_read_only(fixture_path)

        with SQLiteDockerCreateObservationJournal(fixture_path) as journal:
            observations = journal.list_observations("a" * 32)
            self.assertEqual(len(observations), 1)
            self.assertEqual(observations[0].observation_id, "1" * 32)
            self.assertEqual(observations[0].status, "matched")
            self.assertEqual(observations[0].candidate_ids, ("c" * 64,))

        after_schema = inspect_sqlite_schema_read_only(fixture_path)
        self.assertEqual(after_schema.schema_sha256, before_schema.schema_sha256)
        with sqlite3.connect(fixture_path) as connection:
            rows = connection.execute(
                "SELECT observation_id, attempt_id, status, candidate_ids_json, "
                "inventory_complete, observed_daemon_id, observed_at, source, reason, "
                "evidence_sha256 FROM docker_create_attempt_observations"
            ).fetchall()
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0][0], "1" * 32)
        self.assertEqual(rows[0][1], "a" * 32)
        self.assertEqual(rows[0][2], "matched")

    def test_read_only_open_validates_without_mutation_and_blocks_writes(self):
        self.journal.close()
        before = self.observation_path.read_bytes()
        with SQLiteDockerCreateObservationJournal(
            self.observation_path, read_only=True
        ) as journal:
            self.assertEqual(journal.list_observations(self.intent.attempt_id), ())
            with self.assertRaises(sqlite3.OperationalError):
                journal.append_observation(
                    self.base, self.intent.attempt_id,
                    observation_id="9" * 32, candidate_ids=(),
                    inventory_complete=True, observed_daemon_id="daemon-pinned-001",
                    observed_at=101, source="resolver",
                )
        self.assertEqual(self.observation_path.read_bytes(), before)
        self.journal = SQLiteDockerCreateObservationJournal(self.observation_path)

    def test_read_only_open_with_active_wal_does_not_change_wal_contents(self):
        self.journal.close()
        writer = sqlite3.connect(self.observation_path)
        try:
            self.assertEqual(writer.execute("PRAGMA journal_mode=WAL").fetchone()[0], "wal")
            writer.execute("PRAGMA wal_autocheckpoint=0")

            with SQLiteDockerCreateObservationJournal(self.observation_path) as journal:
                journal.append_observation(
                    self.base, self.intent.attempt_id,
                    observation_id="a" * 32, candidate_ids=(),
                    inventory_complete=True, observed_daemon_id="daemon-pinned-001",
                    observed_at=101, source="resolver",
                )

            wal_path = Path(str(self.observation_path) + "-wal")
            shm_path = Path(str(self.observation_path) + "-shm")
            self.assertTrue(wal_path.exists())
            self.assertTrue(shm_path.exists())
            wal_before = wal_path.read_bytes()

            with SQLiteDockerCreateObservationJournal(
                self.observation_path, read_only=True
            ) as journal:
                observations = journal.list_observations(self.intent.attempt_id)
                self.assertEqual(len(observations), 1)
                self.assertEqual(observations[0].observation_id, "a" * 32)
                with self.assertRaises(sqlite3.OperationalError):
                    journal._db.execute(
                        "DELETE FROM docker_create_attempt_observations"
                    )

            self.assertEqual(wal_path.read_bytes(), wal_before)
            self.assertTrue(wal_path.exists())
            self.assertTrue(shm_path.exists())
        finally:
            writer.close()
        self.journal = SQLiteDockerCreateObservationJournal(self.observation_path)

    def test_read_only_open_rejects_partial_schema_without_mutation(self):
        partial = Path(self.temp.name) / "read-only-partial.sqlite"
        with sqlite3.connect(partial) as connection:
            connection.execute("CREATE TABLE unrelated (value INTEGER)")
        before = partial.read_bytes()
        with self.assertRaisesRegex(
            DockerCreateObservationError, "unexpected schema objects"
        ):
            SQLiteDockerCreateObservationJournal(partial, read_only=True)
        self.assertEqual(partial.read_bytes(), before)

    def test_ambiguous_first_observation_can_be_followed_by_later_match(self):
        first = self.append(complete=False, at=101, force_ambiguous=True)
        second = self.append(
            observation_id="2" * 32, candidate_ids=("c" * 64,),
            complete=True, at=102,
        )
        self.assertEqual(first.status, "ambiguous")
        self.assertEqual(second.status, "matched")
        self.assertEqual(
            self.journal.list_observations(self.intent.attempt_id),
            (first, second),
        )

    def test_not_found_observation_is_preserved_when_later_match_appears(self):
        first = self.append(at=101)
        second = self.append(
            observation_id="2" * 32, candidate_ids=("c" * 64,), at=102,
        )
        self.assertEqual(first.status, "not_found")
        self.assertEqual(second.status, "matched")
        self.assertEqual(len(self.journal.list_observations(self.intent.attempt_id)), 2)

    def test_exact_observation_replay_is_idempotent(self):
        first = self.append(complete=False, force_ambiguous=True)
        replay = self.append(complete=False, force_ambiguous=True)
        self.assertEqual(first, replay)
        self.assertEqual(len(self.journal.list_observations(self.intent.attempt_id)), 1)

    def test_startup_rejects_non_sqlite_corrupt_observation_database(self):
        corrupt_path = Path(self.temp.name) / "corrupt-observations.sqlite"
        corrupt_path.write_bytes(b"not a sqlite database")
        with self.assertRaises(sqlite3.DatabaseError):
            SQLiteDockerCreateObservationJournal(corrupt_path)

    def test_rejected_partial_schema_does_not_change_journal_mode(self):
        partial_path = Path(self.temp.name) / "partial-observations.sqlite"
        with sqlite3.connect(partial_path) as connection:
            connection.execute("CREATE TABLE unrelated (value INTEGER)")
            self.assertEqual(connection.execute("PRAGMA journal_mode").fetchone()[0], "delete")
        with self.assertRaisesRegex(DockerCreateObservationError, "unexpected schema objects"):
            SQLiteDockerCreateObservationJournal(partial_path)
        with sqlite3.connect(partial_path) as connection:
            self.assertEqual(connection.execute("PRAGMA journal_mode").fetchone()[0], "delete")
            self.assertEqual(
                connection.execute(
                    "SELECT name FROM sqlite_master WHERE type='table' AND name='unrelated'"
                ).fetchone()[0],
                "unrelated",
            )

    def test_startup_rejects_replaced_immutable_trigger(self):
        self.journal.close()
        with sqlite3.connect(self.observation_path) as connection:
            connection.execute(
                "DROP TRIGGER docker_create_attempt_observations_no_update"
            )
            connection.execute("""
                CREATE TRIGGER docker_create_attempt_observations_no_update
                BEFORE UPDATE ON docker_create_attempt_observations
                BEGIN SELECT 1; END
            """)
        with self.assertRaisesRegex(
            DockerCreateObservationError, "trigger definition is invalid"
        ):
            SQLiteDockerCreateObservationJournal(self.observation_path)
        self.journal = None

    def test_replaced_immutable_trigger_rejection_does_not_mutate_database(self):
        self.journal.close()
        self.journal = None
        with sqlite3.connect(self.observation_path) as connection:
            connection.execute(
                "DROP TRIGGER docker_create_attempt_observations_no_update"
            )
            connection.execute("""
                CREATE TRIGGER docker_create_attempt_observations_no_update
                BEFORE UPDATE ON docker_create_attempt_observations
                BEGIN SELECT 1; END
            """)
        before_bytes = self.observation_path.read_bytes()
        before_schema = inspect_sqlite_schema_read_only(self.observation_path)

        with self.assertRaisesRegex(
            DockerCreateObservationError, "trigger definition is invalid"
        ):
            SQLiteDockerCreateObservationJournal(self.observation_path)

        after_schema = inspect_sqlite_schema_read_only(self.observation_path)
        self.assertEqual(after_schema.schema_sha256, before_schema.schema_sha256)
        self.assertEqual(self.observation_path.read_bytes(), before_bytes)

    def test_observation_id_conflict_fails_closed(self):
        self.append()
        with self.assertRaisesRegex(DockerCreateObservationError, "different evidence"):
            self.append(candidate_ids=("c" * 64,))

    def test_observation_rows_are_immutable(self):
        self.append()
        with self.assertRaisesRegex(sqlite3.IntegrityError, "immutable"):
            self.journal._db.execute(
                "UPDATE docker_create_attempt_observations SET reason='rewritten' "
                "WHERE observation_id=?", ("1" * 32,),
            )
        with self.assertRaisesRegex(sqlite3.IntegrityError, "immutable"):
            self.journal._db.execute(
                "DELETE FROM docker_create_attempt_observations WHERE observation_id=?",
                ("1" * 32,),
            )

    def test_daemon_change_and_partial_inventory_are_ambiguous(self):
        changed = self.append(daemon="other-daemon")
        partial = self.append(
            observation_id="2" * 32, candidate_ids=("c" * 64,),
            complete=False, at=102,
        )
        self.assertEqual(changed.status, "ambiguous")
        self.assertEqual(partial.status, "ambiguous")

    def test_multiple_candidates_are_ambiguous(self):
        result = self.append(candidate_ids=("c" * 64, "d" * 64))
        self.assertEqual(result.status, "ambiguous")

    def test_observation_requires_existing_intent(self):
        with SQLiteDockerCreateAttemptJournal(self.temp.name + "/empty.sqlite") as empty:
            with self.assertRaisesRegex(DockerCreateObservationError, "existing create intent"):
                self.journal.append_observation(
                    empty, self.intent.attempt_id,
                    observation_id="3" * 32, candidate_ids=(),
                    inventory_complete=True, observed_daemon_id="daemon-pinned-001",
                    observed_at=101, source="resolver",
                )

    def test_observation_cannot_predate_intent(self):
        with self.assertRaisesRegex(DockerCreateObservationError, "cannot predate"):
            self.append(at=99)

    def test_reopen_preserves_history_and_verifies_evidence_digest(self):
        first = self.append(complete=False, force_ambiguous=True)
        self.journal.close()
        self.journal = SQLiteDockerCreateObservationJournal(self.observation_path)
        self.assertEqual(self.journal.list_observations(self.intent.attempt_id), (first,))


    def test_concurrent_distinct_observations_are_both_preserved(self):
        from concurrent.futures import ThreadPoolExecutor
        import threading

        barrier = threading.Barrier(2)

        def write(observation_id, candidate):
            with SQLiteDockerCreateAttemptJournal(self.base_path) as base:
                with SQLiteDockerCreateObservationJournal(self.observation_path) as journal:
                    barrier.wait(timeout=5)
                    return journal.append_observation(
                        base, self.intent.attempt_id,
                        observation_id=observation_id,
                        candidate_ids=(candidate * 64,),
                        inventory_complete=True,
                        observed_daemon_id="daemon-pinned-001",
                        observed_at=110 if candidate == "c" else 111,
                        source="reconciler",
                    )

        with ThreadPoolExecutor(max_workers=2) as pool:
            first = pool.submit(write, "5" * 32, "c")
            second = pool.submit(write, "6" * 32, "d")
            results = (first.result(timeout=10), second.result(timeout=10))

        self.assertEqual({item.status for item in results}, {"matched"})
        stored = self.journal.list_observations(self.intent.attempt_id)
        self.assertEqual(len(stored), 2)
        self.assertEqual({item.observation_id for item in stored}, {"5" * 32, "6" * 32})

    def test_concurrent_exact_replay_with_same_id_is_idempotent(self):
        from concurrent.futures import ThreadPoolExecutor
        import threading

        barrier = threading.Barrier(2)

        def write():
            with SQLiteDockerCreateAttemptJournal(self.base_path) as base:
                with SQLiteDockerCreateObservationJournal(self.observation_path) as journal:
                    barrier.wait(timeout=5)
                    return journal.append_observation(
                        base, self.intent.attempt_id,
                        observation_id="7" * 32, candidate_ids=(),
                        inventory_complete=True, observed_daemon_id="daemon-pinned-001",
                        observed_at=120, source="reconciler",
                    )

        with ThreadPoolExecutor(max_workers=2) as pool:
            first = pool.submit(write)
            second = pool.submit(write)
            results = (first.result(timeout=10), second.result(timeout=10))

        self.assertEqual(results[0], results[1])
        stored = self.journal.list_observations(self.intent.attempt_id)
        self.assertEqual(len(stored), 1)
        self.assertEqual(stored[0].observation_id, "7" * 32)

    def test_concurrent_conflicting_replay_with_same_id_fails_closed(self):
        from concurrent.futures import ThreadPoolExecutor
        import threading

        barrier = threading.Barrier(2)

        def write(candidate):
            with SQLiteDockerCreateAttemptJournal(self.base_path) as base:
                with SQLiteDockerCreateObservationJournal(self.observation_path) as journal:
                    barrier.wait(timeout=5)
                    try:
                        result = journal.append_observation(
                            base, self.intent.attempt_id,
                            observation_id="8" * 32, candidate_ids=(candidate * 64,),
                            inventory_complete=True, observed_daemon_id="daemon-pinned-001",
                            observed_at=121, source="reconciler",
                        )
                        return ("stored", result.candidate_ids)
                    except DockerCreateObservationError:
                        return ("rejected", candidate)

        with ThreadPoolExecutor(max_workers=2) as pool:
            first = pool.submit(write, "c")
            second = pool.submit(write, "d")
            results = (first.result(timeout=10), second.result(timeout=10))

        self.assertEqual(sum(result[0] == "stored" for result in results), 1)
        self.assertEqual(sum(result[0] == "rejected" for result in results), 1)
        stored = self.journal.list_observations(self.intent.attempt_id)
        self.assertEqual(len(stored), 1)
        self.assertIn(stored[0].candidate_ids, (("c" * 64,), ("d" * 64,)))

    def test_readback_detects_tampered_observation_payload(self):
        self.append()
        self.journal._db.execute(
            "DROP TRIGGER docker_create_attempt_observations_no_update"
        )
        self.journal._db.execute(
            "UPDATE docker_create_attempt_observations SET reason='tampered' "
            "WHERE observation_id=?", ("1" * 32,),
        )
        with self.assertRaisesRegex(DockerCreateObservationError, "digest does not match"):
            self.journal.list_observations(self.intent.attempt_id)

    def test_readback_rejects_unknown_status_even_if_digest_is_recomputed(self):
        import hashlib
        import json

        self.append()
        self.journal._db.execute(
            "DROP TRIGGER docker_create_attempt_observations_no_update"
        )
        evidence = {
            "observation_id": "1" * 32,
            "attempt_id": self.intent.attempt_id,
            "status": "authorized",
            "candidate_ids": [],
            "inventory_complete": True,
            "observed_daemon_id": "daemon-pinned-001",
            "observed_at": 101,
            "source": "resolver",
            "reason": "",
        }
        digest = hashlib.sha256(json.dumps(
            evidence, sort_keys=True, separators=(",", ":")
        ).encode("utf-8")).hexdigest()
        # Simulate a database whose CHECK constraint was bypassed by
        # corruption or an out-of-band writer; application readback must
        # still reject the unknown status even when its digest is valid.
        self.journal._db.execute("PRAGMA ignore_check_constraints=ON")
        try:
            self.journal._db.execute(
                "UPDATE docker_create_attempt_observations "
                "SET status='authorized', evidence_sha256=? WHERE observation_id=?",
                (digest, "1" * 32),
            )
        finally:
            self.journal._db.execute("PRAGMA ignore_check_constraints=OFF")
        with self.assertRaisesRegex(DockerCreateObservationError, "status"):
            self.journal.list_observations(self.intent.attempt_id)

    def test_readback_rejects_matched_observation_with_incomplete_inventory_even_with_valid_digest(self):
        import hashlib
        import json

        self.append(candidate_ids=("c" * 64,))
        self.journal._db.execute(
            "DROP TRIGGER docker_create_attempt_observations_no_update"
        )
        evidence = {
            "observation_id": "1" * 32,
            "attempt_id": self.intent.attempt_id,
            "status": "matched",
            "candidate_ids": ["c" * 64],
            "inventory_complete": False,
            "observed_daemon_id": "daemon-pinned-001",
            "observed_at": 101,
            "source": "resolver",
            "reason": "",
        }
        digest = hashlib.sha256(json.dumps(
            evidence, sort_keys=True, separators=(",", ":")
        ).encode("utf-8")).hexdigest()
        self.journal._db.execute(
            "UPDATE docker_create_attempt_observations "
            "SET inventory_complete=0, evidence_sha256=? WHERE observation_id=?",
            (digest, "1" * 32),
        )
        with self.assertRaisesRegex(DockerCreateObservationError, "matched observation"):
            self.journal.list_observations(self.intent.attempt_id)

    def test_readback_rejects_not_found_observation_with_candidates_even_with_valid_digest(self):
        import hashlib
        import json

        self.append()
        self.journal._db.execute(
            "DROP TRIGGER docker_create_attempt_observations_no_update"
        )
        evidence = {
            "observation_id": "1" * 32,
            "attempt_id": self.intent.attempt_id,
            "status": "not_found",
            "candidate_ids": ["c" * 64],
            "inventory_complete": True,
            "observed_daemon_id": "daemon-pinned-001",
            "observed_at": 101,
            "source": "resolver",
            "reason": "",
        }
        digest = hashlib.sha256(json.dumps(
            evidence, sort_keys=True, separators=(",", ":")
        ).encode("utf-8")).hexdigest()
        self.journal._db.execute(
            "UPDATE docker_create_attempt_observations "
            "SET candidate_ids_json=?, evidence_sha256=? WHERE observation_id=?",
            ('["' + "c" * 64 + '"]', digest, "1" * 32),
        )
        with self.assertRaisesRegex(DockerCreateObservationError, "not-found observation"):
            self.journal.list_observations(self.intent.attempt_id)

    def test_invalid_candidate_and_source_are_rejected(self):
        with self.assertRaises(DockerCreateObservationError):
            self.append(candidate_ids=("short",))
        with self.assertRaises(DockerCreateObservationError):
            self.append(observation_id="4" * 32, source="docker-mutator")


    def test_startup_rejects_weakened_observation_constraints(self):
        self.journal.close()
        with sqlite3.connect(self.observation_path) as connection:
            connection.execute("DROP TRIGGER docker_create_attempt_observations_no_update")
            connection.execute("DROP TRIGGER docker_create_attempt_observations_no_delete")
            connection.execute("ALTER TABLE docker_create_attempt_observations RENAME TO old_observations")
            connection.execute("""
                CREATE TABLE docker_create_attempt_observations (
                    observation_id TEXT PRIMARY KEY,
                    attempt_id TEXT NOT NULL,
                    status TEXT NOT NULL,
                    candidate_ids_json TEXT NOT NULL,
                    inventory_complete INTEGER NOT NULL,
                    observed_daemon_id TEXT NOT NULL,
                    observed_at INTEGER NOT NULL,
                    source TEXT NOT NULL,
                    reason TEXT NOT NULL,
                    evidence_sha256 TEXT NOT NULL
                )
            """)
            connection.execute("""
                CREATE TRIGGER docker_create_attempt_observations_no_update
                BEFORE UPDATE ON docker_create_attempt_observations
                BEGIN SELECT RAISE(ABORT, 'recovery observations are immutable'); END
            """)
            connection.execute("""
                CREATE TRIGGER docker_create_attempt_observations_no_delete
                BEFORE DELETE ON docker_create_attempt_observations
                BEGIN SELECT RAISE(ABORT, 'recovery observations are immutable'); END
            """)
            connection.execute("DROP TABLE old_observations")

        with self.assertRaisesRegex(
            DockerCreateObservationError, "table constraints are invalid"
        ):
            SQLiteDockerCreateObservationJournal(self.observation_path)
        self.journal = None


    def test_write_open_rejects_partial_expected_schema_without_mutation(self):
        partial = Path(self.temp.name) / "partial-expected-observations.sqlite"
        with sqlite3.connect(partial) as connection:
            connection.execute(
                "CREATE TABLE docker_create_attempt_observations "
                "(observation_id TEXT PRIMARY KEY)"
            )
        before = partial.read_bytes()
        with self.assertRaisesRegex(
            DockerCreateObservationError, "unexpected schema objects"
        ):
            SQLiteDockerCreateObservationJournal(partial)
        self.assertEqual(partial.read_bytes(), before)

    def test_startup_rejects_replaced_observation_table_definition(self):
        self.journal.close()
        with sqlite3.connect(self.observation_path) as connection:
            connection.execute(
                "DROP TRIGGER docker_create_attempt_observations_no_update"
            )
            connection.execute(
                "DROP TRIGGER docker_create_attempt_observations_no_delete"
            )
            connection.execute("DROP TABLE docker_create_attempt_observations")
            connection.execute("""
                CREATE TABLE docker_create_attempt_observations (
                    observation_id TEXT PRIMARY KEY
                )
            """)
            connection.execute("""
                CREATE TRIGGER docker_create_attempt_observations_no_update
                BEFORE UPDATE ON docker_create_attempt_observations
                BEGIN SELECT RAISE(ABORT, 'recovery observations are immutable'); END
            """)
            connection.execute("""
                CREATE TRIGGER docker_create_attempt_observations_no_delete
                BEFORE DELETE ON docker_create_attempt_observations
                BEGIN SELECT RAISE(ABORT, 'recovery observations are immutable'); END
            """)

        with self.assertRaisesRegex(
            DockerCreateObservationError, "table definition is invalid"
        ):
            SQLiteDockerCreateObservationJournal(self.observation_path)
        self.journal = None


if __name__ == "__main__":
    unittest.main()
