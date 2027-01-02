import sqlite3
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier
from pathlib import Path

from scripts.inspect_docker_recovery_legacy_fixtures import build_primary
from orchestrator.sqlite_schema_preflight import inspect_sqlite_schema_read_only

from orchestrator.docker_create_attempt_journal import (
    DockerCreateAttemptError,
    DockerCreateIntent,
    SQLiteDockerCreateAttemptJournal,
    docker_create_attempt_label,
)


class DockerCreateAttemptJournalTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.path = Path(self.temp.name) / "attempts.sqlite"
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

    def tearDown(self):
        self.temp.cleanup()

    def test_legacy_p0_open_fails_closed_without_schema_or_row_mutation(self):
        build_primary(self.path, intent_triggers=False)
        before_bytes = self.path.read_bytes()
        before_schema = inspect_sqlite_schema_read_only(self.path)
        with sqlite3.connect(self.path) as connection:
            before_rows = {
                "intents": connection.execute(
                    "SELECT * FROM docker_create_attempts ORDER BY attempt_id"
                ).fetchall(),
                "resolutions": connection.execute(
                    "SELECT * FROM docker_create_attempt_resolutions ORDER BY attempt_id"
                ).fetchall(),
            }

        with self.assertRaisesRegex(DockerCreateAttemptError, "schema is incomplete"):
            SQLiteDockerCreateAttemptJournal(self.path)

        after_schema = inspect_sqlite_schema_read_only(self.path)
        with sqlite3.connect(self.path) as connection:
            after_rows = {
                "intents": connection.execute(
                    "SELECT * FROM docker_create_attempts ORDER BY attempt_id"
                ).fetchall(),
                "resolutions": connection.execute(
                    "SELECT * FROM docker_create_attempt_resolutions ORDER BY attempt_id"
                ).fetchall(),
            }
        self.assertEqual(after_schema.schema_sha256, before_schema.schema_sha256)
        self.assertEqual(after_rows, before_rows)
        self.assertEqual(self.path.read_bytes(), before_bytes)

    def test_legacy_p0_read_only_open_fails_closed_without_mutation(self):
        build_primary(self.path, intent_triggers=False)
        before_bytes = self.path.read_bytes()
        before_schema = inspect_sqlite_schema_read_only(self.path)
        with sqlite3.connect(self.path) as connection:
            before_rows = {
                "intents": connection.execute(
                    "SELECT * FROM docker_create_attempts ORDER BY attempt_id"
                ).fetchall(),
                "resolutions": connection.execute(
                    "SELECT * FROM docker_create_attempt_resolutions ORDER BY attempt_id"
                ).fetchall(),
            }

        with self.assertRaisesRegex(DockerCreateAttemptError, "schema is incomplete"):
            SQLiteDockerCreateAttemptJournal(self.path, read_only=True)

        after_schema = inspect_sqlite_schema_read_only(self.path)
        with sqlite3.connect(self.path) as connection:
            after_rows = {
                "intents": connection.execute(
                    "SELECT * FROM docker_create_attempts ORDER BY attempt_id"
                ).fetchall(),
                "resolutions": connection.execute(
                    "SELECT * FROM docker_create_attempt_resolutions ORDER BY attempt_id"
                ).fetchall(),
            }
        self.assertEqual(after_schema.schema_sha256, before_schema.schema_sha256)
        self.assertEqual(after_rows, before_rows)
        self.assertEqual(self.path.read_bytes(), before_bytes)

    def test_legacy_p1_read_only_open_accepts_schema_without_mutation(self):
        build_primary(self.path, intent_triggers=True)
        before_bytes = self.path.read_bytes()
        before_schema = inspect_sqlite_schema_read_only(self.path)

        with SQLiteDockerCreateAttemptJournal(self.path, read_only=True) as journal:
            intent = journal.get_intent("a" * 32)
            resolution = journal.get_resolution("a" * 32)
            self.assertIsNotNone(intent)
            self.assertEqual(intent.daemon_id, "daemon-pinned-001")
            self.assertIsNotNone(resolution)
            self.assertEqual(resolution.status, "matched")
            self.assertEqual(resolution.container_id, "c" * 64)

        after_schema = inspect_sqlite_schema_read_only(self.path)
        self.assertEqual(after_schema.schema_sha256, before_schema.schema_sha256)
        self.assertEqual(self.path.read_bytes(), before_bytes)

    def test_legacy_p1_write_open_preserves_intent_resolution_and_schema(self):
        build_primary(self.path, intent_triggers=True)
        before_schema = inspect_sqlite_schema_read_only(self.path)

        with SQLiteDockerCreateAttemptJournal(self.path) as journal:
            intent = journal.get_intent("a" * 32)
            resolution = journal.get_resolution("a" * 32)
            self.assertIsNotNone(intent)
            self.assertEqual(intent.daemon_id, "daemon-pinned-001")
            self.assertIsNotNone(resolution)
            self.assertEqual(resolution.status, "matched")
            self.assertEqual(resolution.container_id, "c" * 64)

        after_schema = inspect_sqlite_schema_read_only(self.path)
        self.assertEqual(after_schema.schema_sha256, before_schema.schema_sha256)
        with sqlite3.connect(self.path) as connection:
            intent_rows = connection.execute(
                "SELECT * FROM docker_create_attempts ORDER BY attempt_id"
            ).fetchall()
            resolution_rows = connection.execute(
                "SELECT * FROM docker_create_attempt_resolutions ORDER BY attempt_id"
            ).fetchall()
        self.assertEqual(len(intent_rows), 1)
        self.assertEqual(len(resolution_rows), 1)
        self.assertEqual(intent_rows[0][0], "a" * 32)
        self.assertEqual(resolution_rows[0][0], "a" * 32)

    def test_read_only_open_validates_without_mutation_and_blocks_writes(self):
        with SQLiteDockerCreateAttemptJournal(self.path) as journal:
            journal.record_intent(self.intent)
        before = self.path.read_bytes()
        with SQLiteDockerCreateAttemptJournal(self.path, read_only=True) as journal:
            self.assertEqual(journal.get_intent(self.intent.attempt_id), self.intent)
            with self.assertRaises(sqlite3.OperationalError):
                journal.record_intent(self.intent)
        self.assertEqual(self.path.read_bytes(), before)

    def test_read_only_open_with_active_wal_does_not_change_wal_contents(self):
        # Initialize the allowlisted journal schema before switching its database
        # into WAL mode; an unrelated probe table would correctly fail schema checks.
        with SQLiteDockerCreateAttemptJournal(self.path):
            pass

        writer = sqlite3.connect(self.path)
        try:
            self.assertEqual(writer.execute("PRAGMA journal_mode=WAL").fetchone()[0], "wal")
            writer.execute("PRAGMA wal_autocheckpoint=0")

            with SQLiteDockerCreateAttemptJournal(self.path) as journal:
                journal.record_intent(self.intent)

            wal_path = Path(str(self.path) + "-wal")
            shm_path = Path(str(self.path) + "-shm")
            self.assertTrue(wal_path.exists())
            self.assertTrue(shm_path.exists())
            wal_before = wal_path.read_bytes()

            with SQLiteDockerCreateAttemptJournal(self.path, read_only=True) as journal:
                self.assertEqual(journal.get_intent(self.intent.attempt_id), self.intent)
                with self.assertRaises(sqlite3.OperationalError):
                    journal.record_intent(self.intent)

            self.assertEqual(wal_path.read_bytes(), wal_before)
            self.assertTrue(wal_path.exists())
            self.assertTrue(shm_path.exists())
        finally:
            writer.close()

    def test_read_only_open_rejects_empty_database_without_initializing_it(self):
        with sqlite3.connect(self.path):
            pass
        before = self.path.read_bytes()
        with self.assertRaisesRegex(DockerCreateAttemptError, "unexpected schema objects"):
            SQLiteDockerCreateAttemptJournal(self.path, read_only=True)
        self.assertEqual(self.path.read_bytes(), before)

    def test_intent_is_persisted_before_any_resolution(self):
        with SQLiteDockerCreateAttemptJournal(self.path) as journal:
            self.assertTrue(journal.record_intent(self.intent))
            self.assertIsNone(journal.get_resolution(self.intent.attempt_id))

    def test_identical_intent_replay_is_idempotent(self):
        with SQLiteDockerCreateAttemptJournal(self.path) as journal:
            self.assertTrue(journal.record_intent(self.intent))
            self.assertFalse(journal.record_intent(self.intent))

    def test_conflicting_attempt_id_replay_fails_closed(self):
        changed = DockerCreateIntent(**{
            **self.intent.__dict__, "invocation_fingerprint": "c" * 64,
        })
        with SQLiteDockerCreateAttemptJournal(self.path) as journal:
            journal.record_intent(self.intent)
            with self.assertRaisesRegex(DockerCreateAttemptError, "different intent"):
                journal.record_intent(changed)

    def test_resolution_requires_preexisting_intent(self):
        with SQLiteDockerCreateAttemptJournal(self.path) as journal:
            with self.assertRaisesRegex(DockerCreateAttemptError, "before resolution"):
                journal.record_resolution(
                    self.intent.attempt_id, candidate_ids=(),
                    inventory_complete=True, observed_daemon_id="daemon-pinned-001",
                    resolved_at=101,
                )

    def test_single_exact_match_requires_complete_inventory_and_same_daemon(self):
        with SQLiteDockerCreateAttemptJournal(self.path) as journal:
            journal.record_intent(self.intent)
            result = journal.record_resolution(
                self.intent.attempt_id, candidate_ids=("c" * 64,),
                inventory_complete=True, observed_daemon_id="daemon-pinned-001",
                resolved_at=101,
            )
            self.assertEqual(result.status, "matched")
            self.assertEqual(result.container_id, "c" * 64)

    def test_intent_can_be_read_back_exactly(self):
        with SQLiteDockerCreateAttemptJournal(self.path) as journal:
            journal.record_intent(self.intent)
            self.assertEqual(journal.get_intent(self.intent.attempt_id), self.intent)

    def test_explicit_ownership_mismatch_is_recorded_as_ambiguous(self):
        with SQLiteDockerCreateAttemptJournal(self.path) as journal:
            journal.record_intent(self.intent)
            result = journal.record_resolution(
                self.intent.attempt_id, candidate_ids=("c" * 64,),
                inventory_complete=True, observed_daemon_id="daemon-pinned-001",
                resolved_at=101, force_ambiguous=True,
            )
            self.assertEqual(result.status, "ambiguous")
            self.assertIsNone(result.container_id)

    def test_partial_inventory_never_yields_match_even_with_one_candidate(self):
        with SQLiteDockerCreateAttemptJournal(self.path) as journal:
            journal.record_intent(self.intent)
            result = journal.record_resolution(
                self.intent.attempt_id, candidate_ids=("c" * 64,),
                inventory_complete=False, observed_daemon_id="daemon-pinned-001",
                resolved_at=101,
            )
            self.assertEqual(result.status, "ambiguous")
            self.assertIsNone(result.container_id)

    def test_daemon_substitution_never_yields_match(self):
        with SQLiteDockerCreateAttemptJournal(self.path) as journal:
            journal.record_intent(self.intent)
            result = journal.record_resolution(
                self.intent.attempt_id, candidate_ids=("c" * 64,),
                inventory_complete=True, observed_daemon_id="other-daemon",
                resolved_at=101,
            )
            self.assertEqual(result.status, "ambiguous")
            self.assertIsNone(result.container_id)

    def test_multiple_candidates_are_ambiguous(self):
        with SQLiteDockerCreateAttemptJournal(self.path) as journal:
            journal.record_intent(self.intent)
            result = journal.record_resolution(
                self.intent.attempt_id, candidate_ids=("c" * 64, "d" * 64),
                inventory_complete=True, observed_daemon_id="daemon-pinned-001",
                resolved_at=101,
            )
            self.assertEqual(result.status, "ambiguous")
            self.assertIsNone(result.container_id)

    def test_complete_empty_inventory_is_not_found(self):
        with SQLiteDockerCreateAttemptJournal(self.path) as journal:
            journal.record_intent(self.intent)
            result = journal.record_resolution(
                self.intent.attempt_id, candidate_ids=(),
                inventory_complete=True, observed_daemon_id="daemon-pinned-001",
                resolved_at=101,
            )
            self.assertEqual(result.status, "not_found")

    def test_observed_daemon_identity_is_bounded_before_persistence(self):
        with SQLiteDockerCreateAttemptJournal(self.path) as journal:
            journal.record_intent(self.intent)
            with self.assertRaisesRegex(DockerCreateAttemptError, "at most 256"):
                journal.record_resolution(
                    self.intent.attempt_id, candidate_ids=(),
                    inventory_complete=True, observed_daemon_id="d" * 257,
                    resolved_at=101,
                )
            self.assertIsNone(journal.get_resolution(self.intent.attempt_id))

    def test_exact_replay_does_not_bypass_persisted_row_validation(self):
        with SQLiteDockerCreateAttemptJournal(self.path) as journal:
            journal.record_intent(self.intent)
            kwargs = dict(
                candidate_ids=("c" * 64,), inventory_complete=True,
                observed_daemon_id="daemon-pinned-001", resolved_at=101,
            )
            journal.record_resolution(self.intent.attempt_id, **kwargs)
            journal._db.execute("DROP TRIGGER docker_create_attempt_resolutions_no_update")
            journal._db.execute(
                "UPDATE docker_create_attempt_resolutions SET resolved_at=? WHERE attempt_id=?",
                ("corrupt-timestamp", self.intent.attempt_id),
            )
            with self.assertRaisesRegex(DockerCreateAttemptError, "timestamp"):
                journal.record_resolution(self.intent.attempt_id, **kwargs)

    def test_resolution_time_cannot_precede_create_intent(self):
        with SQLiteDockerCreateAttemptJournal(self.path) as journal:
            journal.record_intent(self.intent)
            with self.assertRaisesRegex(DockerCreateAttemptError, "must not precede"):
                journal.record_resolution(
                    self.intent.attempt_id, candidate_ids=(),
                    inventory_complete=True, observed_daemon_id="daemon-pinned-001",
                    resolved_at=99,
                )

    def test_readback_rejects_tampered_matched_evidence(self):
        with SQLiteDockerCreateAttemptJournal(self.path) as journal:
            journal.record_intent(self.intent)
            journal.record_resolution(
                self.intent.attempt_id, candidate_ids=("c" * 64,),
                inventory_complete=True, observed_daemon_id="daemon-pinned-001",
                resolved_at=101,
            )
            journal._db.execute("DROP TRIGGER docker_create_attempt_resolutions_no_update")
            journal._db.execute(
                "UPDATE docker_create_attempt_resolutions SET container_id=? WHERE attempt_id=?",
                ("d" * 64, self.intent.attempt_id),
            )
            with self.assertRaisesRegex(DockerCreateAttemptError, "inconsistent evidence"):
                journal.get_resolution(self.intent.attempt_id)

    def test_readback_rejects_invalid_persisted_resolution_fields(self):
        mutations = (
            ("inventory_complete", 2, "completeness flag"),
            ("observed_daemon_id", "", "daemon identity"),
            ("resolved_at", "not-a-timestamp", "timestamp"),
            ("container_id", "not-a-container-id", "container ID"),
        )
        for column, value, message in mutations:
            with self.subTest(column=column), tempfile.TemporaryDirectory() as directory:
                path = Path(directory) / "attempts.sqlite"
                with SQLiteDockerCreateAttemptJournal(path) as journal:
                    journal.record_intent(self.intent)
                    journal.record_resolution(
                        self.intent.attempt_id, candidate_ids=("c" * 64,),
                        inventory_complete=True, observed_daemon_id="daemon-pinned-001",
                        resolved_at=101,
                    )
                    journal._db.execute("DROP TRIGGER docker_create_attempt_resolutions_no_update")
                    if column == "inventory_complete":
                        journal._db.execute("PRAGMA ignore_check_constraints=ON")
                        try:
                            journal._db.execute(
                                f"UPDATE docker_create_attempt_resolutions SET {column}=? WHERE attempt_id=?",
                                (value, self.intent.attempt_id),
                            )
                        finally:
                            journal._db.execute("PRAGMA ignore_check_constraints=OFF")
                    else:
                        journal._db.execute(
                            f"UPDATE docker_create_attempt_resolutions SET {column}=? WHERE attempt_id=?",
                            (value, self.intent.attempt_id),
                        )
                    with self.assertRaisesRegex(DockerCreateAttemptError, message):
                        journal.get_resolution(self.intent.attempt_id)

    def test_readback_rejects_inconsistent_not_found_and_ambiguous_rows(self):
        cases = (
            ("not_found", (), None, ("candidate_ids_json", '["' + "c" * 64 + '"]'), "not-found resolution"),
            ("ambiguous", ("c" * 64,), None, ("container_id", "d" * 64), "ambiguous resolution"),
        )
        for status, candidates, container_id, mutation, message in cases:
            with self.subTest(status=status), tempfile.TemporaryDirectory() as directory:
                path = Path(directory) / "attempts.sqlite"
                with SQLiteDockerCreateAttemptJournal(path) as journal:
                    journal.record_intent(self.intent)
                    journal.record_resolution(
                        self.intent.attempt_id, candidate_ids=candidates,
                        inventory_complete=(status == "not_found"),
                        observed_daemon_id="daemon-pinned-001", resolved_at=101,
                        force_ambiguous=(status == "ambiguous"),
                    )
                    journal._db.execute("DROP TRIGGER docker_create_attempt_resolutions_no_update")
                    column, value = mutation
                    journal._db.execute(
                        f"UPDATE docker_create_attempt_resolutions SET {column}=? WHERE attempt_id=?",
                        (value, self.intent.attempt_id),
                    )
                    with self.assertRaisesRegex(DockerCreateAttemptError, message):
                        journal.get_resolution(self.intent.attempt_id)

    def test_concurrent_identical_resolution_writers_are_idempotent(self):
        with SQLiteDockerCreateAttemptJournal(self.path) as journal:
            journal.record_intent(self.intent)

        barrier = Barrier(2)
        kwargs = dict(
            candidate_ids=("c" * 64,), inventory_complete=True,
            observed_daemon_id="daemon-pinned-001", resolved_at=101,
        )

        def write():
            with SQLiteDockerCreateAttemptJournal(self.path) as journal:
                barrier.wait(timeout=5)
                return journal.record_resolution(self.intent.attempt_id, **kwargs)

        with ThreadPoolExecutor(max_workers=2) as pool:
            first, second = [future.result(timeout=15) for future in (
                pool.submit(write), pool.submit(write)
            )]
        self.assertEqual(first, second)
        with SQLiteDockerCreateAttemptJournal(self.path) as journal:
            self.assertEqual(journal.get_resolution(self.intent.attempt_id), first)

    def test_concurrent_conflicting_resolution_writers_fail_closed(self):
        with SQLiteDockerCreateAttemptJournal(self.path) as journal:
            journal.record_intent(self.intent)

        barrier = Barrier(2)
        candidates = (("c" * 64,), ("d" * 64,))

        def write(candidate_ids):
            with SQLiteDockerCreateAttemptJournal(self.path) as journal:
                barrier.wait(timeout=5)
                try:
                    result = journal.record_resolution(
                        self.intent.attempt_id, candidate_ids=candidate_ids,
                        inventory_complete=True, observed_daemon_id="daemon-pinned-001",
                        resolved_at=101,
                    )
                    return ("success", result)
                except DockerCreateAttemptError as exc:
                    return ("rejected", str(exc))

        with ThreadPoolExecutor(max_workers=2) as pool:
            outcomes = [future.result(timeout=15) for future in (
                pool.submit(write, candidates[0]), pool.submit(write, candidates[1])
            )]
        self.assertEqual(sum(kind == "success" for kind, _ in outcomes), 1)
        self.assertEqual(sum(kind == "rejected" for kind, _ in outcomes), 1)
        with SQLiteDockerCreateAttemptJournal(self.path) as journal:
            persisted = journal.get_resolution(self.intent.attempt_id)
            self.assertIn(persisted.candidate_ids, candidates)

    def test_reopen_preserves_committed_intent_and_resolution(self):
        kwargs = dict(
            candidate_ids=("c" * 64,), inventory_complete=True,
            observed_daemon_id="daemon-pinned-001", resolved_at=101,
        )
        with SQLiteDockerCreateAttemptJournal(self.path) as journal:
            journal.record_intent(self.intent)
            expected = journal.record_resolution(self.intent.attempt_id, **kwargs)

        with SQLiteDockerCreateAttemptJournal(self.path) as reopened:
            self.assertEqual(reopened.get_intent(self.intent.attempt_id), self.intent)
            self.assertEqual(reopened.get_resolution(self.intent.attempt_id), expected)
            self.assertEqual(
                reopened.record_resolution(self.intent.attempt_id, **kwargs), expected
            )

    def test_uncommitted_resolution_is_absent_after_connection_reopen(self):
        with SQLiteDockerCreateAttemptJournal(self.path) as journal:
            journal.record_intent(self.intent)
            journal._db.execute("BEGIN IMMEDIATE")
            journal._db.execute(
                """
                INSERT INTO docker_create_attempt_resolutions
                (attempt_id,status,container_id,candidate_ids_json,inventory_complete,
                 observed_daemon_id,resolved_at)
                VALUES(?,?,?,?,?,?,?)
                """,
                (self.intent.attempt_id, "not_found", None, "[]", 1,
                 "daemon-pinned-001", 101),
            )
            # Simulate process interruption before commit: SQLite must roll back
            # the open transaction when the connection is closed.
            journal._db.close()

        with SQLiteDockerCreateAttemptJournal(self.path) as reopened:
            self.assertEqual(reopened.get_intent(self.intent.attempt_id), self.intent)
            self.assertIsNone(reopened.get_resolution(self.intent.attempt_id))

    def test_failed_resolution_insert_rolls_back_and_can_be_retried_after_reopen(self):
        kwargs = dict(
            candidate_ids=("c" * 64,), inventory_complete=True,
            observed_daemon_id="daemon-pinned-001", resolved_at=101,
        )
        with SQLiteDockerCreateAttemptJournal(self.path) as journal:
            journal.record_intent(self.intent)
            journal._db.execute("""
                CREATE TRIGGER reject_resolution_insert
                BEFORE INSERT ON docker_create_attempt_resolutions
                BEGIN SELECT RAISE(ABORT, 'injected resolution write failure'); END
            """)
            with self.assertRaisesRegex(sqlite3.IntegrityError, "injected resolution write failure"):
                journal.record_resolution(self.intent.attempt_id, **kwargs)
            self.assertFalse(journal._db.in_transaction)
            # Remove the injected fault before reopening; it is test scaffolding,
            # not part of the journal's durable schema.
            journal._db.execute("DROP TRIGGER reject_resolution_insert")

        with SQLiteDockerCreateAttemptJournal(self.path) as reopened:
            self.assertEqual(reopened.get_intent(self.intent.attempt_id), self.intent)
            self.assertIsNone(reopened.get_resolution(self.intent.attempt_id))
            result = reopened.record_resolution(self.intent.attempt_id, **kwargs)
            self.assertEqual(result.status, "matched")
            self.assertEqual(reopened.get_resolution(self.intent.attempt_id), result)

    def test_resolution_is_immutable_and_exact_replay_is_idempotent(self):
        with SQLiteDockerCreateAttemptJournal(self.path) as journal:
            journal.record_intent(self.intent)
            kwargs = dict(
                candidate_ids=("c" * 64,), inventory_complete=True,
                observed_daemon_id="daemon-pinned-001", resolved_at=101,
            )
            first = journal.record_resolution(self.intent.attempt_id, **kwargs)
            second = journal.record_resolution(self.intent.attempt_id, **kwargs)
            self.assertEqual(first, second)
            with self.assertRaisesRegex(DockerCreateAttemptError, "different immutable"):
                journal.record_resolution(
                    self.intent.attempt_id, candidate_ids=(),
                    inventory_complete=True, observed_daemon_id="daemon-pinned-001",
                    resolved_at=102,
                )

    def test_ambiguous_first_resolution_cannot_be_upgraded_in_place(self):
        with SQLiteDockerCreateAttemptJournal(self.path) as journal:
            journal.record_intent(self.intent)
            first = journal.record_resolution(
                self.intent.attempt_id, candidate_ids=(),
                inventory_complete=False, observed_daemon_id="daemon-pinned-001",
                resolved_at=101, force_ambiguous=True,
            )
            self.assertEqual(first.status, "ambiguous")
            with self.assertRaisesRegex(DockerCreateAttemptError, "different immutable"):
                journal.record_resolution(
                    self.intent.attempt_id, candidate_ids=("c" * 64,),
                    inventory_complete=True, observed_daemon_id="daemon-pinned-001",
                    resolved_at=102,
                )
            persisted = journal.get_resolution(self.intent.attempt_id)
            self.assertEqual(persisted, first)

    def test_identical_resolution_replay_ignores_later_observation_time(self):
        with SQLiteDockerCreateAttemptJournal(self.path) as journal:
            journal.record_intent(self.intent)
            first = journal.record_resolution(
                self.intent.attempt_id, candidate_ids=("c" * 64,),
                inventory_complete=True, observed_daemon_id="daemon-pinned-001",
                resolved_at=101,
            )
            replay = journal.record_resolution(
                self.intent.attempt_id, candidate_ids=("c" * 64,),
                inventory_complete=True, observed_daemon_id="daemon-pinned-001",
                resolved_at=999,
            )
            self.assertEqual(replay, first)
            self.assertEqual(replay.resolved_at, 101)

    def test_invalid_ids_and_candidate_shapes_fail_closed(self):
        with self.assertRaises(DockerCreateAttemptError):
            docker_create_attempt_label("not-an-attempt")
        with SQLiteDockerCreateAttemptJournal(self.path) as journal:
            with self.assertRaises(DockerCreateAttemptError):
                journal.record_intent(DockerCreateIntent(**{
                    **self.intent.__dict__, "attempt_id": "../bad",
                }))
            journal.record_intent(self.intent)
            for candidates in (("short",), ("C" * 64,), ("c" * 64, "c" * 64)):
                with self.subTest(candidates=candidates), self.assertRaises(DockerCreateAttemptError):
                    journal.record_resolution(
                        self.intent.attempt_id, candidate_ids=candidates,
                        inventory_complete=True, observed_daemon_id="daemon-pinned-001",
                        resolved_at=101,
                    )


    def test_intent_rows_are_immutable(self):
        with SQLiteDockerCreateAttemptJournal(self.path) as journal:
            journal.record_intent(self.intent)
            with self.assertRaisesRegex(sqlite3.IntegrityError, "immutable"):
                journal._db.execute(
                    "UPDATE docker_create_attempts SET worker_id='worker-b' WHERE attempt_id=?",
                    (self.intent.attempt_id,),
                )
            with self.assertRaisesRegex(sqlite3.IntegrityError, "immutable"):
                journal._db.execute(
                    "DELETE FROM docker_create_attempts WHERE attempt_id=?",
                    (self.intent.attempt_id,),
                )

    def test_resolution_cannot_exist_without_parent_intent(self):
        with SQLiteDockerCreateAttemptJournal(self.path) as journal:
            with self.assertRaises(DockerCreateAttemptError):
                journal.record_resolution(
                    self.intent.attempt_id, candidate_ids=("c" * 64,),
                    inventory_complete=True, observed_daemon_id="daemon-pinned-001",
                    resolved_at=101,
                )

    def test_startup_rejects_non_sqlite_corrupt_database(self):
        corrupt_path = Path(self.temp.name) / "corrupt.sqlite"
        corrupt_path.write_bytes(b"not a sqlite database")
        with self.assertRaises(sqlite3.DatabaseError):
            SQLiteDockerCreateAttemptJournal(corrupt_path)

    def test_rejected_partial_schema_does_not_change_journal_mode(self):
        partial_path = Path(self.temp.name) / "partial.sqlite"
        with sqlite3.connect(partial_path) as connection:
            connection.execute("CREATE TABLE unrelated (value INTEGER)")
            self.assertEqual(connection.execute("PRAGMA journal_mode").fetchone()[0], "delete")
        with self.assertRaisesRegex(DockerCreateAttemptError, "schema is incomplete"):
            SQLiteDockerCreateAttemptJournal(partial_path)
        with sqlite3.connect(partial_path) as connection:
            self.assertEqual(connection.execute("PRAGMA journal_mode").fetchone()[0], "delete")
            self.assertEqual(
                connection.execute(
                    "SELECT name FROM sqlite_master WHERE type='table' AND name='unrelated'"
                ).fetchone()[0],
                "unrelated",
            )

    def test_startup_rejects_replaced_immutable_trigger(self):
        with SQLiteDockerCreateAttemptJournal(self.path):
            pass
        with sqlite3.connect(self.path) as connection:
            connection.execute("DROP TRIGGER docker_create_attempts_no_update")
            connection.execute("""
                CREATE TRIGGER docker_create_attempts_no_update
                BEFORE UPDATE ON docker_create_attempts
                BEGIN SELECT 1; END
            """)
        with self.assertRaisesRegex(DockerCreateAttemptError, "trigger definition is invalid"):
            SQLiteDockerCreateAttemptJournal(self.path)

    def test_replaced_immutable_trigger_rejection_does_not_mutate_database(self):
        with SQLiteDockerCreateAttemptJournal(self.path):
            pass
        with sqlite3.connect(self.path) as connection:
            connection.execute("DROP TRIGGER docker_create_attempts_no_update")
            connection.execute("""
                CREATE TRIGGER docker_create_attempts_no_update
                BEFORE UPDATE ON docker_create_attempts
                BEGIN SELECT 1; END
            """)
        before_bytes = self.path.read_bytes()
        before_schema = inspect_sqlite_schema_read_only(self.path)

        with self.assertRaisesRegex(
            DockerCreateAttemptError, "trigger definition is invalid"
        ):
            SQLiteDockerCreateAttemptJournal(self.path)

        after_schema = inspect_sqlite_schema_read_only(self.path)
        self.assertEqual(after_schema.schema_sha256, before_schema.schema_sha256)
        self.assertEqual(self.path.read_bytes(), before_bytes)

    def test_startup_rejects_unexpected_schema_objects(self):
        with SQLiteDockerCreateAttemptJournal(self.path):
            pass
        with sqlite3.connect(self.path) as connection:
            connection.execute(
                "CREATE VIEW unexpected_attempt_view AS "
                "SELECT attempt_id FROM docker_create_attempts"
            )
        with self.assertRaisesRegex(DockerCreateAttemptError, "unexpected schema objects"):
            SQLiteDockerCreateAttemptJournal(self.path)

    def test_attempt_label_is_namespaced_and_exact(self):
        self.assertEqual(
            docker_create_attempt_label("a" * 32),
            "com.furniturepro.ai-developer.create-attempt-id=" + "a" * 32,
        )


    def test_startup_rejects_missing_table_constraints(self):
        with SQLiteDockerCreateAttemptJournal(self.path):
            pass

        with sqlite3.connect(self.path) as connection:
            connection.execute("PRAGMA foreign_keys=OFF")
            connection.execute("DROP TRIGGER docker_create_attempt_resolutions_no_update")
            connection.execute("DROP TRIGGER docker_create_attempt_resolutions_no_delete")
            connection.execute("ALTER TABLE docker_create_attempt_resolutions RENAME TO old_resolutions")
            connection.execute("""
                CREATE TABLE docker_create_attempt_resolutions (
                    attempt_id TEXT PRIMARY KEY,
                    status TEXT NOT NULL,
                    container_id TEXT,
                    candidate_ids_json TEXT NOT NULL,
                    inventory_complete INTEGER NOT NULL,
                    observed_daemon_id TEXT NOT NULL,
                    resolved_at INTEGER NOT NULL
                )
            """)
            connection.execute("""
                CREATE TRIGGER docker_create_attempt_resolutions_no_update
                BEFORE UPDATE ON docker_create_attempt_resolutions
                BEGIN SELECT RAISE(ABORT, 'create attempt resolutions are immutable'); END
            """)
            connection.execute("""
                CREATE TRIGGER docker_create_attempt_resolutions_no_delete
                BEFORE DELETE ON docker_create_attempt_resolutions
                BEGIN SELECT RAISE(ABORT, 'create attempt resolutions are immutable'); END
            """)
            connection.execute("DROP TABLE old_resolutions")

        with self.assertRaisesRegex(
            DockerCreateAttemptError, "constraints are invalid: docker_create_attempt_resolutions"
        ):
            SQLiteDockerCreateAttemptJournal(self.path)


    def test_write_open_rejects_partial_expected_schema_without_mutation(self):
        partial = Path(self.temp.name) / "partial-expected-journal.sqlite"
        with sqlite3.connect(partial) as connection:
            connection.execute(
                "CREATE TABLE docker_create_attempts (attempt_id TEXT PRIMARY KEY)"
            )
        before = partial.read_bytes()
        with self.assertRaisesRegex(
            DockerCreateAttemptError, "schema is incomplete"
        ):
            SQLiteDockerCreateAttemptJournal(partial)
        self.assertEqual(partial.read_bytes(), before)

    def test_startup_rejects_replaced_table_definition(self):
        with SQLiteDockerCreateAttemptJournal(self.path):
            pass

        with sqlite3.connect(self.path) as connection:
            connection.execute("DROP TRIGGER docker_create_attempts_no_update")
            connection.execute("DROP TRIGGER docker_create_attempts_no_delete")
            connection.execute("DROP TABLE docker_create_attempts")
            connection.execute("""
                CREATE TABLE docker_create_attempts (
                    attempt_id TEXT PRIMARY KEY
                )
            """)
            connection.execute("""
                CREATE TRIGGER docker_create_attempts_no_update
                BEFORE UPDATE ON docker_create_attempts
                BEGIN SELECT RAISE(ABORT, 'create attempt intents are immutable'); END
            """)
            connection.execute("""
                CREATE TRIGGER docker_create_attempts_no_delete
                BEFORE DELETE ON docker_create_attempts
                BEGIN SELECT RAISE(ABORT, 'create attempt intents are immutable'); END
            """)

        with self.assertRaisesRegex(
            DockerCreateAttemptError, "table definition is invalid: docker_create_attempts"
        ):
            SQLiteDockerCreateAttemptJournal(self.path)


if __name__ == "__main__":
    unittest.main()
