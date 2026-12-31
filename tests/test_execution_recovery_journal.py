import sqlite3
import subprocess
import sys
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier, Lock
from pathlib import Path

from orchestrator.execution_recovery_journal import (
    RecoveryJournalError, SQLiteDockerRecoveryJournal,
)


class SQLiteDockerRecoveryJournalTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.path = Path(self.temp.name) / "recovery.sqlite"
        self.execution = "exec-001"
        self.container = "a" * 64

    def tearDown(self):
        self.temp.cleanup()

    def test_claim_is_exclusive_and_duplicate_completion_is_blocked(self):
        with SQLiteDockerRecoveryJournal(self.path) as journal:
            claim = journal.claim(self.execution, self.container, "worker-a", now_epoch=100)
            self.assertIsNotNone(claim)
            self.assertIsNone(journal.claim(self.execution, self.container, "worker-b", now_epoch=101))
            journal.finish(claim, outcome="completed", now_epoch=110)
            self.assertIsNone(journal.claim(self.execution, self.container, "worker-b", now_epoch=500))
            self.assertEqual([e.event_type for e in journal.events(self.execution)],
                             ["reserved", "completed"])

    def test_two_independent_journal_connections_cannot_claim_same_execution(self):
        # Initialize the schema before racing connection startup. Otherwise,
        # concurrent first-open WAL/schema setup can fail before either thread
        # reaches the synchronization point, obscuring the claim-serialization
        # behavior this test is intended to verify.
        with SQLiteDockerRecoveryJournal(self.path):
            pass

        barrier = Barrier(2)
        open_lock = Lock()

        def attempt(worker):
            # Each thread owns its own SQLite connection. Serialize only
            # connection initialization because PRAGMA journal_mode=WAL may
            # require a database lock; the actual claims still race together.
            with open_lock:
                journal = SQLiteDockerRecoveryJournal(self.path)
            with journal:
                barrier.wait(timeout=15)
                return journal.claim(
                    self.execution, self.container, worker, now_epoch=100,
                )

        with ThreadPoolExecutor(max_workers=2) as pool:
            results = list(pool.map(attempt, ("worker-a", "worker-b")))
        self.assertEqual(sum(claim is not None for claim in results), 1)
        self.assertEqual(sum(claim is None for claim in results), 1)
        with SQLiteDockerRecoveryJournal(self.path) as journal:
            self.assertEqual(len(journal.events(self.execution)), 1)

    def test_expired_lease_is_reclaimed_with_new_fencing_generation(self):
        with SQLiteDockerRecoveryJournal(self.path) as journal:
            first = journal.claim(self.execution, self.container, "worker-a", now_epoch=100, lease_seconds=30)
            second = journal.claim(self.execution, self.container, "worker-b", now_epoch=130, lease_seconds=30)
            self.assertEqual(second.generation, first.generation + 1)
            with self.assertRaises(RecoveryJournalError):
                journal.finish(first, outcome="completed", now_epoch=131)
            journal.finish(second, outcome="blocked", now_epoch=140, reason="operator review required")
            self.assertEqual([e.event_type for e in journal.events(self.execution)],
                             ["reserved", "lease_expired", "reserved", "blocked"])

    def test_repeated_event_is_idempotent_and_payload_conflict_fails(self):
        with SQLiteDockerRecoveryJournal(self.path) as journal:
            claim = journal.claim(self.execution, self.container, "worker-a", now_epoch=100)
            payload = {"reason": "stale container"}
            self.assertTrue(journal.record(claim, "candidate_recorded", payload=payload, now_epoch=101))
            self.assertFalse(journal.record(claim, "candidate_recorded", payload=payload, now_epoch=102))
            with self.assertRaises(RecoveryJournalError):
                journal.record(claim, "candidate_recorded", payload={"reason": "different"}, now_epoch=102)
            self.assertEqual(len(journal.events(self.execution)), 2)

    def test_two_independent_connections_record_same_event_once(self):
        with SQLiteDockerRecoveryJournal(self.path) as journal:
            claim = journal.claim(
                self.execution, self.container, "worker-a", now_epoch=100,
            )

        barrier = Barrier(2)
        open_lock = Lock()
        payload = {"candidate": "same-result"}

        def record(now_epoch):
            with open_lock:
                journal = SQLiteDockerRecoveryJournal(self.path)
            with journal:
                barrier.wait(timeout=15)
                return journal.record(
                    claim, "candidate_recorded", payload=payload,
                    now_epoch=now_epoch,
                )

        with ThreadPoolExecutor(max_workers=2) as pool:
            results = list(pool.map(record, (101, 102)))

        self.assertCountEqual(results, (True, False))
        with SQLiteDockerRecoveryJournal(self.path) as journal:
            events = journal.events(self.execution)
        self.assertEqual(
            [event.event_type for event in events],
            ["reserved", "candidate_recorded"],
        )
        self.assertEqual(events[-1].payload, payload)

    def test_two_independent_connections_finish_same_claim_once(self):
        with SQLiteDockerRecoveryJournal(self.path) as journal:
            claim = journal.claim(
                self.execution, self.container, "worker-a", now_epoch=100,
            )

        barrier = Barrier(2)
        open_lock = Lock()

        def finish(_):
            with open_lock:
                journal = SQLiteDockerRecoveryJournal(self.path)
            with journal:
                barrier.wait(timeout=15)
                try:
                    return journal.finish(
                        claim, outcome="completed", now_epoch=110,
                    )
                except RecoveryJournalError:
                    return False

        with ThreadPoolExecutor(max_workers=2) as pool:
            results = list(pool.map(finish, (1, 2)))

        self.assertCountEqual(results, (True, False))
        with SQLiteDockerRecoveryJournal(self.path) as journal:
            events = journal.events(self.execution)
            row = journal._db.execute(
                "SELECT status,worker_id,lease_until FROM docker_recovery_executions "
                "WHERE execution_id=?", (self.execution,),
            ).fetchone()
        self.assertEqual([event.event_type for event in events], ["reserved", "completed"])
        self.assertEqual(row["status"], "completed")
        self.assertIsNone(row["worker_id"])
        self.assertIsNone(row["lease_until"])

    def test_record_racing_finish_never_leaves_partial_or_post_terminal_evidence(self):
        with SQLiteDockerRecoveryJournal(self.path) as journal:
            claim = journal.claim(
                self.execution, self.container, "worker-a", now_epoch=100,
            )

        barrier = Barrier(2)
        open_lock = Lock()

        def open_connection():
            with open_lock:
                return SQLiteDockerRecoveryJournal(self.path)

        def record():
            journal = open_connection()
            with journal:
                barrier.wait(timeout=15)
                try:
                    return journal.record(
                        claim, "candidate_recorded",
                        payload={"candidate": "same-run"}, now_epoch=105,
                    )
                except RecoveryJournalError:
                    return False

        def finish():
            journal = open_connection()
            with journal:
                barrier.wait(timeout=15)
                return journal.finish(
                    claim, outcome="completed", now_epoch=110,
                )

        with ThreadPoolExecutor(max_workers=2) as pool:
            record_future = pool.submit(record)
            finish_future = pool.submit(finish)
            record_result = record_future.result()
            finish_result = finish_future.result()

        self.assertTrue(finish_result)
        with SQLiteDockerRecoveryJournal(self.path) as journal:
            events = journal.events(self.execution)
            row = journal._db.execute(
                "SELECT status FROM docker_recovery_executions WHERE execution_id=?",
                (self.execution,),
            ).fetchone()
        self.assertIn(
            [event.event_type for event in events],
            [
                ["reserved", "completed"],
                ["reserved", "candidate_recorded", "completed"],
            ],
        )
        self.assertEqual(record_result, len(events) == 3)
        self.assertEqual(row["status"], "completed")

    def test_idempotent_retry_rejects_key_bound_to_another_execution(self):
        with SQLiteDockerRecoveryJournal(self.path) as journal:
            claim = journal.claim(
                self.execution, self.container, "worker-a", now_epoch=100,
            )
            payload = {"candidate": "same-result"}
            self.assertTrue(journal.record(
                claim, "candidate_recorded", payload=payload, now_epoch=101,
            ))
            journal._db.execute("DROP TRIGGER docker_recovery_events_no_update")
            journal._db.execute(
                "UPDATE docker_recovery_events SET execution_id=? "
                "WHERE idempotency_key=?",
                (
                    "exec-other",
                    journal._event_key(self.execution, claim.generation, "candidate_recorded"),
                ),
            )
            with self.assertRaisesRegex(RecoveryJournalError, "different event data"):
                journal.record(
                    claim, "candidate_recorded", payload=payload, now_epoch=102,
                )

    def test_claim_rejects_corrupted_persisted_lease_state(self):
        with SQLiteDockerRecoveryJournal(self.path) as journal:
            journal.claim(self.execution, self.container, "worker-a", now_epoch=100)
            journal._db.execute(
                "UPDATE docker_recovery_executions SET lease_until=NULL WHERE execution_id=?",
                (self.execution,),
            )
            with self.assertRaisesRegex(RecoveryJournalError, "lease state is invalid"):
                journal.claim(self.execution, self.container, "worker-b", now_epoch=500)

    def test_record_rejects_corrupted_persisted_lease_state(self):
        with SQLiteDockerRecoveryJournal(self.path) as journal:
            claim = journal.claim(self.execution, self.container, "worker-a", now_epoch=100)
            journal._db.execute(
                "UPDATE docker_recovery_executions SET lease_until=NULL WHERE execution_id=?",
                (self.execution,),
            )
            with self.assertRaisesRegex(RecoveryJournalError, "lease state is invalid"):
                journal.record(claim, "candidate_recorded", payload={}, now_epoch=101)

    def test_finish_rejects_invalid_claim_types(self):
        with SQLiteDockerRecoveryJournal(self.path) as journal:
            for invalid_claim in (None, object(), "not-a-claim"):
                with self.subTest(claim=type(invalid_claim).__name__):
                    with self.assertRaisesRegex(RecoveryJournalError, "valid recovery claim"):
                        journal.finish(invalid_claim, outcome="completed", now_epoch=100)

    def test_finish_rejects_corrupted_persisted_lease_state(self):
        with SQLiteDockerRecoveryJournal(self.path) as journal:
            claim = journal.claim(self.execution, self.container, "worker-a", now_epoch=100)
            journal._db.execute(
                "UPDATE docker_recovery_executions SET lease_until=NULL WHERE execution_id=?",
                (self.execution,),
            )
            with self.assertRaisesRegex(RecoveryJournalError, "lease state is invalid"):
                journal.finish(claim, outcome="completed", now_epoch=101)

    def test_execution_id_cannot_be_rebound_to_another_container(self):
        with SQLiteDockerRecoveryJournal(self.path) as journal:
            journal.claim(self.execution, self.container, "worker-a", now_epoch=100)
            with self.assertRaises(RecoveryJournalError):
                journal.claim(self.execution, "b" * 64, "worker-b", now_epoch=101)

    def test_stale_worker_cannot_append_after_lease_expiry_or_reclaim(self):
        with SQLiteDockerRecoveryJournal(self.path) as journal:
            first = journal.claim(self.execution, self.container, "worker-a", now_epoch=100, lease_seconds=30)
            second = journal.claim(self.execution, self.container, "worker-b", now_epoch=130, lease_seconds=30)
            with self.assertRaises(RecoveryJournalError):
                journal.record(first, "candidate_recorded", payload={}, now_epoch=131)
            journal.record(second, "rejected_recorded", payload={"reason": "duplicate"}, now_epoch=132)
            self.assertEqual([e.event_type for e in journal.events(self.execution)],
                             ["reserved", "lease_expired", "reserved", "rejected_recorded"])

    def test_events_are_persisted_across_reopen_and_database_is_append_only_by_api(self):
        with SQLiteDockerRecoveryJournal(self.path) as journal:
            claim = journal.claim(self.execution, self.container, "worker-a", now_epoch=100)
            journal.finish(claim, outcome="blocked", now_epoch=110)
        with SQLiteDockerRecoveryJournal(self.path) as journal:
            self.assertEqual(len(journal.events(self.execution)), 2)
        with sqlite3.connect(self.path) as connection:
            count = connection.execute("SELECT COUNT(*) FROM docker_recovery_events").fetchone()[0]
            self.assertEqual(count, 2)
            with self.assertRaises(sqlite3.IntegrityError):
                connection.execute("UPDATE docker_recovery_events SET payload_json='{}'")
            with self.assertRaises(sqlite3.IntegrityError):
                connection.execute("DELETE FROM docker_recovery_events")

    def test_finish_event_insert_is_rolled_back_if_process_crashes_before_state_update(self):
        with SQLiteDockerRecoveryJournal(self.path) as journal:
            journal.claim(
                self.execution, self.container, "worker-a", now_epoch=100,
            )

        crash_script = """
import hashlib
import os
import sqlite3
import sys

connection = sqlite3.connect(sys.argv[1], timeout=10)
connection.execute("PRAGMA busy_timeout=10000")
connection.execute("BEGIN IMMEDIATE")
connection.execute(
    "INSERT INTO docker_recovery_events "
    "(idempotency_key,execution_id,container_id,event_type,payload_json,occurred_at) "
    "VALUES(?,?,?,?,?,?)",
    (
        hashlib.sha256(b"exec-001:1:completed").hexdigest(),
        "exec-001", "a" * 64, "completed",
        '{"generation":1,"reason":"","worker_id":"worker-a"}', 110,
    ),
)
# Simulate abrupt death after the terminal event insert but before the
# execution row is changed and before the transaction commits.
os._exit(24)
"""
        crashed = subprocess.run(
            [sys.executable, "-c", crash_script, str(self.path)],
            capture_output=True,
            text=True,
            timeout=15,
            check=False,
        )
        self.assertEqual(crashed.returncode, 24, crashed.stderr)

        with SQLiteDockerRecoveryJournal(self.path) as journal:
            row = journal._db.execute(
                "SELECT status,worker_id,lease_until FROM docker_recovery_executions "
                "WHERE execution_id=?", (self.execution,),
            ).fetchone()
            self.assertEqual(row["status"], "reserved")
            self.assertEqual(row["worker_id"], "worker-a")
            self.assertIsNotNone(row["lease_until"])
            self.assertEqual(
                [event.event_type for event in journal.events(self.execution)],
                ["reserved"],
            )
            self.assertEqual(
                journal._db.execute("PRAGMA integrity_check").fetchone()[0],
                "ok",
            )

    def test_uncommitted_wal_transaction_is_rolled_back_after_process_crash(self):
        with SQLiteDockerRecoveryJournal(self.path) as journal:
            journal.claim(self.execution, self.container, "worker-a", now_epoch=100)

        crash_script = """
import os
import sqlite3
import sys

connection = sqlite3.connect(sys.argv[1], timeout=10)
connection.execute("PRAGMA busy_timeout=10000")
connection.execute("BEGIN IMMEDIATE")
connection.execute(
    "UPDATE docker_recovery_executions "
    "SET status='completed', worker_id=NULL, lease_until=NULL "
    "WHERE execution_id='exec-001'"
)
connection.execute(
    "INSERT INTO docker_recovery_events "
    "(idempotency_key, execution_id, container_id, event_type, payload_json, occurred_at) "
    "VALUES ('crash-uncommitted-event', 'exec-001', ?, 'completed', '{}', 102)",
    ("a" * 64,),
)
os._exit(23)
"""
        crashed = subprocess.run(
            [sys.executable, "-c", crash_script, str(self.path)],
            capture_output=True,
            text=True,
            timeout=15,
            check=False,
        )
        self.assertEqual(crashed.returncode, 23, crashed.stderr)

        with SQLiteDockerRecoveryJournal(self.path) as journal:
            status = journal._db.execute(
                "SELECT status FROM docker_recovery_executions WHERE execution_id=?",
                (self.execution,),
            ).fetchone()["status"]
            self.assertEqual(status, "reserved")
            self.assertEqual(
                [event.event_type for event in journal.events(self.execution)],
                ["reserved"],
            )
            self.assertEqual(
                journal._db.execute("PRAGMA integrity_check").fetchone()[0],
                "ok",
            )

    def test_event_payload_size_is_bounded_and_transaction_rolls_back(self):
        with SQLiteDockerRecoveryJournal(self.path) as journal:
            claim = journal.claim(self.execution, self.container, "worker-a", now_epoch=100)
            with self.assertRaises(RecoveryJournalError):
                journal.record(claim, "candidate_recorded",
                               payload={"large": "x" * 17_000}, now_epoch=101)
            self.assertEqual([e.event_type for e in journal.events(self.execution)], ["reserved"])

    def test_claim_rejects_timestamp_outside_sqlite_integer_range(self):
        with SQLiteDockerRecoveryJournal(self.path) as journal:
            with self.assertRaisesRegex(RecoveryJournalError, "SQLite INTEGER range"):
                journal.claim(
                    self.execution, self.container, "worker-a",
                    now_epoch=(1 << 63) - 1, lease_seconds=30,
                )
            self.assertEqual(journal.events(self.execution), ())

    def test_record_rejects_timestamp_outside_sqlite_integer_range(self):
        with SQLiteDockerRecoveryJournal(self.path) as journal:
            claim = journal.claim(self.execution, self.container, "worker-a", now_epoch=100)
            with self.assertRaisesRegex(RecoveryJournalError, "SQLite INTEGER"):
                journal.record(
                    claim, "candidate_recorded", payload={},
                    now_epoch=(1 << 63),
                )
            self.assertEqual([event.event_type for event in journal.events(self.execution)], ["reserved"])

    def test_finish_rejects_timestamp_outside_sqlite_integer_range(self):
        with SQLiteDockerRecoveryJournal(self.path) as journal:
            claim = journal.claim(self.execution, self.container, "worker-a", now_epoch=100)
            with self.assertRaisesRegex(RecoveryJournalError, "SQLite INTEGER"):
                journal.finish(
                    claim, outcome="completed", now_epoch=(1 << 63),
                )
            self.assertEqual([event.event_type for event in journal.events(self.execution)], ["reserved"])

    def test_invalid_claim_inputs_and_outcomes_fail_closed(self):
        with SQLiteDockerRecoveryJournal(self.path) as journal:
            with self.assertRaises(RecoveryJournalError):
                journal.claim("../bad", self.container, "worker-a", now_epoch=1)
            with self.assertRaises(RecoveryJournalError):
                journal.claim(self.execution, "short", "worker-a", now_epoch=1)
            with self.assertRaises(RecoveryJournalError):
                journal.claim(self.execution, self.container, "worker-a", now_epoch=1, lease_seconds=5)
            claim = journal.claim(self.execution, self.container, "worker-a", now_epoch=100)
            with self.assertRaises(RecoveryJournalError):
                journal.finish(claim, outcome="deleted", now_epoch=101)


    def test_concurrent_first_open_initializes_schema_once(self):
        barrier = Barrier(2)

        def open_journal(_):
            barrier.wait(timeout=5)
            with SQLiteDockerRecoveryJournal(self.path) as journal:
                return {
                    row["name"] for row in journal._db.execute(
                        "SELECT name FROM sqlite_master WHERE name NOT LIKE 'sqlite_%'"
                    )
                }

        with ThreadPoolExecutor(max_workers=2) as pool:
            schemas = list(pool.map(open_journal, (1, 2)))

        required = {
            "docker_recovery_executions",
            "docker_recovery_events",
            "idx_docker_recovery_events_execution",
            "docker_recovery_events_no_update",
            "docker_recovery_events_no_delete",
        }
        self.assertEqual(schemas[0], required)
        self.assertEqual(schemas[1], required)

    def test_startup_rejects_missing_append_only_guard_in_existing_journal(self):
        with SQLiteDockerRecoveryJournal(self.path) as journal:
            claim = journal.claim(self.execution, self.container, "worker-a", now_epoch=100)
            journal.finish(claim, outcome="completed", now_epoch=101)
            journal._db.execute("DROP TRIGGER docker_recovery_events_no_delete")
            journal._db.commit()

        with self.assertRaisesRegex(RecoveryJournalError, "missing schema objects"):
            SQLiteDockerRecoveryJournal(self.path)

    def test_startup_rejects_missing_event_index(self):
        with SQLiteDockerRecoveryJournal(self.path):
            pass
        with sqlite3.connect(self.path) as connection:
            connection.execute("DROP INDEX idx_docker_recovery_events_execution")
            connection.commit()

        with self.assertRaisesRegex(RecoveryJournalError, "missing schema objects"):
            SQLiteDockerRecoveryJournal(self.path)

    def test_startup_rejects_unexpected_schema_object(self):
        with SQLiteDockerRecoveryJournal(self.path):
            pass
        with sqlite3.connect(self.path) as connection:
            connection.execute(
                "CREATE VIEW unexpected_recovery_view AS "
                "SELECT execution_id FROM docker_recovery_executions"
            )
            connection.commit()

        with self.assertRaisesRegex(RecoveryJournalError, "unexpected schema objects"):
            SQLiteDockerRecoveryJournal(self.path)

    def test_startup_rejects_existing_journal_with_schema_tables_removed(self):
        with SQLiteDockerRecoveryJournal(self.path):
            pass
        with sqlite3.connect(self.path) as connection:
            connection.execute("DROP TABLE docker_recovery_executions")
            connection.execute("DROP TABLE docker_recovery_events")
            connection.commit()

        with self.assertRaisesRegex(RecoveryJournalError, "missing schema objects"):
            SQLiteDockerRecoveryJournal(self.path)

    def test_startup_closes_connection_when_existing_journal_is_damaged(self):
        from unittest.mock import patch

        connections = []
        real_connect = sqlite3.connect

        def tracked_connect(*args, **kwargs):
            connection = real_connect(*args, **kwargs)
            connections.append(connection)
            return connection

        with SQLiteDockerRecoveryJournal(self.path) as journal:
            journal._db.execute("DROP TRIGGER docker_recovery_events_no_delete")
            journal._db.commit()

        with patch("orchestrator.execution_recovery_journal.sqlite3.connect", side_effect=tracked_connect):
            with self.assertRaises(RecoveryJournalError):
                SQLiteDockerRecoveryJournal(self.path)

        self.assertEqual(len(connections), 1)
        with self.assertRaises(sqlite3.ProgrammingError):
            connections[0].execute("SELECT 1")



    def test_startup_rejects_same_named_but_weakened_append_only_trigger(self):
        with SQLiteDockerRecoveryJournal(self.path):
            pass
        with sqlite3.connect(self.path) as connection:
            connection.execute("DROP TRIGGER docker_recovery_events_no_update")
            connection.execute("""
                CREATE TRIGGER docker_recovery_events_no_update
                BEFORE UPDATE ON docker_recovery_events
                WHEN NEW.payload_json = OLD.payload_json
                BEGIN SELECT RAISE(ABORT, 'recovery events are append-only'); END
            """)

        with self.assertRaisesRegex(RecoveryJournalError, "incompatible definition"):
            SQLiteDockerRecoveryJournal(self.path)

    def test_startup_rejects_same_named_but_weakened_table_constraint(self):
        with SQLiteDockerRecoveryJournal(self.path):
            pass
        with sqlite3.connect(self.path) as connection:
            connection.execute("DROP TABLE docker_recovery_events")
            connection.execute("""
                CREATE TABLE docker_recovery_events (
                    event_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    idempotency_key TEXT NOT NULL UNIQUE,
                    execution_id TEXT NOT NULL,
                    container_id TEXT NOT NULL,
                    event_type TEXT NOT NULL,
                    payload_json TEXT NOT NULL,
                    occurred_at INTEGER NOT NULL
                )
            """)
            connection.execute("""
                CREATE INDEX idx_docker_recovery_events_execution
                ON docker_recovery_events(execution_id, event_id)
            """)
            connection.execute("""
                CREATE TRIGGER docker_recovery_events_no_update
                BEFORE UPDATE ON docker_recovery_events
                BEGIN SELECT RAISE(ABORT, 'recovery events are append-only'); END
            """)
            connection.execute("""
                CREATE TRIGGER docker_recovery_events_no_delete
                BEFORE DELETE ON docker_recovery_events
                BEGIN SELECT RAISE(ABORT, 'recovery events are append-only'); END
            """)

        with self.assertRaisesRegex(RecoveryJournalError, "incompatible definition"):
            SQLiteDockerRecoveryJournal(self.path)


    def test_record_rejects_non_json_payload_values_without_leaking_encoder_errors(self):
        with SQLiteDockerRecoveryJournal(self.path) as journal:
            claim = journal.claim(self.execution, self.container, "worker-a", now_epoch=100)
            invalid_payloads = (
                {"value": float("nan")},
                {"value": object()},
                {"value": "\ud800"},
            )
            cyclic = {}
            cyclic["self"] = cyclic
            invalid_payloads += (cyclic,)
            for payload in invalid_payloads:
                with self.subTest(payload_type=type(payload.get("value", payload)).__name__):
                    with self.assertRaisesRegex(RecoveryJournalError, "UTF-8 JSON-serializable"):
                        journal.record(
                            claim, "candidate_recorded", payload=payload, now_epoch=101,
                        )
            self.assertEqual(
                [event.event_type for event in journal.events(self.execution)],
                ["reserved"],
            )

    def test_events_rejects_malformed_persisted_json(self):
        with SQLiteDockerRecoveryJournal(self.path) as journal:
            journal.claim(self.execution, self.container, "worker-a", now_epoch=100)
            journal._db.execute("DROP TRIGGER docker_recovery_events_no_update")
            journal._db.execute(
                "UPDATE docker_recovery_events SET payload_json='not-json'"
            )
            with self.assertRaisesRegex(RecoveryJournalError, "malformed"):
                journal.events(self.execution)

    def test_events_rejects_non_object_persisted_json(self):
        with SQLiteDockerRecoveryJournal(self.path) as journal:
            journal.claim(self.execution, self.container, "worker-a", now_epoch=100)
            journal._db.execute("DROP TRIGGER docker_recovery_events_no_update")
            journal._db.execute(
                "UPDATE docker_recovery_events SET payload_json='[]'"
            )
            with self.assertRaisesRegex(RecoveryJournalError, "JSON object"):
                journal.events(self.execution)


    def test_events_rejects_duplicate_json_object_keys(self):
        with SQLiteDockerRecoveryJournal(self.path) as journal:
            journal.claim(self.execution, self.container, "worker-a", now_epoch=100)
            journal._db.execute("DROP TRIGGER docker_recovery_events_no_update")
            journal._db.execute(
                """UPDATE docker_recovery_events
                   SET payload_json='{"worker_id":"worker-a","worker_id":"worker-b"}'"""
            )
            with self.assertRaisesRegex(RecoveryJournalError, "malformed"):
                journal.events(self.execution)

    def test_events_rejects_nonstandard_json_constants(self):
        with SQLiteDockerRecoveryJournal(self.path) as journal:
            journal.claim(self.execution, self.container, "worker-a", now_epoch=100)
            journal._db.execute("DROP TRIGGER docker_recovery_events_no_update")
            journal._db.execute(
                "UPDATE docker_recovery_events SET payload_json='{\"value\":NaN}'"
            )
            with self.assertRaisesRegex(RecoveryJournalError, "malformed"):
                journal.events(self.execution)

    def test_events_rejects_oversized_persisted_payload(self):
        with SQLiteDockerRecoveryJournal(self.path) as journal:
            journal.claim(self.execution, self.container, "worker-a", now_epoch=100)
            journal._db.execute("DROP TRIGGER docker_recovery_events_no_update")
            oversized = '{"value":"' + ("x" * 16_400) + '"}'
            journal._db.execute(
                "UPDATE docker_recovery_events SET payload_json=?", (oversized,)
            )
            with self.assertRaisesRegex(RecoveryJournalError, "16 KiB"):
                journal.events(self.execution)


    def test_claim_rejects_corrupted_persisted_generation(self):
        with SQLiteDockerRecoveryJournal(self.path) as journal:
            journal.claim(self.execution, self.container, "worker-a", now_epoch=100)
            journal._db.execute("PRAGMA ignore_check_constraints=ON")
            journal._db.execute(
                "UPDATE docker_recovery_executions SET generation=0 WHERE execution_id=?",
                (self.execution,),
            )
            with self.assertRaisesRegex(RecoveryJournalError, "generation is invalid"):
                journal.claim(self.execution, self.container, "worker-b", now_epoch=500)

    def test_claim_rejects_generation_increment_beyond_sqlite_integer_range(self):
        with SQLiteDockerRecoveryJournal(self.path) as journal:
            journal.claim(self.execution, self.container, "worker-a", now_epoch=100)
            journal._db.execute(
                "UPDATE docker_recovery_executions SET generation=? WHERE execution_id=?",
                ((1 << 63) - 1, self.execution),
            )
            with self.assertRaisesRegex(RecoveryJournalError, "generation cannot be incremented"):
                journal.claim(
                    self.execution, self.container, "worker-b", now_epoch=500,
                )
            row = journal._db.execute(
                "SELECT generation,worker_id FROM docker_recovery_executions WHERE execution_id=?",
                (self.execution,),
            ).fetchone()
            self.assertEqual(row["generation"], (1 << 63) - 1)
            self.assertEqual(row["worker_id"], "worker-a")
            self.assertEqual(
                [event.event_type for event in journal.events(self.execution)],
                ["reserved"],
            )

    def test_claim_rejects_corrupted_persisted_status(self):
        with SQLiteDockerRecoveryJournal(self.path) as journal:
            journal.claim(self.execution, self.container, "worker-a", now_epoch=100)
            journal._db.execute("PRAGMA ignore_check_constraints=ON")
            journal._db.execute(
                "UPDATE docker_recovery_executions SET status='unknown' WHERE execution_id=?",
                (self.execution,),
            )
            with self.assertRaisesRegex(RecoveryJournalError, "state is invalid"):
                journal.claim(self.execution, self.container, "worker-b", now_epoch=500)

    def test_claim_rejects_terminal_execution_with_active_lease(self):
        with SQLiteDockerRecoveryJournal(self.path) as journal:
            journal.claim(self.execution, self.container, "worker-a", now_epoch=100)
            journal._db.execute(
                "UPDATE docker_recovery_executions SET status='completed' WHERE execution_id=?",
                (self.execution,),
            )
            with self.assertRaisesRegex(RecoveryJournalError, "terminal execution has an active lease"):
                journal.claim(self.execution, self.container, "worker-b", now_epoch=500)


    def test_claim_rejects_corrupted_persisted_worker_id(self):
        with SQLiteDockerRecoveryJournal(self.path) as journal:
            journal.claim(self.execution, self.container, "worker-a", now_epoch=100)
            journal._db.execute(
                "UPDATE docker_recovery_executions SET worker_id='invalid worker' WHERE execution_id=?",
                (self.execution,),
            )
            with self.assertRaisesRegex(RecoveryJournalError, "lease state is invalid"):
                journal.claim(self.execution, self.container, "worker-b", now_epoch=500)

    def test_claim_rejects_negative_persisted_lease_timestamp(self):
        with SQLiteDockerRecoveryJournal(self.path) as journal:
            journal.claim(self.execution, self.container, "worker-a", now_epoch=100)
            journal._db.execute(
                "UPDATE docker_recovery_executions SET lease_until=-1 WHERE execution_id=?",
                (self.execution,),
            )
            with self.assertRaisesRegex(RecoveryJournalError, "lease state is invalid"):
                journal.claim(self.execution, self.container, "worker-b", now_epoch=500)



    def test_events_rejects_corrupted_persisted_event_metadata(self):
        mutations = (
            ("event_id", "event_id=-1"),
            ("idempotency_key", "idempotency_key='not-a-digest'"),
            ("container_id", "container_id='short'"),
            ("event_type", "event_type='unknown'"),
            ("occurred_at", "occurred_at=-1"),
        )
        for name, assignment in mutations:
            with self.subTest(field=name):
                path = Path(self.temp.name) / f"corrupt-event-{name}.sqlite"
                with SQLiteDockerRecoveryJournal(path) as journal:
                    journal.claim(self.execution, self.container, "worker-a", now_epoch=100)
                    journal._db.execute("DROP TRIGGER docker_recovery_events_no_update")
                    journal._db.execute("PRAGMA ignore_check_constraints=ON")
                    journal._db.execute(
                        f"UPDATE docker_recovery_events SET {assignment}"
                    )
                    with self.assertRaisesRegex(
                        RecoveryJournalError, "event metadata is invalid"
                    ):
                        journal.events(self.execution)


    def test_execution_reads_reject_corrupted_persisted_identity_and_timestamp(self):
        mutations = (
            ("container_id", "container_id='short'"),
            ("updated_at", "updated_at=-1"),
            ("updated_at_type", "updated_at='not-an-integer'"),
        )
        for name, assignment in mutations:
            with self.subTest(field=name):
                path = Path(self.temp.name) / f"corrupt-execution-{name}.sqlite"
                with SQLiteDockerRecoveryJournal(path) as journal:
                    journal.claim(self.execution, self.container, "worker-a", now_epoch=100)
                    journal._db.execute("PRAGMA ignore_check_constraints=ON")
                    journal._db.execute(
                        f"UPDATE docker_recovery_executions SET {assignment} WHERE execution_id=?",
                        (self.execution,),
                    )
                    with self.assertRaisesRegex(
                        RecoveryJournalError, "Persisted execution (identity|update timestamp) is invalid"
                    ):
                        journal.get_execution(self.execution)

if __name__ == "__main__":
    unittest.main()
