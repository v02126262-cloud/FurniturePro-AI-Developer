import sqlite3
import tempfile
import unittest
from pathlib import Path

from orchestrator.docker_create_attempt_journal import (
    DockerCreateIntent, SQLiteDockerCreateAttemptJournal,
)
from orchestrator.docker_create_attempt_observations import (
    SQLiteDockerCreateObservationJournal,
)
from orchestrator.docker_create_attempt_audit import (
    audit_docker_recovery_journals,
)


class DockerCreateAttemptAuditTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        root = Path(self.temp.name)
        self.base_path = root / "base.sqlite"
        self.obs_path = root / "observations.sqlite"
        self.base = SQLiteDockerCreateAttemptJournal(self.base_path)
        self.obs = SQLiteDockerCreateObservationJournal(self.obs_path)
        self.intent = DockerCreateIntent(
            "a" * 32, "daemon-1", "exec-1", "task-1", "worker-1",
            1, 1, "b" * 64, 100,
        )
        self.base.record_intent(self.intent)

    def tearDown(self):
        self.obs.close()
        self.base.close()
        self.temp.cleanup()

    def append(self, observation_id="1" * 32, at=101):
        return self.obs.append_observation(
            self.base, self.intent.attempt_id,
            observation_id=observation_id, candidate_ids=(),
            inventory_complete=True, observed_daemon_id="daemon-1",
            observed_at=at, source="resolver",
        )

    def test_matching_journals_have_no_issues_and_do_not_mutate(self):
        self.base.record_resolution(
            self.intent.attempt_id, candidate_ids=(), inventory_complete=True,
            observed_daemon_id="daemon-1", resolved_at=101,
        )
        self.append()
        before_base = tuple(self.base._db.execute(
            "SELECT * FROM docker_create_attempts"
        ).fetchall()), tuple(self.base._db.execute(
            "SELECT * FROM docker_create_attempt_resolutions"
        ).fetchall())
        before_obs = tuple(self.obs._db.execute(
            "SELECT * FROM docker_create_attempt_observations"
        ).fetchall())
        report = audit_docker_recovery_journals(self.base, self.obs)
        self.assertEqual(
            [issue.code for issue in report.issues],
            ["cross_database_snapshot_inconclusive", "resolution_observation_unverified"],
        )
        self.assertTrue(report.diagnostic_only)
        self.assertFalse(report.cross_database_atomicity)
        self.assertEqual(before_base, (
            tuple(self.base._db.execute("SELECT * FROM docker_create_attempts").fetchall()),
            tuple(self.base._db.execute("SELECT * FROM docker_create_attempt_resolutions").fetchall()),
        ))
        self.assertEqual(before_obs, tuple(self.obs._db.execute(
            "SELECT * FROM docker_create_attempt_observations"
        ).fetchall()))
        self.assertFalse(self.base._db.in_transaction)
        self.assertFalse(self.obs._db.in_transaction)

    def test_report_always_marks_cross_database_snapshot_as_inconclusive(self):
        report = audit_docker_recovery_journals(self.base, self.obs)
        issues = [i for i in report.issues if i.code == "cross_database_snapshot_inconclusive"]
        self.assertEqual(len(issues), 1)
        self.assertFalse(report.cross_database_atomicity)
        self.assertIn("independent SQLite snapshots", issues[0].detail)

    def test_unrelated_observation_does_not_claim_resolution_correlation(self):
        self.base.record_resolution(
            self.intent.attempt_id, candidate_ids=(), inventory_complete=True,
            observed_daemon_id="daemon-1", resolved_at=101,
        )
        self.obs.append_observation(
            self.base, self.intent.attempt_id,
            observation_id="9" * 32, candidate_ids=("c" * 64,),
            inventory_complete=False, observed_daemon_id="other-daemon",
            observed_at=102, source="operator", reason="independent diagnostic",
        )
        report = audit_docker_recovery_journals(self.base, self.obs)
        matches = [
            issue for issue in report.issues
            if issue.code == "resolution_observation_unverified"
        ]
        self.assertEqual(len(matches), 1)
        self.assertIn("cannot be proven", matches[0].detail)
        self.assertNotIn("resolution_without_observation", {
            issue.code for issue in report.issues
        })

    def test_resolution_without_observation_is_only_an_audit_gap(self):
        self.base.record_resolution(
            self.intent.attempt_id, candidate_ids=(), inventory_complete=True,
            observed_daemon_id="daemon-1", resolved_at=101,
        )
        report = audit_docker_recovery_journals(self.base, self.obs)
        gap = [i for i in report.issues if i.code == "resolution_without_observation"]
        self.assertEqual(len(gap), 1)
        self.assertIn("predate", gap[0].detail)

    def test_orphan_observation_is_reported(self):
        self.append()
        # Simulate an out-of-band orphan while retaining valid evidence:
        self.obs._db.execute("DROP TRIGGER docker_create_attempt_observations_no_update")
        import hashlib, json
        evidence = {
            "observation_id": "2" * 32, "attempt_id": "c" * 32,
            "status": "not_found", "candidate_ids": [],
            "inventory_complete": True, "observed_daemon_id": "daemon-1",
            "observed_at": 101, "source": "resolver", "reason": "",
        }
        digest = hashlib.sha256(json.dumps(
            evidence, sort_keys=True, separators=(",", ":")
        ).encode()).hexdigest()
        self.obs._db.execute(
            "INSERT INTO docker_create_attempt_observations VALUES(?,?,?,?,?,?,?,?,?,?)",
            ("2" * 32, "c" * 32, "not_found", "[]", 1, "daemon-1", 101,
             "resolver", "", digest),
        )
        report = audit_docker_recovery_journals(self.base, self.obs)
        self.assertIn("orphan_observation", {i.code for i in report.issues})

    def test_corrupt_digest_is_reported_without_aborting_audit(self):
        self.append()
        self.obs._db.execute("DROP TRIGGER docker_create_attempt_observations_no_update")
        self.obs._db.execute(
            "UPDATE docker_create_attempt_observations SET reason='tampered'"
        )
        report = audit_docker_recovery_journals(self.base, self.obs)
        self.assertIn("corrupt_observation", {i.code for i in report.issues})


    def test_observation_timestamp_before_intent_is_reported(self):
        import hashlib, json
        evidence = {
            "observation_id": "3" * 32, "attempt_id": self.intent.attempt_id,
            "status": "not_found", "candidate_ids": [],
            "inventory_complete": True, "observed_daemon_id": "daemon-1",
            "observed_at": 99, "source": "resolver", "reason": "",
        }
        digest = hashlib.sha256(json.dumps(
            evidence, sort_keys=True, separators=(",", ":")
        ).encode()).hexdigest()
        self.obs._db.execute(
            "INSERT INTO docker_create_attempt_observations VALUES(?,?,?,?,?,?,?,?,?,?)",
            ("3" * 32, self.intent.attempt_id, "not_found", "[]", 1,
             "daemon-1", 99, "resolver", "", digest),
        )
        report = audit_docker_recovery_journals(self.base, self.obs)
        self.assertIn("timestamp_before_intent", {i.code for i in report.issues})


    def test_first_snapshot_closes_when_second_snapshot_cannot_open(self):
        from unittest.mock import patch

        self.base._db.execute("PRAGMA query_only=ON")
        with patch.object(
            self.obs, "audit_snapshot",
            side_effect=RuntimeError("injected second snapshot failure"),
        ):
            with self.assertRaisesRegex(RuntimeError, "injected second snapshot failure"):
                audit_docker_recovery_journals(self.base, self.obs)
        self.assertFalse(self.base._db.in_transaction)
        self.assertEqual(self.base._db.execute("PRAGMA query_only").fetchone()[0], 1)

    def test_audit_rejects_preexisting_transaction_without_rolling_it_back(self):
        self.base._db.execute("BEGIN")
        self.base._db.execute(
            "INSERT INTO docker_create_attempts VALUES(?,?,?,?,?,?,?,?,?)",
            ("c" * 32, "daemon-1", "exec-2", "task-2", "worker-2",
             1, 1, "d" * 64, 101),
        )
        with self.assertRaisesRegex(RuntimeError, "requires idle SQLite connections"):
            audit_docker_recovery_journals(self.base, self.obs)
        self.assertTrue(self.base._db.in_transaction)
        self.assertEqual(
            self.base._db.execute(
                "SELECT COUNT(*) FROM docker_create_attempts WHERE attempt_id=?",
                ("c" * 32,),
            ).fetchone()[0],
            1,
        )
        self.base._db.rollback()
        self.assertFalse(self.base._db.in_transaction)

    def test_audit_rejects_active_observation_transaction_without_rollback(self):
        self.obs._db.execute("BEGIN")
        self.obs._db.execute(
            "INSERT INTO docker_create_attempt_observations VALUES(?,?,?,?,?,?,?,?,?,?)",
            ("4" * 32, self.intent.attempt_id, "not_found", "[]", 1,
             "daemon-1", 101, "resolver", "", "0" * 64),
        )
        with self.assertRaisesRegex(RuntimeError, "requires idle SQLite connections"):
            audit_docker_recovery_journals(self.base, self.obs)
        self.assertTrue(self.obs._db.in_transaction)
        self.obs._db.rollback()
        self.assertFalse(self.obs._db.in_transaction)

    def test_audit_restores_query_only_settings_after_success(self):
        self.base._db.execute("PRAGMA query_only=ON")
        report = audit_docker_recovery_journals(self.base, self.obs)
        self.assertTrue(report.diagnostic_only)
        self.assertEqual(self.base._db.execute("PRAGMA query_only").fetchone()[0], 1)
        self.assertEqual(self.obs._db.execute("PRAGMA query_only").fetchone()[0], 0)
        self.assertFalse(self.base._db.in_transaction)
        self.assertFalse(self.obs._db.in_transaction)

    def test_audit_restores_query_only_settings_after_query_failure(self):
        self.obs._db.execute("DROP TABLE docker_create_attempt_observations")
        self.base._db.execute("PRAGMA query_only=ON")
        with self.assertRaises(sqlite3.OperationalError):
            audit_docker_recovery_journals(self.base, self.obs)
        self.assertEqual(self.base._db.execute("PRAGMA query_only").fetchone()[0], 1)
        self.assertEqual(self.obs._db.execute("PRAGMA query_only").fetchone()[0], 0)
        self.assertFalse(self.base._db.in_transaction)
        self.assertFalse(self.obs._db.in_transaction)

    def test_read_transactions_close_when_a_journal_query_fails(self):
        self.obs._db.execute("DROP TABLE docker_create_attempt_observations")
        with self.assertRaises(sqlite3.OperationalError):
            audit_docker_recovery_journals(self.base, self.obs)
        self.assertFalse(self.base._db.in_transaction)
        self.assertFalse(self.obs._db.in_transaction)


    def test_corrupt_base_intent_is_reported_without_mutation(self):
        self.base._db.execute("DROP TRIGGER docker_create_attempts_no_update")
        self.base._db.execute("PRAGMA ignore_check_constraints=ON")
        try:
            self.base._db.execute(
                "UPDATE docker_create_attempts SET lease_generation=0 WHERE attempt_id=?",
                (self.intent.attempt_id,),
            )
        finally:
            self.base._db.execute("PRAGMA ignore_check_constraints=OFF")
        before = tuple(self.base._db.execute(
            "SELECT * FROM docker_create_attempts"
        ).fetchall())
        report = audit_docker_recovery_journals(self.base, self.obs)
        self.assertIn("corrupt_intent", {i.code for i in report.issues})
        after = tuple(self.base._db.execute(
            "SELECT * FROM docker_create_attempts"
        ).fetchall())
        self.assertEqual(before, after)
        self.assertFalse(self.base._db.in_transaction)
        self.assertFalse(self.obs._db.in_transaction)

    def test_corrupt_base_resolution_is_reported_without_mutation(self):
        self.base.record_resolution(
            self.intent.attempt_id, candidate_ids=(), inventory_complete=True,
            observed_daemon_id="daemon-1", resolved_at=101,
        )
        self.base._db.execute("DROP TRIGGER docker_create_attempt_resolutions_no_update")
        self.base._db.execute("PRAGMA ignore_check_constraints=ON")
        try:
            self.base._db.execute(
                "UPDATE docker_create_attempt_resolutions SET status='authorized' WHERE attempt_id=?",
                (self.intent.attempt_id,),
            )
        finally:
            self.base._db.execute("PRAGMA ignore_check_constraints=OFF")
        before = tuple(self.base._db.execute(
            "SELECT * FROM docker_create_attempt_resolutions"
        ).fetchall())
        report = audit_docker_recovery_journals(self.base, self.obs)
        self.assertIn("corrupt_resolution", {i.code for i in report.issues})
        after = tuple(self.base._db.execute(
            "SELECT * FROM docker_create_attempt_resolutions"
        ).fetchall())
        self.assertEqual(before, after)
        self.assertFalse(self.base._db.in_transaction)
        self.assertFalse(self.obs._db.in_transaction)

    def test_journal_audit_readers_expose_validated_data(self):
        self.append()
        self.assertEqual(
            self.base.list_intent_ids_for_audit(), (self.intent.attempt_id,)
        )
        self.assertEqual(self.base.list_resolution_ids_for_audit(), ())
        entries = self.obs.read_all_for_audit()
        self.assertEqual(len(entries), 1)
        raw_attempt_id, item, error = entries[0]
        self.assertEqual(raw_attempt_id, self.intent.attempt_id)
        self.assertIsNotNone(item)
        self.assertIsNone(error)

    def test_diagnostic_auditor_uses_public_observation_reader(self):
        import inspect
        import orchestrator.docker_create_attempt_audit as audit_module
        source = inspect.getsource(audit_module)
        self.assertNotIn("._from_row(", source)
        self.assertNotIn("._db", source)
        self.assertNotIn("SELECT * FROM docker_create_attempt_observations", source)
        self.assertIn("read_all_for_audit()", source)
        self.assertIn("list_intent_ids_for_audit()", source)
        self.assertIn("list_resolution_ids_for_audit()", source)
        self.assertIn("audit_snapshot()", source)

    def test_journal_audit_snapshot_owns_and_restores_connection_state(self):
        self.base._db.execute("PRAGMA query_only=ON")
        with self.base.audit_snapshot():
            self.assertTrue(self.base._db.in_transaction)
            self.assertEqual(self.base._db.execute("PRAGMA query_only").fetchone()[0], 1)
        self.assertFalse(self.base._db.in_transaction)
        self.assertEqual(self.base._db.execute("PRAGMA query_only").fetchone()[0], 1)

    def test_snapshot_restores_query_only_when_rollback_fails(self):
        from unittest.mock import patch

        class FailingRollbackConnection:
            def __init__(self):
                self.statements = []
                self.in_transaction = False

            def execute(self, statement):
                self.statements.append(statement)
                if statement == "BEGIN":
                    self.in_transaction = True
                class Result:
                    def fetchone(self):
                        return (0,)
                return Result()

            def rollback(self):
                self.statements.append("ROLLBACK")
                raise sqlite3.OperationalError("injected rollback failure")

        connection = FailingRollbackConnection()
        with patch.object(self.base, "_db", connection):
            with self.assertRaisesRegex(sqlite3.OperationalError, "injected rollback failure"):
                with self.base.audit_snapshot():
                    pass
        self.assertIn("PRAGMA query_only=ON", connection.statements)
        self.assertIn("ROLLBACK", connection.statements)
        self.assertIn("PRAGMA query_only=0", connection.statements)

    def test_exit_stack_closes_both_snapshots_when_one_rollback_fails(self):
        from unittest.mock import patch

        class SnapshotConnection:
            def __init__(self, fail_rollback=False):
                self.in_transaction = False
                self.fail_rollback = fail_rollback
                self.statements = []

            def execute(self, statement):
                self.statements.append(statement)
                if statement == "BEGIN":
                    self.in_transaction = True
                class Result:
                    def fetchone(self):
                        return (0,)
                return Result()

            def rollback(self):
                self.statements.append("ROLLBACK")
                if self.fail_rollback:
                    raise sqlite3.OperationalError("injected rollback failure")
                self.in_transaction = False

        base_connection = SnapshotConnection()
        observation_connection = SnapshotConnection(fail_rollback=True)
        with patch.object(self.base, "_db", base_connection), patch.object(
            self.obs, "_db", observation_connection
        ):
            with self.assertRaisesRegex(sqlite3.OperationalError, "injected rollback failure"):
                audit_docker_recovery_journals(self.base, self.obs)

        # ExitStack must still attempt the earlier-entered base snapshot after
        # the later-entered observation snapshot fails during cleanup.
        self.assertIn("ROLLBACK", observation_connection.statements)
        self.assertIn("ROLLBACK", base_connection.statements)
        self.assertIn("PRAGMA query_only=0", observation_connection.statements)
        self.assertIn("PRAGMA query_only=0", base_connection.statements)
        self.assertFalse(base_connection.in_transaction)
        self.assertTrue(observation_connection.in_transaction)

    def test_snapshot_restores_query_only_when_setup_fails(self):
        from unittest.mock import patch

        class FailingSetupConnection:
            def __init__(self, fail_statement):
                self.fail_statement = fail_statement
                self.statements = []
                self.in_transaction = False

            def execute(self, statement):
                self.statements.append(statement)
                if statement == self.fail_statement:
                    raise sqlite3.OperationalError("injected setup failure")
                if statement == "BEGIN":
                    self.in_transaction = True
                class Result:
                    def fetchone(self):
                        return (0,)
                return Result()

            def rollback(self):
                self.statements.append("ROLLBACK")
                self.in_transaction = False

        for journal in (self.base, self.obs):
            for failing_statement in ("PRAGMA query_only=ON", "BEGIN"):
                connection = FailingSetupConnection(failing_statement)
                with self.subTest(journal=type(journal).__name__, statement=failing_statement):
                    with patch.object(journal, "_db", connection):
                        with self.assertRaisesRegex(sqlite3.OperationalError, "injected setup failure"):
                            with journal.audit_snapshot():
                                pass
                    self.assertIn("PRAGMA query_only=0", connection.statements)
                    self.assertNotIn("ROLLBACK", connection.statements)
                    self.assertFalse(connection.in_transaction)

    def test_journal_audit_snapshot_rejects_foreign_transaction(self):
        self.base._db.execute("BEGIN")
        with self.assertRaisesRegex(RuntimeError, "requires idle SQLite connections"):
            with self.base.audit_snapshot():
                pass
        self.assertTrue(self.base._db.in_transaction)
        self.base._db.rollback()


if __name__ == "__main__":
    unittest.main()
