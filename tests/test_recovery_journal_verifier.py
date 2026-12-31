import hashlib
import sqlite3
import tempfile
import unittest
from pathlib import Path

from orchestrator.execution_recovery_journal import SQLiteDockerRecoveryJournal
from orchestrator.recovery_journal_verifier import verify_recovery_journal


class RecoveryJournalVerifierTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.path = Path(self.temp.name) / "journal.sqlite"

    def tearDown(self):
        self.temp.cleanup()

    def test_valid_active_and_terminal_history_passes(self):
        with SQLiteDockerRecoveryJournal(self.path) as journal:
            claim = journal.claim("exec-a", "a" * 64, "worker-a", now_epoch=100)
            journal.record(
                claim, "candidate_recorded", payload={"candidate": True}, now_epoch=101,
            )
            journal.finish(claim, outcome="completed", now_epoch=102)
        report = verify_recovery_journal(self.path)
        self.assertTrue(report["ok"])
        self.assertTrue(report["read_only"])
        self.assertEqual(report["execution_count"], 1)
        self.assertEqual(report["event_count"], 3)
        self.assertEqual(report["issues"], [])

    def test_explicit_null_candidate_generation_is_rejected(self):
        with SQLiteDockerRecoveryJournal(self.path) as journal:
            claim = journal.claim("exec-a", "a" * 64, "worker-a", now_epoch=100)
            journal.record(
                claim, "candidate_recorded", payload={"candidate": True, "generation": None},
                now_epoch=101,
            )
        report = verify_recovery_journal(self.path)
        self.assertFalse(report["ok"])
        self.assertIn("evidence_generation_mismatch", {x["code"] for x in report["issues"]})

    def test_candidate_idempotency_key_is_checked_without_payload_generation(self):
        with SQLiteDockerRecoveryJournal(self.path) as journal:
            claim = journal.claim("exec-a", "a" * 64, "worker-a", now_epoch=100)
            journal.record(
                claim, "candidate_recorded", payload={"candidate": True}, now_epoch=101,
            )
        with sqlite3.connect(self.path) as connection:
            connection.execute("DROP TRIGGER docker_recovery_events_no_update")
            connection.execute(
                "UPDATE docker_recovery_events SET idempotency_key=? "
                "WHERE event_type='candidate_recorded'",
                ("0" * 64,),
            )
        report = verify_recovery_journal(self.path)
        self.assertFalse(report["ok"])
        self.assertIn("idempotency_key_mismatch", {x["code"] for x in report["issues"]})

    def test_invalid_active_worker_id_is_reported(self):
        with SQLiteDockerRecoveryJournal(self.path) as journal:
            journal.claim("exec-a", "a" * 64, "worker-a", now_epoch=100)
        with sqlite3.connect(self.path) as connection:
            connection.execute(
                "UPDATE docker_recovery_executions SET worker_id='invalid worker' "
                "WHERE execution_id='exec-a'"
            )
        report = verify_recovery_journal(self.path)
        self.assertFalse(report["ok"])
        self.assertIn("invalid_active_lease", {x["code"] for x in report["issues"]})

    def test_negative_active_lease_timestamp_is_reported(self):
        with SQLiteDockerRecoveryJournal(self.path) as journal:
            journal.claim("exec-a", "a" * 64, "worker-a", now_epoch=100)
        with sqlite3.connect(self.path) as connection:
            connection.execute(
                "UPDATE docker_recovery_executions SET lease_until=-1 "
                "WHERE execution_id='exec-a'"
            )
        report = verify_recovery_journal(self.path)
        self.assertFalse(report["ok"])
        self.assertIn("invalid_active_lease", {x["code"] for x in report["issues"]})

    def test_active_lease_must_match_reservation_event(self):
        with SQLiteDockerRecoveryJournal(self.path) as journal:
            journal.claim(
                "exec-a", "a" * 64, "worker-a", now_epoch=100,
                lease_seconds=60,
            )
        with sqlite3.connect(self.path) as connection:
            connection.execute(
                "UPDATE docker_recovery_executions SET lease_until=999 "
                "WHERE execution_id='exec-a'"
            )
        report = verify_recovery_journal(self.path)
        self.assertFalse(report["ok"])
        self.assertIn(
            "reservation_lease_mismatch",
            {issue["code"] for issue in report["issues"]},
        )

    def test_expired_event_cannot_precede_reservation_deadline(self):
        with SQLiteDockerRecoveryJournal(self.path) as journal:
            journal.claim(
                "exec-a", "a" * 64, "worker-a", now_epoch=100,
                lease_seconds=30,
            )
            journal.claim(
                "exec-a", "a" * 64, "worker-b", now_epoch=130,
                lease_seconds=30,
            )
        with sqlite3.connect(self.path) as connection:
            connection.execute("DROP TRIGGER docker_recovery_events_no_update")
            connection.execute(
                "UPDATE docker_recovery_events SET occurred_at=129 "
                "WHERE event_type='lease_expired'"
            )
        report = verify_recovery_journal(self.path)
        self.assertFalse(report["ok"])
        self.assertIn(
            "lease_expired_before_deadline",
            {issue["code"] for issue in report["issues"]},
        )

    def test_expiration_event_must_name_reserved_worker(self):
        with SQLiteDockerRecoveryJournal(self.path) as journal:
            journal.claim(
                "exec-a", "a" * 64, "worker-a", now_epoch=100,
                lease_seconds=30,
            )
            journal.claim(
                "exec-a", "a" * 64, "worker-b", now_epoch=130,
                lease_seconds=30,
            )
        with sqlite3.connect(self.path) as connection:
            connection.execute("DROP TRIGGER docker_recovery_events_no_update")
            connection.execute(
                "UPDATE docker_recovery_events SET payload_json=? "
                "WHERE event_type='lease_expired'",
                ('{"generation":1,"previous_worker":"worker-forged"}',),
            )
        report = verify_recovery_journal(self.path)
        self.assertFalse(report["ok"])
        self.assertIn(
            "lease_expiration_owner_mismatch",
            {issue["code"] for issue in report["issues"]},
        )

    def test_expired_generation_history_passes(self):
        with SQLiteDockerRecoveryJournal(self.path) as journal:
            journal.claim("exec-a", "a" * 64, "worker-a", now_epoch=100, lease_seconds=30)
            claim = journal.claim(
                "exec-a", "a" * 64, "worker-b", now_epoch=130, lease_seconds=30,
            )
            journal.finish(claim, outcome="blocked", now_epoch=131)
        report = verify_recovery_journal(self.path)
        self.assertTrue(report["ok"], report["issues"])

    def test_out_of_order_generation_events_are_rejected(self):
        with SQLiteDockerRecoveryJournal(self.path) as journal:
            journal.claim(
                "exec-a", "a" * 64, "worker-a", now_epoch=100,
                lease_seconds=30,
            )
            journal.claim(
                "exec-a", "a" * 64, "worker-b", now_epoch=130,
                lease_seconds=30,
            )

        with sqlite3.connect(self.path) as connection:
            connection.execute("DROP TRIGGER docker_recovery_events_no_update")
            # Rewrite event IDs to simulate a persisted history where generation
            # 2 is reserved before generation 1 is marked expired.
            connection.execute(
                "UPDATE docker_recovery_events SET event_id=100 WHERE event_type='lease_expired'"
            )
            connection.execute(
                "UPDATE docker_recovery_events SET event_id=2 WHERE event_type='reserved' "
                "AND json_extract(payload_json, '$.generation')=2"
            )
            connection.execute(
                "UPDATE docker_recovery_events SET event_id=3 WHERE event_id=100"
            )

        report = verify_recovery_journal(self.path)
        self.assertFalse(report["ok"])
        codes = {issue["code"] for issue in report["issues"]}
        self.assertTrue(
            {"invalid_generation_transition", "event_without_active_generation"} & codes
        )

    def test_extra_schema_object_is_reported(self):
        with SQLiteDockerRecoveryJournal(self.path):
            pass
        with sqlite3.connect(self.path) as connection:
            connection.execute(
                "CREATE VIEW unexpected_recovery_view AS "
                "SELECT execution_id FROM docker_recovery_executions"
            )
        report = verify_recovery_journal(self.path)
        self.assertFalse(report["ok"])
        self.assertIn("schema_object_set_mismatch", {x["code"] for x in report["issues"]})

    def test_weakened_append_only_trigger_is_reported(self):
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
        report = verify_recovery_journal(self.path)
        self.assertFalse(report["ok"])
        self.assertIn("schema_definition_mismatch", {x["code"] for x in report["issues"]})

    def test_missing_event_index_is_reported(self):
        with SQLiteDockerRecoveryJournal(self.path):
            pass
        with sqlite3.connect(self.path) as connection:
            connection.execute("DROP INDEX idx_docker_recovery_events_execution")
        report = verify_recovery_journal(self.path)
        self.assertFalse(report["ok"])
        self.assertIn("schema_object_set_mismatch", {x["code"] for x in report["issues"]})

    def test_expired_current_generation_is_rejected_for_active_execution(self):
        with SQLiteDockerRecoveryJournal(self.path) as journal:
            journal.claim("exec-a", "a" * 64, "worker-a", now_epoch=100)
        with sqlite3.connect(self.path) as connection:
            connection.execute(
                "INSERT INTO docker_recovery_events "
                "(idempotency_key,execution_id,container_id,event_type,payload_json,occurred_at) "
                "VALUES(?,?,?,?,?,?)",
                (
                    hashlib.sha256(b"exec-a:1:lease_expired").hexdigest(),
                    "exec-a", "a" * 64, "lease_expired",
                    '{"generation":1,"previous_worker":"worker-a"}', 130,
                ),
            )
        report = verify_recovery_journal(self.path)
        self.assertFalse(report["ok"])
        self.assertIn("expired_current_generation", {x["code"] for x in report["issues"]})

    def test_missing_current_reservation_is_reported(self):
        with SQLiteDockerRecoveryJournal(self.path):
            pass
        with sqlite3.connect(self.path) as connection:
            connection.execute(
                "INSERT INTO docker_recovery_executions "
                "(execution_id,container_id,status,worker_id,lease_until,generation,updated_at) "
                "VALUES(?,?,?,?,?,?,?)",
                ("exec-missing", "a" * 64, "reserved", "worker-a", 200, 1, 100),
            )
        report = verify_recovery_journal(self.path)
        self.assertFalse(report["ok"])
        self.assertIn("missing_or_duplicate_current_reservation", {x["code"] for x in report["issues"]})

    def test_malformed_payload_json_is_reported(self):
        with SQLiteDockerRecoveryJournal(self.path) as journal:
            claim = journal.claim("exec-a", "a" * 64, "worker-a", now_epoch=100)
        with sqlite3.connect(self.path) as connection:
            connection.execute("DROP TRIGGER docker_recovery_events_no_update")
            connection.execute(
                "UPDATE docker_recovery_events SET payload_json='not-json'"
            )
        report = verify_recovery_journal(self.path)
        self.assertFalse(report["ok"])
        self.assertIn("invalid_payload_json", {x["code"] for x in report["issues"]})

    def test_noncanonical_duplicate_and_nonfinite_payloads_are_reported(self):
        invalid_payloads = (
            '{"worker_id":"worker-a","worker_id":"worker-b"}',
            '{"value":NaN}',
            '{"value":Infinity}',
            '{ "worker_id" : "worker-a" }',
            '{"value":"x"}' + (" " * 16_400),
        )
        for raw in invalid_payloads:
            with self.subTest(payload_prefix=raw[:40]):
                with SQLiteDockerRecoveryJournal(self.path) as journal:
                    journal.claim("exec-a", "a" * 64, "worker-a", now_epoch=100)
                with sqlite3.connect(self.path) as connection:
                    connection.execute("DROP TRIGGER docker_recovery_events_no_update")
                    connection.execute(
                        "UPDATE docker_recovery_events SET payload_json=?", (raw,)
                    )
                connection.close()
                report = verify_recovery_journal(self.path)
                self.assertFalse(report["ok"])
                self.assertIn(
                    "invalid_payload_json", {issue["code"] for issue in report["issues"]}
                )
                self.path.unlink(missing_ok=True)
                for suffix in ("-wal", "-shm"):
                    Path(str(self.path) + suffix).unlink(missing_ok=True)

    def test_identity_mismatch_is_reported(self):
        with SQLiteDockerRecoveryJournal(self.path) as journal:
            journal.claim("exec-a", "a" * 64, "worker-a", now_epoch=100)
        with sqlite3.connect(self.path) as connection:
            connection.execute("DROP TRIGGER docker_recovery_events_no_update")
            connection.execute(
                "UPDATE docker_recovery_events SET container_id=?",
                ("b" * 64,),
            )
        report = verify_recovery_journal(self.path)
        self.assertFalse(report["ok"])
        self.assertIn("container_identity_mismatch", {x["code"] for x in report["issues"]})

    def test_invalid_event_timestamp_is_reported(self):
        with SQLiteDockerRecoveryJournal(self.path) as journal:
            journal.claim("exec-a", "a" * 64, "worker-a", now_epoch=100)
        with sqlite3.connect(self.path) as connection:
            connection.execute("DROP TRIGGER docker_recovery_events_no_update")
            connection.execute("UPDATE docker_recovery_events SET occurred_at=-1")
        report = verify_recovery_journal(self.path)
        self.assertFalse(report["ok"])
        self.assertIn("invalid_event_timestamp", {x["code"] for x in report["issues"]})

    def test_invalid_idempotency_key_is_reported(self):
        with SQLiteDockerRecoveryJournal(self.path) as journal:
            journal.claim("exec-a", "a" * 64, "worker-a", now_epoch=100)
        with sqlite3.connect(self.path) as connection:
            connection.execute("DROP TRIGGER docker_recovery_events_no_update")
            connection.execute("UPDATE docker_recovery_events SET idempotency_key='bad'")
        report = verify_recovery_journal(self.path)
        self.assertFalse(report["ok"])
        self.assertIn("invalid_idempotency_key", {x["code"] for x in report["issues"]})

    def test_invalid_execution_timestamp_is_reported(self):
        with SQLiteDockerRecoveryJournal(self.path) as journal:
            journal.claim("exec-a", "a" * 64, "worker-a", now_epoch=100)
        with sqlite3.connect(self.path) as connection:
            connection.execute(
                "UPDATE docker_recovery_executions SET updated_at=-1 WHERE execution_id='exec-a'"
            )
        report = verify_recovery_journal(self.path)
        self.assertFalse(report["ok"])
        self.assertIn("invalid_execution_timestamp", {x["code"] for x in report["issues"]})

    def test_active_execution_timestamp_must_match_reservation_event(self):
        with SQLiteDockerRecoveryJournal(self.path) as journal:
            journal.claim("exec-a", "a" * 64, "worker-a", now_epoch=100)
        with sqlite3.connect(self.path) as connection:
            connection.execute(
                "UPDATE docker_recovery_executions SET updated_at=101 WHERE execution_id='exec-a'"
            )
        report = verify_recovery_journal(self.path)
        self.assertFalse(report["ok"])
        self.assertIn("execution_timestamp_mismatch", {x["code"] for x in report["issues"]})

    def test_terminal_execution_timestamp_must_match_completion_event(self):
        with SQLiteDockerRecoveryJournal(self.path) as journal:
            claim = journal.claim("exec-a", "a" * 64, "worker-a", now_epoch=100)
            journal.finish(claim, outcome="completed", now_epoch=102)
        with sqlite3.connect(self.path) as connection:
            connection.execute(
                "UPDATE docker_recovery_executions SET updated_at=103 WHERE execution_id='exec-a'"
            )
        report = verify_recovery_journal(self.path)
        self.assertFalse(report["ok"])
        self.assertIn("execution_timestamp_mismatch", {x["code"] for x in report["issues"]})

    def test_row_limit_fails_closed_without_materializing_history(self):
        with SQLiteDockerRecoveryJournal(self.path) as journal:
            claim = journal.claim("exec-a", "a" * 64, "worker-a", now_epoch=100)
            journal.finish(claim, outcome="blocked", now_epoch=101)
        report = verify_recovery_journal(self.path, max_rows=1)
        self.assertFalse(report["ok"])
        self.assertTrue(report["truncated"])
        self.assertIn("row_limit_exceeded", {x["code"] for x in report["issues"]})

    def test_extreme_generation_is_bounded_and_reported(self):
        with SQLiteDockerRecoveryJournal(self.path) as journal:
            journal.claim("exec-a", "a" * 64, "worker-a", now_epoch=100)
        with sqlite3.connect(self.path) as connection:
            connection.execute(
                "UPDATE docker_recovery_executions SET generation=? WHERE execution_id=?",
                (10**12, "exec-a"),
            )
        report = verify_recovery_journal(self.path)
        self.assertFalse(report["ok"])
        self.assertIn("generation_gap", {x["code"] for x in report["issues"]})

    def test_missing_file_and_invalid_limit_are_rejected(self):
        with self.assertRaises(FileNotFoundError):
            verify_recovery_journal(self.path)
        self.path.touch()
        with self.assertRaises(ValueError):
            verify_recovery_journal(self.path, max_rows=0)


if __name__ == "__main__":
    unittest.main()
