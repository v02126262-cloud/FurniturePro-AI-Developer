import sqlite3
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier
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
        barrier = Barrier(2)

        def attempt(worker):
            # Each thread owns its own SQLite connection.
            with SQLiteDockerRecoveryJournal(self.path) as journal:
                barrier.wait(timeout=5)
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

    def test_claim_fails_closed_on_malformed_persisted_lease(self):
        for column, value in (("lease_until", None), ("worker_id", None), ("generation", 0)):
            with self.subTest(column=column):
                with tempfile.TemporaryDirectory() as directory:
                    path = Path(directory) / "recovery.sqlite"
                    with SQLiteDockerRecoveryJournal(path) as journal:
                        journal.claim(self.execution, self.container, "worker-a", now_epoch=100)
                        if column == "generation":
                            # Bypass the schema CHECK only to simulate on-disk corruption.
                            journal._db.execute("PRAGMA ignore_check_constraints=ON")
                        journal._db.execute(
                            f"UPDATE docker_recovery_executions SET {column}=? WHERE execution_id=?",
                            (value, self.execution),
                        )
                        journal._db.commit()
                        before = journal._db.execute(
                            "SELECT status,worker_id,lease_until,generation FROM docker_recovery_executions WHERE execution_id=?",
                            (self.execution,),
                        ).fetchone()
                        with self.assertRaises(RecoveryJournalError):
                            journal.claim(
                                self.execution, self.container, "worker-b", now_epoch=10_000,
                            )
                        after = journal._db.execute(
                            "SELECT status,worker_id,lease_until,generation FROM docker_recovery_executions WHERE execution_id=?",
                            (self.execution,),
                        ).fetchone()
                        self.assertEqual(tuple(after), tuple(before))
                        self.assertEqual(
                            [event.event_type for event in journal.events(self.execution)],
                            ["reserved"],
                        )

    def test_repeated_event_is_idempotent_and_payload_conflict_fails(self):
        with SQLiteDockerRecoveryJournal(self.path) as journal:
            claim = journal.claim(self.execution, self.container, "worker-a", now_epoch=100)
            payload = {"reason": "stale container"}
            self.assertTrue(journal.record(claim, "candidate_recorded", payload=payload, now_epoch=101))
            self.assertFalse(journal.record(claim, "candidate_recorded", payload=payload, now_epoch=102))
            with self.assertRaises(RecoveryJournalError):
                journal.record(claim, "candidate_recorded", payload={"reason": "different"}, now_epoch=102)
            self.assertEqual(len(journal.events(self.execution)), 2)

    def test_replay_rejects_idempotency_key_bound_to_another_execution(self):
        with SQLiteDockerRecoveryJournal(self.path) as journal:
            claim = journal.claim(
                self.execution, self.container, "worker-a", now_epoch=100,
            )
            journal.record(
                claim, "candidate_recorded", payload={"candidate": "x"},
                now_epoch=101,
            )
            # Simulate persisted journal corruption while preserving the unique key
            # and all other event fields. A replay must not accept another execution.
            journal._db.execute(
                "DROP TRIGGER docker_recovery_events_no_update"
            )
            journal._db.execute(
                "UPDATE docker_recovery_events SET execution_id=? "
                "WHERE idempotency_key=?",
                ("exec-other", journal._event_key(
                    claim.execution_id, claim.generation, "candidate_recorded",
                )),
            )
            with self.assertRaises(RecoveryJournalError):
                journal.record(
                    claim, "candidate_recorded", payload={"candidate": "x"},
                    now_epoch=102,
                )

    def test_forged_claim_with_boolean_generation_is_rejected(self):
        from orchestrator.execution_recovery_journal import RecoveryClaim

        with SQLiteDockerRecoveryJournal(self.path) as journal:
            claim = journal.claim(self.execution, self.container, "worker-a", now_epoch=100)
            forged = RecoveryClaim(
                claim.execution_id, claim.container_id, claim.worker_id,
                True, claim.lease_until,
            )
            with self.assertRaises(RecoveryJournalError):
                journal.record(
                    forged, "candidate_recorded", payload={"candidate": True}, now_epoch=101,
                )
            with self.assertRaises(RecoveryJournalError):
                journal.finish(forged, outcome="completed", now_epoch=101)

    def test_claim_with_forged_lease_deadline_is_rejected(self):
        from orchestrator.execution_recovery_journal import RecoveryClaim

        with SQLiteDockerRecoveryJournal(self.path) as journal:
            claim = journal.claim(
                self.execution, self.container, "worker-a",
                now_epoch=100, lease_seconds=60,
            )
            forged = RecoveryClaim(
                claim.execution_id, claim.container_id, claim.worker_id,
                claim.generation, claim.lease_until + 1,
            )
            with self.assertRaises(RecoveryJournalError):
                journal.record(
                    forged, "candidate_recorded", payload={"candidate": "x"},
                    now_epoch=101,
                )
            with self.assertRaises(RecoveryJournalError):
                journal.finish(forged, outcome="completed", now_epoch=101)
            # The genuine lease remains usable after forged attempts.
            self.assertTrue(journal.record(
                claim, "candidate_recorded", payload={"candidate": "x"},
                now_epoch=102,
            ))

    def test_record_and_finish_fail_closed_on_malformed_persisted_claim(self):
        for column, value in (("lease_until", None), ("worker_id", None)):
            for operation in ("record", "finish"):
                with self.subTest(column=column, operation=operation):
                    with tempfile.TemporaryDirectory() as directory:
                        path = Path(directory) / "recovery.sqlite"
                        with SQLiteDockerRecoveryJournal(path) as journal:
                            claim = journal.claim(
                                self.execution, self.container, "worker-a", now_epoch=100,
                            )
                            journal._db.execute(
                                f"UPDATE docker_recovery_executions SET {column}=? WHERE execution_id=?",
                                (value, self.execution),
                            )
                            journal._db.commit()
                            with self.assertRaises(RecoveryJournalError):
                                if operation == "record":
                                    journal.record(
                                        claim, "candidate_recorded", payload={"candidate": True},
                                        now_epoch=101,
                                    )
                                else:
                                    journal.finish(
                                        claim, outcome="completed", now_epoch=101,
                                    )
                            self.assertFalse(journal._db.in_transaction)
                            self.assertEqual(
                                [event.event_type for event in journal.events(self.execution)],
                                ["reserved"],
                            )

    def test_non_claim_is_rejected_with_domain_error(self):
        with SQLiteDockerRecoveryJournal(self.path) as journal:
            with self.assertRaises(RecoveryJournalError):
                journal.finish(None, outcome="completed", now_epoch=100)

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

    def test_event_payload_size_is_bounded_and_transaction_rolls_back(self):
        with SQLiteDockerRecoveryJournal(self.path) as journal:
            claim = journal.claim(self.execution, self.container, "worker-a", now_epoch=100)
            with self.assertRaises(RecoveryJournalError):
                journal.record(claim, "candidate_recorded",
                               payload={"large": "x" * 17_000}, now_epoch=101)
            self.assertEqual([e.event_type for e in journal.events(self.execution)], ["reserved"])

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


if __name__ == "__main__":
    unittest.main()
