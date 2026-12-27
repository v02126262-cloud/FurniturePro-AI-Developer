import sqlite3
import tempfile
import threading
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

from orchestrator.provider_attempt_coordinator import (
    ProviderAttemptError, SQLiteProviderAttemptCoordinator,
)
from orchestrator.token_quota import DailyTokenUsageLedger


class SQLiteProviderAttemptCoordinatorTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.path = Path(self.temp.name) / "worker.sqlite3"
        self.now = datetime(2026, 12, 26, 12, 0, tzinfo=timezone.utc)
        self._initialize_database()

    def tearDown(self):
        self.temp.cleanup()

    def _initialize_database(self):
        db = sqlite3.connect(self.path)
        db.row_factory = sqlite3.Row
        db.executescript("""
            CREATE TABLE queued_tasks (
                task_id TEXT PRIMARY KEY, status TEXT NOT NULL, worker_id TEXT,
                lease_generation INTEGER NOT NULL, lease_until TEXT
            );
            CREATE TABLE provider_daily_usage (
                provider_id TEXT NOT NULL, utc_date TEXT NOT NULL,
                requests INTEGER NOT NULL CHECK(requests >= 0),
                PRIMARY KEY(provider_id, utc_date)
            );
            CREATE TABLE provider_request_events (
                event_id INTEGER PRIMARY KEY AUTOINCREMENT,
                attempt_id TEXT NOT NULL, occurred_at TEXT NOT NULL,
                provider_id TEXT NOT NULL, model_id TEXT NOT NULL, role TEXT NOT NULL,
                task_id TEXT, phase TEXT,
                event_type TEXT NOT NULL CHECK(event_type IN
                    ('started','response_received','transport_error_unknown','provider_rejected','not_sent'))
            );
            INSERT INTO queued_tasks(task_id,status,worker_id,lease_generation,lease_until)
            VALUES('task-1','claimed','worker-1',7,'2026-12-26T13:00:00+00:00');
        """)
        db.commit()
        db.close()

    def _prepare(self, coordinator, attempt_id="attempt-1", **overrides):
        args = dict(
            attempt_id=attempt_id, task_id="task-1", worker_id="worker-1",
            lease_generation=7, provider_id="openrouter", model_id="model:free",
            role="engineer", phase="implementation", request_digest="a" * 64,
            daily_limit=2, now=self.now,
        )
        args.update(overrides)
        return coordinator.prepare_attempt(**args)

    def _configure_token_budget(self, provider_id="openrouter", model_id="model:free", daily_limit=1000):
        with DailyTokenUsageLedger(self.path) as ledger:
            ledger.configure_limit(provider_id, model_id, daily_limit, self.now)

    def test_token_reservation_is_atomic_and_replay_returns_same_identity(self):
        self._configure_token_budget()
        db = sqlite3.connect(self.path)
        coordinator = SQLiteProviderAttemptCoordinator(db)
        first = self._prepare(coordinator, token_daily_limit=1000, max_tokens_per_request=250)
        replay = self._prepare(coordinator, token_daily_limit=1000, max_tokens_per_request=250)
        self.assertEqual(first.token_reservation_id, replay.token_reservation_id)
        self.assertEqual(first.reserved_max_tokens, 250)
        self.assertEqual(
            db.execute("SELECT COUNT(*) FROM provider_token_reservation_events WHERE event_type='reserved'").fetchone()[0],
            1,
        )
        self.assertEqual(db.execute("SELECT COUNT(*) FROM provider_token_reservations").fetchone()[0], 1)
        db.close()

    def test_token_reservation_replay_rejects_changed_ceiling(self):
        self._configure_token_budget()
        db = sqlite3.connect(self.path)
        coordinator = SQLiteProviderAttemptCoordinator(db)
        self._prepare(coordinator, token_daily_limit=1000, max_tokens_per_request=250)
        with self.assertRaisesRegex(ProviderAttemptError, "token reservation policy"):
            self._prepare(coordinator, token_daily_limit=1000, max_tokens_per_request=300)
        self.assertEqual(db.execute("SELECT COUNT(*) FROM provider_token_reservations").fetchone()[0], 1)
        db.close()

    def test_dispatch_intent_is_atomic_and_idempotent(self):
        self._configure_token_budget()
        db = sqlite3.connect(self.path)
        coordinator = SQLiteProviderAttemptCoordinator(db)
        prepared = self._prepare(coordinator, token_daily_limit=1000, max_tokens_per_request=250)
        dispatched = coordinator.mark_dispatch_intent(prepared.attempt_id, self.now)
        self.assertEqual(dispatched.state, "dispatch_intent")
        with self.assertRaisesRegex(ProviderAttemptError, "already durable"):
            coordinator.mark_dispatch_intent(prepared.attempt_id, self.now)
        self.assertEqual(
            db.execute(
                "SELECT COUNT(*) FROM provider_token_reservation_events "
                "WHERE reservation_id=? AND event_type='dispatch_intent'",
                (prepared.token_reservation_id,),
            ).fetchone()[0],
            1,
        )
        self.assertEqual(
            db.execute("SELECT state FROM provider_attempts WHERE attempt_id=?",
                       (prepared.attempt_id,)).fetchone()[0],
            "dispatch_intent",
        )
        db.close()

    def test_replay_rejects_attempt_state_that_conflicts_with_token_journal(self):
        self._configure_token_budget()
        db = sqlite3.connect(self.path)
        coordinator = SQLiteProviderAttemptCoordinator(db)
        prepared = self._prepare(coordinator, token_daily_limit=1000, max_tokens_per_request=250)
        coordinator.mark_dispatch_intent(prepared.attempt_id, self.now)
        db.execute(
            "UPDATE provider_attempts SET state='prepared' WHERE attempt_id=?",
            (prepared.attempt_id,),
        )
        db.commit()
        with self.assertRaisesRegex(ProviderAttemptError, "state conflicts"):
            self._prepare(coordinator, token_daily_limit=1000, max_tokens_per_request=250)
        self.assertEqual(
            db.execute("SELECT COUNT(*) FROM provider_token_reservation_events WHERE event_type='dispatch_intent'").fetchone()[0],
            1,
        )
        db.close()

    def test_dispatch_intent_rolls_back_both_journals_on_trigger_rejection(self):
        self._configure_token_budget()
        db = sqlite3.connect(self.path)
        coordinator = SQLiteProviderAttemptCoordinator(db)
        prepared = self._prepare(coordinator, token_daily_limit=1000, max_tokens_per_request=250)
        db.execute("""CREATE TRIGGER reject_dispatch BEFORE INSERT ON provider_token_reservation_events
                      WHEN NEW.event_type='dispatch_intent'
                      BEGIN SELECT RAISE(ABORT, 'injected dispatch failure'); END""")
        db.commit()
        with self.assertRaisesRegex(ProviderAttemptError, "persist provider dispatch intent"):
            coordinator.mark_dispatch_intent(prepared.attempt_id, self.now)
        self.assertEqual(
            db.execute("SELECT state FROM provider_attempts WHERE attempt_id=?",
                       (prepared.attempt_id,)).fetchone()[0],
            "prepared",
        )
        self.assertEqual(
            db.execute("SELECT COUNT(*) FROM provider_token_reservation_events WHERE event_type='dispatch_intent'").fetchone()[0],
            0,
        )
        db.close()

    def test_dispatch_intent_rejects_terminal_or_missing_reservation(self):
        self._configure_token_budget()
        db = sqlite3.connect(self.path)
        coordinator = SQLiteProviderAttemptCoordinator(db)
        prepared = self._prepare(coordinator, token_daily_limit=1000, max_tokens_per_request=250)
        # Simulate a broken coordinator pointer without damaging the ledger schema.
        db.execute(
            "UPDATE provider_attempts SET token_reservation_id='missing-reservation' WHERE attempt_id=?",
            (prepared.attempt_id,),
        )
        db.commit()
        with self.assertRaisesRegex(ProviderAttemptError, "active token reservation"):
            coordinator.mark_dispatch_intent(prepared.attempt_id, self.now)
        self.assertEqual(
            db.execute("SELECT state FROM provider_attempts WHERE attempt_id=?",
                       (prepared.attempt_id,)).fetchone()[0],
            "prepared",
        )
        db.close()

    def test_finalize_success_atomically_settles_exact_usage_and_replays(self):
        self._configure_token_budget()
        db = sqlite3.connect(self.path)
        coordinator = SQLiteProviderAttemptCoordinator(db)
        prepared = self._prepare(coordinator, token_daily_limit=1000, max_tokens_per_request=250)
        coordinator.mark_dispatch_intent(prepared.attempt_id, self.now)
        final = coordinator.finalize_attempt(
            prepared.attempt_id, "success", input_tokens=120, output_tokens=80, now=self.now
        )
        replay = coordinator.finalize_attempt(
            prepared.attempt_id, "success", input_tokens=120, output_tokens=80, now=self.now
        )
        self.assertEqual(final.state, "success")
        self.assertEqual(replay, final)
        self.assertEqual(
            db.execute("SELECT state FROM provider_attempts WHERE attempt_id=?",
                       (prepared.attempt_id,)).fetchone()[0], "success"
        )
        self.assertEqual(db.execute("SELECT COUNT(*) FROM provider_token_reservations").fetchone()[0], 0)
        self.assertEqual(
            db.execute("SELECT COUNT(*) FROM provider_daily_token_events WHERE metered=1").fetchone()[0], 1
        )
        with self.assertRaisesRegex(ProviderAttemptError, "replayed provider usage differs"):
            coordinator.finalize_attempt(
                prepared.attempt_id, "success", input_tokens=80, output_tokens=120, now=self.now
            )
        db.close()

    def test_two_connections_racing_same_terminal_result_record_usage_once(self):
        self._configure_token_budget()
        db = sqlite3.connect(self.path)
        coordinator = SQLiteProviderAttemptCoordinator(db)
        prepared = self._prepare(coordinator, token_daily_limit=1000, max_tokens_per_request=250)
        coordinator.mark_dispatch_intent(prepared.attempt_id, self.now)
        db.close()

        barrier = threading.Barrier(2)
        results = []
        errors = []

        def finalize():
            connection = sqlite3.connect(self.path, timeout=5)
            try:
                worker = SQLiteProviderAttemptCoordinator(connection)
                barrier.wait(timeout=5)
                results.append(worker.finalize_attempt(
                    prepared.attempt_id, "success",
                    input_tokens=120, output_tokens=80, now=self.now,
                ))
            except Exception as exc:
                errors.append(exc)
            finally:
                connection.close()

        threads = [threading.Thread(target=finalize) for _ in range(2)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=10)

        self.assertFalse(any(thread.is_alive() for thread in threads))
        self.assertEqual(errors, [])
        self.assertEqual(len(results), 2)
        self.assertEqual(results[0], results[1])

        verify = sqlite3.connect(self.path)
        self.assertEqual(
            verify.execute(
                "SELECT COUNT(*) FROM provider_daily_token_events WHERE metered=1"
            ).fetchone()[0],
            1,
        )
        self.assertEqual(
            verify.execute(
                "SELECT COUNT(*) FROM provider_token_reservation_events "
                "WHERE reservation_id=? AND event_type='settled'",
                (prepared.token_reservation_id,),
            ).fetchone()[0],
            1,
        )
        self.assertEqual(
            verify.execute(
                "SELECT state FROM provider_attempts WHERE attempt_id=?",
                (prepared.attempt_id,),
            ).fetchone()[0],
            "success",
        )
        verify.close()

    def test_finalize_unknown_records_unmetered_evidence_and_pauses_future_reserve(self):
        self._configure_token_budget()
        db = sqlite3.connect(self.path)
        coordinator = SQLiteProviderAttemptCoordinator(db)
        prepared = self._prepare(coordinator, token_daily_limit=1000, max_tokens_per_request=250)
        coordinator.mark_dispatch_intent(prepared.attempt_id, self.now)
        final = coordinator.finalize_attempt(prepared.attempt_id, "unknown", now=self.now)
        self.assertEqual(final.state, "unknown")
        self.assertEqual(
            db.execute("SELECT COUNT(*) FROM provider_daily_token_events WHERE metered=0").fetchone()[0], 1
        )
        with self.assertRaisesRegex(RuntimeError, "persisted daily token policy|previous provider attempt"):
            self._prepare(coordinator, attempt_id="attempt-2",
                          token_daily_limit=1000, max_tokens_per_request=100)
        db.close()

    def test_finalize_not_sent_releases_only_pre_dispatch_reservation(self):
        self._configure_token_budget()
        db = sqlite3.connect(self.path)
        coordinator = SQLiteProviderAttemptCoordinator(db)
        prepared = self._prepare(coordinator, token_daily_limit=1000, max_tokens_per_request=250)
        final = coordinator.finalize_attempt(prepared.attempt_id, "not_sent", now=self.now)
        self.assertEqual(final.state, "not_sent")
        self.assertEqual(db.execute("SELECT COUNT(*) FROM provider_token_reservations").fetchone()[0], 0)
        self.assertEqual(
            db.execute("SELECT COUNT(*) FROM provider_token_reservation_events WHERE event_type='not_sent'").fetchone()[0], 1
        )
        db.close()

    def test_finalize_rejects_not_sent_after_dispatch_and_rolls_back(self):
        self._configure_token_budget()
        db = sqlite3.connect(self.path)
        coordinator = SQLiteProviderAttemptCoordinator(db)
        prepared = self._prepare(coordinator, token_daily_limit=1000, max_tokens_per_request=250)
        coordinator.mark_dispatch_intent(prepared.attempt_id, self.now)
        with self.assertRaisesRegex(ProviderAttemptError, "state does not permit"):
            coordinator.finalize_attempt(prepared.attempt_id, "not_sent", now=self.now)
        self.assertEqual(
            db.execute("SELECT state FROM provider_attempts WHERE attempt_id=?",
                       (prepared.attempt_id,)).fetchone()[0], "dispatch_intent"
        )
        self.assertEqual(db.execute("SELECT COUNT(*) FROM provider_token_reservations").fetchone()[0], 1)
        db.close()

    def test_finalize_trigger_failure_rolls_back_usage_terminal_and_attempt_state(self):
        self._configure_token_budget()
        db = sqlite3.connect(self.path)
        coordinator = SQLiteProviderAttemptCoordinator(db)
        prepared = self._prepare(coordinator, token_daily_limit=1000, max_tokens_per_request=250)
        coordinator.mark_dispatch_intent(prepared.attempt_id, self.now)
        db.execute("""CREATE TRIGGER reject_terminal BEFORE INSERT ON provider_token_reservation_events
                      WHEN NEW.event_type='settled'
                      BEGIN SELECT RAISE(ABORT, 'injected terminal failure'); END""")
        db.commit()
        with self.assertRaisesRegex(ProviderAttemptError, "finalize provider attempt"):
            coordinator.finalize_attempt(
                prepared.attempt_id, "success", input_tokens=120, output_tokens=80, now=self.now
            )
        self.assertEqual(
            db.execute("SELECT state FROM provider_attempts WHERE attempt_id=?",
                       (prepared.attempt_id,)).fetchone()[0], "dispatch_intent"
        )
        self.assertEqual(db.execute("SELECT COUNT(*) FROM provider_daily_token_events").fetchone()[0], 0)
        self.assertEqual(db.execute("SELECT COUNT(*) FROM provider_token_reservations").fetchone()[0], 1)
        db.close()

    def test_token_reservation_replay_after_settlement_keeps_original_identity(self):
        self._configure_token_budget()
        db = sqlite3.connect(self.path)
        coordinator = SQLiteProviderAttemptCoordinator(db)
        first = self._prepare(coordinator, token_daily_limit=1000, max_tokens_per_request=250)
        coordinator.mark_dispatch_intent(first.attempt_id, self.now)
        coordinator.finalize_attempt(
            first.attempt_id, "success", input_tokens=120, output_tokens=80, now=self.now
        )
        replay = self._prepare(coordinator, token_daily_limit=1000, max_tokens_per_request=250)
        self.assertEqual(replay.token_reservation_id, first.token_reservation_id)
        self.assertEqual(
            db.execute("SELECT COUNT(*) FROM provider_token_reservations").fetchone()[0], 0
        )
        self.assertEqual(
            db.execute(
                "SELECT COUNT(*) FROM provider_token_reservation_events "
                "WHERE reservation_id=? AND event_type='settled'",
                (first.token_reservation_id,),
            ).fetchone()[0],
            1,
        )
        db.close()

    def test_token_reservation_replay_after_unknown_keeps_original_identity(self):
        self._configure_token_budget()
        db = sqlite3.connect(self.path)
        coordinator = SQLiteProviderAttemptCoordinator(db)
        first = self._prepare(coordinator, token_daily_limit=1000, max_tokens_per_request=250)
        coordinator.mark_dispatch_intent(first.attempt_id, self.now)
        coordinator.finalize_attempt(first.attempt_id, "unknown", now=self.now)
        replay = self._prepare(coordinator, token_daily_limit=1000, max_tokens_per_request=250)
        self.assertEqual(replay.token_reservation_id, first.token_reservation_id)
        self.assertEqual(
            db.execute("SELECT COUNT(*) FROM provider_token_reservations").fetchone()[0], 0
        )
        db.close()

    def test_token_reservation_replay_rejects_missing_terminal_usage_evidence(self):
        self._configure_token_budget()
        db = sqlite3.connect(self.path)
        coordinator = SQLiteProviderAttemptCoordinator(db)
        first = self._prepare(coordinator, token_daily_limit=1000, max_tokens_per_request=250)
        coordinator.mark_dispatch_intent(first.attempt_id, self.now)
        coordinator.finalize_attempt(
            first.attempt_id, "success", input_tokens=120, output_tokens=80, now=self.now
        )
        # Simulate external/corrupt storage damage while bypassing the ledger's
        # normal immutability guard; replay must still detect missing evidence.
        db.execute("DROP TRIGGER provider_daily_token_no_delete")
        db.execute(
            "DELETE FROM provider_daily_token_events WHERE event_id=("
            "SELECT usage_event_id FROM provider_token_reservation_events "
            "WHERE reservation_id=? AND event_type='settled')",
            (first.token_reservation_id,),
        )
        db.execute(
            """CREATE TRIGGER provider_daily_token_no_delete
               BEFORE DELETE ON provider_daily_token_events
               BEGIN SELECT RAISE(ABORT, 'token usage events are immutable'); END"""
        )
        db.commit()
        with self.assertRaisesRegex(ProviderAttemptError, "no exact usage evidence"):
            self._prepare(coordinator, token_daily_limit=1000, max_tokens_per_request=250)
        db.close()

    def test_token_reservation_failure_rolls_back_request_attempt_and_quota(self):
        self._configure_token_budget(daily_limit=100)
        db = sqlite3.connect(self.path)
        coordinator = SQLiteProviderAttemptCoordinator(db)
        with self.assertRaisesRegex(RuntimeError, "persisted daily token policy"):
            self._prepare(coordinator, token_daily_limit=1000, max_tokens_per_request=150)
        self.assertEqual(db.execute("SELECT COUNT(*) FROM provider_attempts").fetchone()[0], 0)
        self.assertEqual(db.execute("SELECT COUNT(*) FROM provider_daily_usage").fetchone()[0], 0)
        self.assertEqual(db.execute("SELECT COUNT(*) FROM provider_request_events").fetchone()[0], 0)
        db.close()

    def test_foreign_keys_are_enabled_and_prevent_orphan_reservations(self):
        db = sqlite3.connect(self.path)
        coordinator = SQLiteProviderAttemptCoordinator(db)
        self.assertEqual(db.execute("PRAGMA foreign_keys").fetchone()[0], 1)
        self._prepare(coordinator)
        with self.assertRaises(sqlite3.IntegrityError):
            db.execute(
                "DELETE FROM provider_attempts WHERE attempt_id='attempt-1'"
            )
        db.rollback()
        self.assertEqual(
            db.execute(
                "SELECT COUNT(*) FROM provider_attempt_request_reservations "
                "WHERE attempt_id='attempt-1'"
            ).fetchone()[0],
            1,
        )
        db.close()

    def test_same_attempt_replay_is_idempotent(self):
        db = sqlite3.connect(self.path)
        coordinator = SQLiteProviderAttemptCoordinator(db)
        first = self._prepare(coordinator)
        replay = self._prepare(coordinator)
        self.assertEqual(first, replay)
        self.assertEqual(first.daily_request_count, 1)
        self.assertEqual(db.execute("SELECT requests FROM provider_daily_usage").fetchone()[0], 1)
        self.assertEqual(db.execute("SELECT COUNT(*) FROM provider_attempts").fetchone()[0], 1)
        self.assertEqual(db.execute("SELECT COUNT(*) FROM provider_request_events").fetchone()[0], 1)
        db.close()

    def test_attempt_id_cannot_be_rebound_to_different_request(self):
        db = sqlite3.connect(self.path)
        coordinator = SQLiteProviderAttemptCoordinator(db)
        self._prepare(coordinator)
        with self.assertRaisesRegex(ProviderAttemptError, "different request identity"):
            self._prepare(coordinator, request_digest="b" * 64)
        self.assertEqual(db.execute("SELECT requests FROM provider_daily_usage").fetchone()[0], 1)
        db.close()

    def test_expired_or_stale_claim_is_rejected_without_writes(self):
        db = sqlite3.connect(self.path)
        coordinator = SQLiteProviderAttemptCoordinator(db)
        with self.assertRaisesRegex(ProviderAttemptError, "fencing claim"):
            self._prepare(coordinator, lease_generation=6)
        db.execute(
            "UPDATE queued_tasks SET lease_until=? WHERE task_id='task-1'",
            ((self.now - timedelta(seconds=1)).isoformat(),),
        )
        db.commit()
        with self.assertRaisesRegex(ProviderAttemptError, "expired"):
            self._prepare(coordinator)
        self.assertEqual(db.execute("SELECT COUNT(*) FROM provider_attempts").fetchone()[0], 0)
        self.assertEqual(db.execute("SELECT COUNT(*) FROM provider_daily_usage").fetchone()[0], 0)
        db.close()

    def test_daily_limit_is_serialized_across_different_attempts(self):
        db = sqlite3.connect(self.path)
        coordinator = SQLiteProviderAttemptCoordinator(db)
        self._prepare(coordinator, daily_limit=1)
        with self.assertRaisesRegex(ProviderAttemptError, "Daily provider request limit"):
            self._prepare(coordinator, attempt_id="attempt-2", daily_limit=1)
        self.assertEqual(db.execute("SELECT requests FROM provider_daily_usage").fetchone()[0], 1)
        db.close()

    def test_failure_after_quota_update_rolls_back_everything(self):
        db = sqlite3.connect(self.path)
        coordinator = SQLiteProviderAttemptCoordinator(db)
        db.execute("""
            CREATE TRIGGER reject_provider_journal BEFORE INSERT ON provider_request_events
            BEGIN SELECT RAISE(ABORT, 'injected journal failure'); END
        """)
        db.commit()
        with self.assertRaisesRegex(ProviderAttemptError, "prepare provider attempt"):
            self._prepare(coordinator)
        self.assertEqual(db.execute("SELECT COUNT(*) FROM provider_daily_usage").fetchone()[0], 0)
        self.assertEqual(db.execute("SELECT COUNT(*) FROM provider_attempts").fetchone()[0], 0)
        self.assertEqual(db.execute("SELECT COUNT(*) FROM provider_attempt_request_reservations").fetchone()[0], 0)
        db.close()

    def test_two_connections_racing_same_attempt_return_one_reservation(self):
        barrier = threading.Barrier(2)
        results = []
        errors = []

        def run():
            db = sqlite3.connect(self.path, timeout=5)
            try:
                coordinator = SQLiteProviderAttemptCoordinator(db)
                barrier.wait(timeout=5)
                results.append(self._prepare(coordinator))
            except Exception as exc:
                errors.append(exc)
            finally:
                db.close()

        threads = [threading.Thread(target=run) for _ in range(2)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=10)
        self.assertFalse(any(thread.is_alive() for thread in threads))
        self.assertEqual(errors, [])
        self.assertEqual(len(results), 2)
        self.assertEqual(results[0], results[1])
        db = sqlite3.connect(self.path)
        self.assertEqual(db.execute("SELECT requests FROM provider_daily_usage").fetchone()[0], 1)
        self.assertEqual(db.execute("SELECT COUNT(*) FROM provider_attempts").fetchone()[0], 1)
        self.assertEqual(db.execute("SELECT COUNT(*) FROM provider_request_events").fetchone()[0], 1)
        db.close()


if __name__ == "__main__":
    unittest.main()
