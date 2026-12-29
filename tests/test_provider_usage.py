import sqlite3
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path

from orchestrator.providers import (
    AdapterResponse, GenerationRequest, ProviderConfig, ProviderError, ProviderFailure, ProviderGateway,
)
from orchestrator.provider_usage import SQLiteProviderUsageLedger


class FixtureAdapter:
    provider_id = "offline"
    model_id = "fixture"

    def __init__(self, output=None, error=None):
        self.output = output
        self.error = error

    def generate(self, request):
        if self.error:
            raise self.error
        return self.output


class ProviderUsageLedgerTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.path = Path(self.temp.name) / "usage.sqlite"

    def tearDown(self):
        self.temp.cleanup()

    def test_records_success_without_storing_prompt_or_completion(self):
        prompt = "private prompt content"
        completion = "private completion content"
        with SQLiteProviderUsageLedger(self.path) as ledger:
            gateway = ProviderGateway(
                ProviderConfig("offline", "fixture", free_tier_only=False),
                FixtureAdapter(completion), telemetry_ledger=ledger,
            )
            result = gateway.generate(GenerationRequest("COORDINATOR", prompt))
            self.assertEqual(result.output_chars, len(completion))
            events = ledger.list_events()
            self.assertEqual(len(events), 1)
            event = events[0]
            self.assertEqual(event["provider_id"], "offline")
            self.assertEqual(event["model_id"], "fixture")
            self.assertEqual(event["role"], "COORDINATOR")
            self.assertEqual(event["input_chars"], len(prompt))
            self.assertEqual(event["output_chars"], len(completion))
            self.assertEqual(event["outcome"], "success")
            self.assertIsNone(event["input_tokens"])
            self.assertIsNone(event["output_tokens"])
            self.assertNotIn(prompt, str(event))
            self.assertNotIn(completion, str(event))

    def test_request_events_are_linked_to_task_role_and_phase(self):
        with SQLiteProviderUsageLedger(self.path) as ledger:
            gateway = ProviderGateway(
                ProviderConfig("offline", "fixture", free_tier_only=False),
                FixtureAdapter("answer"), telemetry_ledger=ledger,
            )
            gateway.generate(GenerationRequest(
                "QA_ENGINEER", "do not persist this prompt",
                task_id="task-42", phase="QA",
            ))
            events = ledger.list_request_events(task_id="task-42", phase="QA")
            self.assertEqual([event["event_type"] for event in events],
                             ["started", "response_received"])
            self.assertTrue(all(event["role"] == "QA_ENGINEER" for event in events))
            self.assertTrue(all(event["task_id"] == "task-42" for event in events))
            self.assertTrue(all(event["phase"] == "QA" for event in events))
            self.assertNotIn("do not persist", str(events))
            self.assertEqual(ledger.list_request_events(task_id="other", phase="QA"), ())

    def test_migrates_legacy_request_events_without_losing_existing_history(self):
        import sqlite3
        connection = sqlite3.connect(self.path)
        connection.execute("""
            CREATE TABLE provider_request_events (
                event_id INTEGER PRIMARY KEY AUTOINCREMENT,
                attempt_id TEXT NOT NULL,
                occurred_at TEXT NOT NULL,
                provider_id TEXT NOT NULL,
                model_id TEXT NOT NULL,
                role TEXT NOT NULL,
                event_type TEXT NOT NULL CHECK (event_type IN
                    ('started', 'response_received', 'transport_error_unknown'))
            )
        """)
        connection.execute(
            """INSERT INTO provider_request_events
               (attempt_id, occurred_at, provider_id, model_id, role, event_type)
               VALUES ('legacy-attempt', '2026-12-19T00:00:00+00:00',
                       'offline', 'fixture', 'QA_ENGINEER', 'started')"""
        )
        connection.commit()
        connection.close()
        with SQLiteProviderUsageLedger(self.path) as ledger:
            columns = {
                row["name"] for row in ledger._connection.execute(
                    "PRAGMA table_info(provider_request_events)"
                )
            }
            self.assertIn("task_id", columns)
            self.assertIn("phase", columns)
            legacy = ledger.unresolved_requests()
            self.assertEqual(len(legacy), 1)
            self.assertEqual(legacy[0]["attempt_id"], "legacy-attempt")
            self.assertIsNone(legacy[0]["task_id"])
            self.assertIsNone(legacy[0]["phase"])
            new_attempt = ledger.begin_request(
                provider_id="offline", model_id="fixture", role="QA_ENGINEER",
                task_id="task-after-migration", phase="QA",
                execution_id="execution-after-migration",
                request_revision="d" * 64,
            )
            ledger.finish_request(new_attempt, "response_received")
            events = ledger.list_request_events(
                task_id="task-after-migration", phase="QA"
            )
            self.assertEqual(len(events), 2)
            self.assertEqual(events[0]["attempt_id"], new_attempt)
            self.assertTrue(all(
                event["execution_id"] == "execution-after-migration"
                and event["request_revision"] == "d" * 64
                for event in events
            ))
            legacy_events = ledger.request_attempt("legacy-attempt")
            self.assertEqual(len(legacy_events), 1)
            self.assertIsNone(legacy_events[0]["execution_id"])
            self.assertIsNone(legacy_events[0]["request_revision"])

    def test_migrates_request_event_check_to_support_confirmed_rejections(self):
        connection = sqlite3.connect(self.path)
        connection.execute("""
            CREATE TABLE provider_request_events (
                event_id INTEGER PRIMARY KEY AUTOINCREMENT,
                attempt_id TEXT NOT NULL,
                occurred_at TEXT NOT NULL,
                provider_id TEXT NOT NULL,
                model_id TEXT NOT NULL,
                role TEXT NOT NULL,
                event_type TEXT NOT NULL CHECK (event_type IN
                    ('started', 'response_received', 'transport_error_unknown'))
            )
        """)
        connection.execute(
            "INSERT INTO provider_request_events "
            "(attempt_id,occurred_at,provider_id,model_id,role,event_type) "
            "VALUES('old-start','2026-12-19T00:00:00+00:00','offline','fixture','QA_ENGINEER','started')"
        )
        connection.commit()
        connection.close()
        with SQLiteProviderUsageLedger(self.path) as ledger:
            schema = ledger._connection.execute(
                "SELECT sql FROM sqlite_master WHERE type='table' AND name='provider_request_events'"
            ).fetchone()["sql"]
            self.assertIn("provider_rejected", schema)
            rows = ledger._connection.execute(
                "SELECT event_id,attempt_id,event_type FROM provider_request_events ORDER BY event_id"
            ).fetchall()
            self.assertEqual([(row["event_id"], row["attempt_id"], row["event_type"]) for row in rows],
                             [(1, "old-start", "started")])
            attempt = ledger.begin_request(
                provider_id="offline", model_id="fixture", role="QA_ENGINEER",
                task_id="rejected-task", phase="QA",
            )
            ledger.finish_request(attempt, "provider_rejected")
            self.assertEqual(
                ledger.list_request_events(task_id="rejected-task", phase="QA")[-1]["event_type"],
                "provider_rejected",
            )

    def test_migrates_request_event_check_to_support_confirmed_rejections(self):
        connection = sqlite3.connect(self.path)
        connection.execute("""
            CREATE TABLE provider_request_events (
                event_id INTEGER PRIMARY KEY AUTOINCREMENT,
                attempt_id TEXT NOT NULL,
                occurred_at TEXT NOT NULL,
                provider_id TEXT NOT NULL,
                model_id TEXT NOT NULL,
                role TEXT NOT NULL,
                event_type TEXT NOT NULL CHECK (event_type IN
                    ('started', 'response_received', 'transport_error_unknown'))
            )
        """)
        connection.execute(
            "INSERT INTO provider_request_events "
            "(attempt_id,occurred_at,provider_id,model_id,role,event_type) "
            "VALUES('old-start','2026-12-19T00:00:00+00:00','offline','fixture','QA_ENGINEER','started')"
        )
        connection.commit()
        connection.close()
        with SQLiteProviderUsageLedger(self.path) as ledger:
            schema = ledger._connection.execute(
                "SELECT sql FROM sqlite_master WHERE type='table' AND name='provider_request_events'"
            ).fetchone()["sql"]
            self.assertIn("provider_rejected", schema)
            rows = ledger._connection.execute(
                "SELECT event_id,attempt_id,event_type FROM provider_request_events ORDER BY event_id"
            ).fetchall()
            self.assertEqual(
                [(row["event_id"], row["attempt_id"], row["event_type"]) for row in rows],
                [(1, "old-start", "started")],
            )
            attempt = ledger.begin_request(
                provider_id="offline", model_id="fixture", role="QA_ENGINEER",
                task_id="rejected-task", phase="QA",
            )
            ledger.finish_request(attempt, "provider_rejected")
            self.assertEqual(
                ledger.list_request_events(task_id="rejected-task", phase="QA")[-1]["event_type"],
                "provider_rejected",
            )
            self.assertEqual(
                [row["attempt_id"] for row in ledger.unresolved_requests()],
                ["old-start"],
            )
            with self.assertRaises(sqlite3.IntegrityError):
                ledger._connection.execute(
                    "UPDATE provider_request_events SET role='OTHER' WHERE attempt_id='old-start'"
                )

    def test_request_attempt_persists_execution_and_revision_lineage(self):
        revision = "a" * 64
        with SQLiteProviderUsageLedger(self.path) as ledger:
            gateway = ProviderGateway(
                ProviderConfig("offline", "fixture", free_tier_only=False),
                FixtureAdapter("answer"), telemetry_ledger=ledger,
            )
            result = gateway.generate(GenerationRequest(
                "QA_ENGINEER", "private prompt", task_id="task-lineage",
                phase="QA", execution_id="execution-7", request_revision=revision,
            ))
            events = ledger.request_attempt(result.attempt_id)
            self.assertEqual([row["event_type"] for row in events], ["started", "response_received"])
            self.assertTrue(all(row["execution_id"] == "execution-7" for row in events))
            self.assertTrue(all(row["request_revision"] == revision for row in events))

    def test_request_attempt_rejects_partial_execution_lineage(self):
        with SQLiteProviderUsageLedger(self.path) as ledger:
            with self.assertRaises(ValueError):
                ledger.begin_request(
                    provider_id="offline", model_id="fixture", role="QA_ENGINEER",
                    task_id="task-lineage", phase="QA", execution_id="execution-7",
                )
            with self.assertRaises(ValueError):
                ledger.begin_request(
                    provider_id="offline", model_id="fixture", role="QA_ENGINEER",
                    task_id="task-lineage", phase="QA",
                    execution_id="execution-7", request_revision="not-a-digest",
                )

    def test_request_context_requires_task_and_phase_together(self):
        with SQLiteProviderUsageLedger(self.path) as ledger:
            with self.assertRaises(ValueError):
                ledger.begin_request(
                    provider_id="offline", model_id="fixture", role="QA",
                    task_id="task-42",
                )
            with self.assertRaises(ValueError):
                ledger.begin_request(
                    provider_id="offline", model_id="fixture", role="QA",
                    task_id="../unsafe", phase="QA",
                )

    def test_successful_request_has_durable_start_and_response_events(self):
        with SQLiteProviderUsageLedger(self.path) as ledger:
            gateway = ProviderGateway(
                ProviderConfig("offline", "fixture", free_tier_only=False),
                FixtureAdapter("answer"), telemetry_ledger=ledger,
            )
            gateway.generate(GenerationRequest("QA_ENGINEER", "sensitive prompt"))
            rows = ledger._connection.execute(
                "SELECT event_type FROM provider_request_events ORDER BY event_id"
            ).fetchall()
            self.assertEqual([row["event_type"] for row in rows], ["started", "response_received"])
            self.assertEqual(ledger.unresolved_requests(), ())
            self.assertNotIn("sensitive prompt", str(rows))

    def test_confirmed_rate_limit_is_journaled_as_rejected_and_remains_typed(self):
        failure = ProviderFailure(
            "rate limited", failure_class="rate_limited",
            request_outcome="rejected", safe_to_retry=True,
            retry_after_seconds=25,
        )
        with SQLiteProviderUsageLedger(self.path) as ledger:
            gateway = ProviderGateway(
                ProviderConfig("offline", "fixture", free_tier_only=False),
                FixtureAdapter(error=failure), telemetry_ledger=ledger,
            )
            with self.assertRaises(ProviderFailure) as caught:
                gateway.generate(GenerationRequest("QA_ENGINEER", "bounded prompt"))
            self.assertTrue(caught.exception.safe_to_retry)
            self.assertEqual(caught.exception.retry_after_seconds, 25)
            rows = ledger._connection.execute(
                "SELECT event_type FROM provider_request_events ORDER BY event_id"
            ).fetchall()
            self.assertEqual([row["event_type"] for row in rows], ["started", "provider_rejected"])
            self.assertEqual(ledger.unresolved_requests(), ())
            event = ledger.list_events()[0]
            self.assertEqual(event["outcome"], "provider_error")
            self.assertEqual(event["error_type"], "ProviderFailure")

    def test_ambiguous_provider_failure_stays_unresolved_in_gateway_journal(self):
        failure = ProviderFailure(
            "provider outcome unknown", failure_class="unknown",
            request_outcome="ambiguous", safe_to_retry=False,
        )
        with SQLiteProviderUsageLedger(self.path) as ledger:
            gateway = ProviderGateway(
                ProviderConfig("offline", "fixture", free_tier_only=False),
                FixtureAdapter(error=failure), telemetry_ledger=ledger,
            )
            with self.assertRaises(ProviderFailure):
                gateway.generate(GenerationRequest("QA_ENGINEER", "bounded prompt"))
            unresolved = ledger.unresolved_requests()
            self.assertEqual(len(unresolved), 1)
            self.assertEqual(unresolved[0]["terminal_event_type"], "transport_error_unknown")

    def test_transport_failure_is_marked_ambiguous_without_retry(self):
        with SQLiteProviderUsageLedger(self.path) as ledger:
            adapter = FixtureAdapter(error=TimeoutError("connection interrupted"))
            gateway = ProviderGateway(
                ProviderConfig("offline", "fixture", free_tier_only=False),
                adapter, telemetry_ledger=ledger,
            )
            with self.assertRaises(ProviderError):
                gateway.generate(GenerationRequest("QA_ENGINEER", "private prompt"))
            rows = ledger._connection.execute(
                "SELECT event_type FROM provider_request_events ORDER BY event_id"
            ).fetchall()
            self.assertEqual(
                [row["event_type"] for row in rows],
                ["started", "transport_error_unknown"],
            )
            self.assertEqual(adapter.error.__class__, TimeoutError)
            self.assertEqual(len(ledger.list_events()), 1)

    def test_crashed_started_request_is_visible_for_manual_reconciliation(self):
        with SQLiteProviderUsageLedger(self.path) as ledger:
            attempt_id = ledger.begin_request(
                provider_id="offline", model_id="fixture", role="SPECIALIST_ENGINEER"
            )
        with SQLiteProviderUsageLedger(self.path) as reopened:
            unresolved = reopened.unresolved_requests()
            self.assertEqual(len(unresolved), 1)
            self.assertEqual(unresolved[0]["attempt_id"], attempt_id)
            self.assertEqual(unresolved[0]["event_type"], "started")

    def test_transport_error_unknown_remains_unresolved_until_operator_reconciliation(self):
        with SQLiteProviderUsageLedger(self.path) as ledger:
            gateway = ProviderGateway(
                ProviderConfig("offline", "fixture", free_tier_only=False),
                FixtureAdapter(error=TimeoutError("timeout")), telemetry_ledger=ledger,
            )
            with self.assertRaises(ProviderError):
                gateway.generate(GenerationRequest("QA_ENGINEER", "bounded prompt"))
            unresolved = ledger.unresolved_requests()
            self.assertEqual(len(unresolved), 1)
            self.assertEqual(unresolved[0]["terminal_event_type"], "transport_error_unknown")
            record = ledger.reconcile_request(
                unresolved[0]["attempt_id"], actor_id="operator-1",
                resolution="confirmed_not_received", evidence_ref="provider-case-42",
            )
            self.assertEqual(record["resolution"], "confirmed_not_received")
            self.assertEqual(ledger.unresolved_requests(), ())
            self.assertEqual(len(ledger.list_reconciliations()), 1)

    def test_indeterminate_reconciliation_remains_visible_and_response_cannot_be_reconciled(self):
        with SQLiteProviderUsageLedger(self.path) as ledger:
            attempt_id = ledger.begin_request(
                provider_id="offline", model_id="fixture", role="SPECIALIST_ENGINEER"
            )
            ledger.reconcile_request(
                attempt_id, actor_id="operator-1", resolution="indeterminate",
                evidence_ref="provider-case-43",
            )
            self.assertEqual(len(ledger.unresolved_requests()), 1)
            received_id = ledger.begin_request(
                provider_id="offline", model_id="fixture", role="QA"
            )
            ledger.finish_request(received_id, "response_received")
            with self.assertRaises(ValueError):
                ledger.reconcile_request(
                    received_id, actor_id="operator-1",
                    resolution="confirmed_received", evidence_ref="provider-case-44",
                )

    def test_same_reconciliation_attestation_is_idempotent(self):
        with SQLiteProviderUsageLedger(self.path) as ledger:
            attempt_id = ledger.begin_request(
                provider_id="offline", model_id="fixture", role="QA",
            )
            first = ledger.reconcile_request(
                attempt_id, actor_id="operator-1",
                resolution="confirmed_not_received", evidence_ref="provider-case-55",
            )
            second = ledger.reconcile_request(
                attempt_id, actor_id="operator-1",
                resolution="confirmed_not_received", evidence_ref="provider-case-55",
            )
            self.assertEqual(first, second)
            self.assertEqual(len(ledger.list_reconciliations()), 1)
            with self.assertRaisesRegex(ValueError, "different reconciliation attestation"):
                ledger.reconcile_request(
                    attempt_id, actor_id="operator-2",
                    resolution="confirmed_not_received", evidence_ref="provider-case-55",
                )

    def test_reconciliation_is_single_and_append_only(self):
        with SQLiteProviderUsageLedger(self.path) as ledger:
            attempt_id = ledger.begin_request(
                provider_id="offline", model_id="fixture", role="QA"
            )
            ledger.reconcile_request(
                attempt_id, actor_id="operator-1",
                resolution="confirmed_received", evidence_ref="provider-case-45",
            )
            with self.assertRaises(ValueError):
                ledger.reconcile_request(
                    attempt_id, actor_id="operator-2",
                    resolution="confirmed_not_received", evidence_ref="provider-case-46",
                )
            with self.assertRaises(sqlite3.IntegrityError):
                ledger._connection.execute(
                    "UPDATE provider_request_reconciliations SET actor_id='tampered' WHERE attempt_id=?",
                    (attempt_id,),
                )
            with self.assertRaises(sqlite3.IntegrityError):
                ledger._connection.execute(
                    "DELETE FROM provider_request_reconciliations WHERE attempt_id=?",
                    (attempt_id,),
                )

    def test_finish_request_rejects_timestamp_before_started_event(self):
        with SQLiteProviderUsageLedger(self.path) as ledger:
            started_at = datetime(2026, 12, 29, 0, 0, 10, tzinfo=timezone.utc)
            attempt_id = ledger.begin_request(
                provider_id="offline", model_id="fixture", role="QA",
                now=started_at,
            )
            with self.assertRaisesRegex(ValueError, "cannot precede"):
                ledger.finish_request(
                    attempt_id, "response_received",
                    now=datetime(2026, 12, 29, 0, 0, 9, tzinfo=timezone.utc),
                )
            self.assertEqual(
                [row["event_type"] for row in ledger.request_attempt(attempt_id)],
                ["started"],
            )
            ledger.finish_request(attempt_id, "response_received", now=started_at)

    def test_reconciliation_cannot_precede_latest_ambiguous_request_event(self):
        with SQLiteProviderUsageLedger(self.path) as ledger:
            started_at = datetime(2026, 12, 29, 0, 0, 10, tzinfo=timezone.utc)
            attempt_id = ledger.begin_request(
                provider_id="offline", model_id="fixture", role="QA",
                now=started_at,
            )
            ledger.finish_request(
                attempt_id, "transport_error_unknown",
                now=datetime(2026, 12, 29, 0, 0, 12, tzinfo=timezone.utc),
            )
            with self.assertRaisesRegex(ValueError, "cannot precede"):
                ledger.reconcile_request(
                    attempt_id, actor_id="operator-1",
                    resolution="confirmed_not_received", evidence_ref="case-1",
                    now=datetime(2026, 12, 29, 0, 0, 11, tzinfo=timezone.utc),
                )
            self.assertEqual(len(ledger.unresolved_requests()), 1)
            ledger.reconcile_request(
                attempt_id, actor_id="operator-1",
                resolution="confirmed_not_received", evidence_ref="case-1",
                now=datetime(2026, 12, 29, 0, 0, 12, tzinfo=timezone.utc),
            )
            self.assertEqual(ledger.unresolved_requests(), ())

    def test_request_journal_rejects_duplicate_terminal_event(self):
        with SQLiteProviderUsageLedger(self.path) as ledger:
            attempt_id = ledger.begin_request(
                provider_id="offline", model_id="fixture", role="QA"
            )
            ledger.finish_request(attempt_id, "response_received")
            with self.assertRaises(ValueError):
                ledger.finish_request(attempt_id, "transport_error_unknown")

    def test_persists_provider_reported_token_counts(self):
        with SQLiteProviderUsageLedger(self.path) as ledger:
            gateway = ProviderGateway(
                ProviderConfig("offline", "fixture", free_tier_only=False),
                FixtureAdapter(AdapterResponse("tokenized answer", 321, 87)),
                telemetry_ledger=ledger,
            )
            result = gateway.generate(GenerationRequest("QA_ENGINEER", "bounded prompt"))
            event = ledger.list_events()[0]
            self.assertEqual(result.input_tokens, 321)
            self.assertEqual(result.output_tokens, 87)
            self.assertEqual(event["input_tokens"], 321)
            self.assertEqual(event["output_tokens"], 87)

    def test_rejects_non_text_adapter_output_cleanly(self):
        with SQLiteProviderUsageLedger(self.path) as ledger:
            gateway = ProviderGateway(
                ProviderConfig("offline", "fixture", free_tier_only=False),
                FixtureAdapter(output={"unexpected": "object"}),
                telemetry_ledger=ledger,
            )
            with self.assertRaises(ProviderError):
                gateway.generate(GenerationRequest("QA_ENGINEER", "bounded prompt"))
            event = ledger.list_events()[0]
            self.assertEqual(event["outcome"], "output_rejected")
            self.assertEqual(event["error_type"], "OutputTypeError")

    def test_migrates_existing_ledger_with_additive_nullable_columns(self):
        import sqlite3
        connection = sqlite3.connect(self.path)
        connection.execute("""
            CREATE TABLE provider_usage_events (
                event_id INTEGER PRIMARY KEY AUTOINCREMENT,
                occurred_at TEXT NOT NULL, provider_id TEXT NOT NULL,
                model_id TEXT NOT NULL, role TEXT NOT NULL,
                input_chars INTEGER NOT NULL, output_chars INTEGER NOT NULL,
                outcome TEXT NOT NULL, error_type TEXT
            )
        """)
        connection.commit()
        connection.close()
        with SQLiteProviderUsageLedger(self.path) as ledger:
            columns = {row["name"] for row in ledger._connection.execute(
                "PRAGMA table_info(provider_usage_events)"
            )}
            self.assertIn("input_tokens", columns)
            self.assertIn("output_tokens", columns)

    def test_provider_failure_is_recorded_without_error_message(self):
        with SQLiteProviderUsageLedger(self.path) as ledger:
            gateway = ProviderGateway(
                ProviderConfig("offline", "fixture", free_tier_only=False),
                FixtureAdapter(error=RuntimeError("secret-bearing error")),
                telemetry_ledger=ledger,
            )
            with self.assertRaises(ProviderError):
                gateway.generate(GenerationRequest("QA_ENGINEER", "bounded prompt"))
            event = ledger.list_events()[0]
            self.assertEqual(event["outcome"], "provider_error")
            self.assertEqual(event["error_type"], "RuntimeError")
            self.assertNotIn("secret-bearing", str(event))

    def test_events_are_append_only(self):
        with SQLiteProviderUsageLedger(self.path) as ledger:
            event_id = ledger.record_attempt(
                provider_id="offline", model_id="fixture", role="QA",
                input_chars=10, output_chars=20, outcome="success",
            )
            with self.assertRaises(sqlite3.IntegrityError):
                ledger._connection.execute(
                    "UPDATE provider_usage_events SET output_chars = 999 WHERE event_id = ?",
                    (event_id,),
                )
            with self.assertRaises(sqlite3.IntegrityError):
                ledger._connection.execute(
                    "DELETE FROM provider_usage_events WHERE event_id = ?", (event_id,)
                )

    def test_provider_filter_and_separate_provider_events(self):
        with SQLiteProviderUsageLedger(self.path) as ledger:
            for provider in ("offline", "openrouter"):
                ledger.record_attempt(
                    provider_id=provider, model_id="fixture", role="QA",
                    input_chars=1, output_chars=2, outcome="success",
                )
            self.assertEqual(len(ledger.list_events(provider_id="openrouter")), 1)
            self.assertEqual(len(ledger.list_events()), 2)

    def test_rejects_naive_timestamp_and_invalid_counts(self):
        from datetime import datetime
        with SQLiteProviderUsageLedger(self.path) as ledger:
            with self.assertRaises(ValueError):
                ledger.record_attempt(
                    provider_id="offline", model_id="fixture", role="QA",
                    input_chars=-1, output_chars=0, outcome="success",
                )
            with self.assertRaises(ValueError):
                ledger.record_attempt(
                    provider_id="offline", model_id="fixture", role="QA",
                    input_chars=1, output_chars=0, outcome="success",
                    now=datetime(2026, 12, 19),
                )


if __name__ == "__main__":
    unittest.main()
