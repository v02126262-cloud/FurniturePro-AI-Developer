import json
import sqlite3
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path

from orchestrator.task_resume_coordinator import inspect_task_resume_state


class TaskResumeCoordinatorTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        root = Path(self.temp.name)
        self.queue = root / "queue.sqlite"
        self.runs = root / "runs.sqlite"
        self.provider = root / "provider.sqlite"
        self.invocation = root / "invocation.sqlite"
        self._create_stores()

    def tearDown(self):
        self.temp.cleanup()

    def _create_stores(self):
        with sqlite3.connect(self.queue) as db:
            db.executescript("""
                CREATE TABLE queued_tasks(
                    task_id TEXT PRIMARY KEY, status TEXT NOT NULL, worker_id TEXT,
                    lease_until TEXT, attempts INTEGER NOT NULL,
                    lease_generation INTEGER NOT NULL, next_attempt_at TEXT
                );
                CREATE TABLE queue_events(
                    event_id INTEGER PRIMARY KEY, task_id TEXT NOT NULL, event_type TEXT NOT NULL,
                    actor_id TEXT NOT NULL, occurred_at TEXT NOT NULL,
                    previous_status TEXT, new_status TEXT NOT NULL, attempt INTEGER NOT NULL,
                    reason TEXT, lease_generation INTEGER NOT NULL
                );
            """)
        with sqlite3.connect(self.runs) as db:
            db.executescript("""
                CREATE TABLE task_runs(
                    task_id TEXT PRIMARY KEY, workflow_json TEXT NOT NULL,
                    assignments_json TEXT NOT NULL
                );
                CREATE TABLE artifacts(
                    artifact_id TEXT PRIMARY KEY, task_id TEXT NOT NULL,
                    role TEXT NOT NULL, kind TEXT NOT NULL, phase TEXT NOT NULL,
                    execution_id TEXT, request_revision TEXT, attempt_id TEXT,
                    provider_id TEXT, model_id TEXT
                );
                PRAGMA user_version = 4;
                CREATE TABLE task_run_execution_identity(
                    task_id TEXT PRIMARY KEY, execution_id TEXT NOT NULL,
                    created_at TEXT NOT NULL, identity_version INTEGER NOT NULL
                );
            """)
        with sqlite3.connect(self.invocation) as db:
            db.executescript("""
                CREATE TABLE provider_invocation_dispatches(
                    attempt_id TEXT PRIMARY KEY, task_id TEXT NOT NULL,
                    worker_id TEXT NOT NULL, lease_generation INTEGER NOT NULL,
                    execution_id TEXT NOT NULL, request_revision TEXT NOT NULL,
                    phase TEXT NOT NULL, provider_id TEXT NOT NULL, model_id TEXT NOT NULL,
                    role TEXT NOT NULL, request_digest TEXT NOT NULL, created_at TEXT NOT NULL
                );
                CREATE TABLE provider_invocation_events(
                    event_id INTEGER PRIMARY KEY, attempt_id TEXT NOT NULL,
                    occurred_at TEXT NOT NULL, event_type TEXT NOT NULL
                );
            """)
        with sqlite3.connect(self.provider) as db:
            db.executescript("""
                CREATE TABLE provider_request_events(
                    event_id INTEGER PRIMARY KEY, attempt_id TEXT NOT NULL,
                    occurred_at TEXT NOT NULL, provider_id TEXT NOT NULL, model_id TEXT NOT NULL,
                    task_id TEXT, phase TEXT, role TEXT NOT NULL,
                    execution_id TEXT, request_revision TEXT, event_type TEXT NOT NULL
                );
                CREATE TABLE provider_request_reconciliations(
                    attempt_id TEXT PRIMARY KEY, reconciled_at TEXT NOT NULL,
                    resolution TEXT NOT NULL
                );
            """)

    def add_task(self, task_id="task-1", status="pending", *, worker=None, lease=None, retry=None):
        with sqlite3.connect(self.queue) as db:
            db.execute(
                "INSERT INTO queued_tasks VALUES(?,?,?,?,?,?,?)",
                (task_id, status, worker, lease, 0, 0, retry),
            )
            db.execute(
                """INSERT INTO queue_events(
                    task_id,event_type,actor_id,occurred_at,previous_status,new_status,
                    attempt,reason,lease_generation
                ) VALUES(?, 'enqueued','system','2026-12-29T00:00:00+00:00',NULL,'pending',0,NULL,0)""",
                (task_id,),
            )

    def add_run(self, task_id="task-1", phase="SPECIALIST_WORK"):
        with sqlite3.connect(self.runs) as db:
            db.execute(
                "INSERT INTO task_runs VALUES(?,?,?)",
                (task_id, json.dumps({"phase": phase}), "[]"),
            )
            db.execute(
                "INSERT INTO task_run_execution_identity VALUES(?,?,?,1)",
                (task_id, "execution-" + task_id, "2026-12-29T00:00:00+00:00"),
            )

    def add_artifact(self, artifact_id="a1", task_id="task-1", role="SPECIALIST_ENGINEER",
                     kind="implementation", phase="SPECIALIST_WORK", *,
                     execution_id=None, request_revision=None, attempt_id=None,
                     provider_id=None, model_id=None):
        with sqlite3.connect(self.runs) as db:
            db.execute(
                """INSERT INTO artifacts
                   (artifact_id,task_id,role,kind,phase,execution_id,request_revision,
                    attempt_id,provider_id,model_id)
                   VALUES(?,?,?,?,?,?,?,?,?,?)""",
                (artifact_id, task_id, role, kind, phase, execution_id,
                 request_revision, attempt_id, provider_id, model_id),
            )

    def add_provider(self, attempt="attempt-1", task="task-1", phase="SPECIALIST_WORK",
                     role="SPECIALIST_ENGINEER", provider_id="fixture-provider",
                     model_id="fixture-model", events=("started",),
                     execution_id=None, request_revision=None):
        with sqlite3.connect(self.provider) as db:
            for index, event in enumerate(events):
                occurred_at = datetime(2026, 12, 29, 0, 0, 2 + index, tzinfo=timezone.utc).isoformat()
                db.execute(
                    "INSERT INTO provider_request_events(attempt_id,occurred_at,provider_id,model_id,task_id,phase,role,execution_id,request_revision,event_type) "
                    "VALUES(?,?,?,?,?,?,?,?,?,?)",
                    (attempt, occurred_at, provider_id, model_id, task, phase, role, execution_id, request_revision, event),
                )

    def add_reconciliation(self, attempt="attempt-1", resolution="confirmed_not_received",
                           reconciled_at="2026-12-29T00:00:04+00:00"):
        with sqlite3.connect(self.provider) as db:
            db.execute(
                "INSERT INTO provider_request_reconciliations VALUES(?,?,?)",
                (attempt, reconciled_at, resolution),
            )

    def report(self, **kwargs):
        return inspect_task_resume_state(
            self.queue, self.runs, self.provider, invocation_db=self.invocation,
            now=datetime(2026, 12, 19, tzinfo=timezone.utc), **kwargs,
        )


    def add_invocation(self, attempt="attempt-1", task="task-1",
                       execution_id="execution-task-1", phase="SPECIALIST_WORK",
                       role="SPECIALIST_ENGINEER", provider_id="fixture-provider",
                       model_id="fixture-model"):
        with sqlite3.connect(self.queue) as db:
            db.execute(
                """UPDATE queued_tasks SET status='claimed',worker_id='worker-1',
                   lease_until='2026-12-29T00:15:00+00:00',attempts=1,lease_generation=1
                   WHERE task_id=?""", (task,),
            )
            db.execute(
                """INSERT INTO queue_events(
                    task_id,event_type,actor_id,occurred_at,previous_status,new_status,
                    attempt,reason,lease_generation
                ) VALUES(?,'claimed','worker-1','2026-12-29T00:00:00+00:00',
                         'pending','claimed',1,NULL,1)""", (task,),
            )
        with sqlite3.connect(self.invocation) as db:
            db.execute(
                """INSERT INTO provider_invocation_dispatches
                   VALUES(?,?,?,?,?,?,?,?,?,?,?,?)""",
                (attempt, task, "worker-1", 1, execution_id, "a" * 64,
                 phase, provider_id, model_id, role, "b" * 64,
                 "2026-12-29T00:00:01+00:00"),
            )
            db.execute(
                "INSERT INTO provider_invocation_events VALUES(1,?,?,?)",
                (attempt, "2026-12-29T00:00:01+00:00", "dispatch_committed"),
            )

    def add_invocation_events(self, attempt="attempt-1", events=()):
        with sqlite3.connect(self.invocation) as db:
            for event_id, (occurred_at, event_type) in enumerate(events, start=2):
                db.execute(
                    "INSERT INTO provider_invocation_events VALUES(?,?,?,?)",
                    (event_id, attempt, occurred_at, event_type),
                )

    def test_artifact_provenance_is_cross_checked_against_provider_and_invocation(self):
        self.add_task()
        self.add_run()
        self.add_provider(events=("started", "response_received"))
        self.add_invocation()
        self.add_invocation_events(events=(
            ("2026-12-29T00:00:02+00:00", "child_started"),
            ("2026-12-29T00:00:03+00:00", "response_received"),
        ))
        self.add_artifact(
            execution_id="execution-task-1", request_revision="a" * 64,
            attempt_id="attempt-1", provider_id="fixture-provider",
            model_id="fixture-model",
        )
        report = self.report()
        self.assertTrue(report["ok"], str(report))

    def test_artifact_request_revision_must_match_invocation_dispatch(self):
        self.add_task()
        self.add_run()
        self.add_provider(events=("started", "response_received"))
        self.add_invocation()
        self.add_invocation_events(events=(
            ("2026-12-29T00:00:02+00:00", "child_started"),
            ("2026-12-29T00:00:03+00:00", "response_received"),
        ))
        self.add_artifact(
            execution_id="execution-task-1", request_revision="c" * 64,
            attempt_id="attempt-1", provider_id="fixture-provider",
            model_id="fixture-model",
        )
        report = self.report()
        self.assertFalse(report["ok"])
        self.assertIn("artifact_invocation_provenance_mismatch",
                      {item["code"] for item in report["issues"]})

    def test_artifact_attempt_must_match_provider_request_execution_revision(self):
        self.add_task()
        self.add_run()
        self.add_provider(
            events=("started", "response_received"),
            execution_id="execution-task-1", request_revision="c" * 64,
        )
        self.add_artifact(
            execution_id="execution-task-1", request_revision="a" * 64,
            attempt_id="attempt-1", provider_id="fixture-provider",
            model_id="fixture-model",
        )
        report = self.report()
        self.assertFalse(report["ok"])
        self.assertIn(
            "artifact_provider_attempt_lineage_mismatch",
            {item["code"] for item in report["issues"]},
        )

    def test_provider_attempt_cannot_change_execution_revision_mid_attempt(self):
        self.add_task()
        self.add_run()
        self.add_provider(
            events=("started", "response_received"),
            execution_id="execution-task-1", request_revision="a" * 64,
        )
        with sqlite3.connect(self.provider) as db:
            db.execute(
                "UPDATE provider_request_events SET request_revision=? WHERE event_type='response_received'",
                ("b" * 64,),
            )
        report = self.report()
        self.assertFalse(report["ok"])
        self.assertIn("provider_attempt_context_changed",
                      {item["code"] for item in report["issues"]})

    def test_artifact_attempt_must_exist_in_provider_ledger(self):
        self.add_task()
        self.add_run()
        self.add_provider(events=("started", "response_received"))
        self.add_artifact(
            execution_id="execution-task-1", request_revision="a" * 64,
            attempt_id="missing-attempt", provider_id="fixture-provider",
            model_id="fixture-model",
        )
        report = self.report()
        self.assertFalse(report["ok"])
        self.assertIn("artifact_provider_attempt_missing",
                      {item["code"] for item in report["issues"]})

    def test_execution_identity_is_required_for_new_provider_dispatch(self):
        self.add_task()
        self.add_run()
        self.add_provider()
        self.add_invocation()
        with sqlite3.connect(self.runs) as db:
            db.execute("DELETE FROM task_run_execution_identity WHERE task_id='task-1'")
        report = self.report()
        self.assertFalse(report["ok"])
        self.assertIn("provider_execution_identity_mismatch",
                      {item["code"] for item in report["issues"]})

    def test_provider_invocation_execution_identity_must_match_saved_run(self):
        self.add_task()
        self.add_run()
        self.add_provider()
        self.add_invocation(execution_id="execution-from-another-run")
        report = self.report()
        self.assertFalse(report["ok"])
        self.assertEqual(report["reason"], "cross_store_validation_failed")
        self.assertIn("provider_execution_identity_mismatch",
                      {item["code"] for item in report["issues"]})

    def test_duplicate_execution_identity_across_runs_fails_closed(self):
        self.add_task("task-1")
        self.add_run("task-1")
        self.add_task("task-2")
        self.add_run("task-2")
        with sqlite3.connect(self.runs) as db:
            db.execute(
                "UPDATE task_run_execution_identity SET execution_id='shared-execution' "
                "WHERE task_id='task-1'"
            )
            db.execute(
                "UPDATE task_run_execution_identity SET execution_id='shared-execution' "
                "WHERE task_id='task-2'"
            )
        report = self.report()
        self.assertFalse(report["ok"])
        self.assertIn("invalid_or_duplicate_execution_identity",
                      {item["code"] for item in report["issues"]})


    def test_reconciliation_timestamp_must_follow_latest_provider_event(self):
        self.add_task()
        self.add_run()
        self.add_provider(events=("started", "transport_error_unknown"))
        self.add_reconciliation(
            resolution="confirmed_not_received",
            reconciled_at="2026-12-29T00:00:02+00:00",
        )
        report = self.report()
        self.assertFalse(report["ok"])
        self.assertIn("invalid_provider_reconciliation_timeline",
                      {item["code"] for item in report["issues"]})

    def test_provider_ledger_rejects_non_monotonic_event_timestamps(self):
        self.add_task()
        self.add_run()
        self.add_provider(events=("started", "response_received"))
        with sqlite3.connect(self.provider) as db:
            db.execute(
                "UPDATE provider_request_events SET occurred_at='2026-12-29T00:00:01+00:00' "
                "WHERE event_id=2"
            )
        report = self.report()
        self.assertFalse(report["ok"])
        self.assertIn("invalid_provider_event_timeline",
                      {item["code"] for item in report["issues"]})

    def test_invocation_terminal_timestamp_cannot_precede_child_start(self):
        self.add_task()
        self.add_run()
        self.add_provider(events=("started", "response_received"))
        self.add_invocation()
        with sqlite3.connect(self.invocation) as db:
            db.executemany(
                "INSERT INTO provider_invocation_events VALUES(?,?,?,?)",
                [
                    (2, "attempt-1", "2026-12-29T00:00:03+00:00", "child_started"),
                    (3, "attempt-1", "2026-12-29T00:00:02+00:00", "response_received"),
                ],
            )
        report = self.report()
        self.assertFalse(report["ok"])
        self.assertIn("invalid_invocation_event_timeline",
                      {item["code"] for item in report["issues"]})

    def test_malformed_dispatch_timestamp_fails_closed_without_crashing(self):
        self.add_task()
        self.add_run()
        self.add_provider()
        self.add_invocation()
        with sqlite3.connect(self.invocation) as db:
            db.execute(
                "UPDATE provider_invocation_dispatches SET created_at='not-a-timestamp' "
                "WHERE attempt_id='attempt-1'"
            )
        report = self.report()
        self.assertFalse(report["ok"])
        self.assertIn("invalid_provider_dispatch_lease_identity",
                      {item["code"] for item in report["issues"]})

    def test_invocation_lifecycle_timestamp_must_follow_dispatch_commit(self):
        self.add_task()
        self.add_run()
        self.add_provider()
        self.add_invocation()
        with sqlite3.connect(self.invocation) as db:
            db.execute(
                "INSERT INTO provider_invocation_events VALUES(2,'attempt-1',"
                "'2026-12-29T00:00:00+00:00','child_started')"
            )
        report = self.report()
        self.assertFalse(report["ok"])
        self.assertIn("invalid_invocation_event_timeline",
                      {item["code"] for item in report["issues"]})

    def test_provider_attempt_cannot_change_provider_or_model_mid_attempt(self):
        self.add_task()
        self.add_run()
        self.add_provider()
        self.add_invocation()
        with sqlite3.connect(self.provider) as db:
            db.execute(
                "INSERT INTO provider_request_events(attempt_id,occurred_at,provider_id,model_id,task_id,phase,role,event_type) "
                "VALUES('attempt-1','2026-12-29T00:00:03+00:00','other-provider','fixture-model','task-1','SPECIALIST_WORK','SPECIALIST_ENGINEER','response_received')"
            )
        report = self.report()
        self.assertFalse(report["ok"])
        self.assertIn("provider_attempt_context_changed",
                      {item["code"] for item in report["issues"]})

    def test_invocation_terminal_must_match_legacy_provider_terminal(self):
        self.add_task()
        self.add_run()
        self.add_provider(events=("started", "response_received"))
        self.add_invocation()
        self.add_invocation_events(events=(
            ("2026-12-29T00:00:02+00:00", "child_started"),
            ("2026-12-29T00:00:03+00:00", "transport_error_unknown"),
        ))
        report = self.report()
        self.assertFalse(report["ok"])
        self.assertIn("provider_invocation_terminal_mismatch",
                      {item["code"] for item in report["issues"]})

    def test_isolated_response_requires_matching_legacy_receipt(self):
        self.add_task()
        self.add_run()
        self.add_provider(events=("started",))
        self.add_invocation()
        self.add_invocation_events(events=(
            ("2026-12-29T00:00:02+00:00", "child_started"),
            ("2026-12-29T00:00:03+00:00", "response_received"),
        ))
        report = self.report()
        self.assertFalse(report["ok"])
        self.assertIn("provider_invocation_terminal_mismatch",
                      {item["code"] for item in report["issues"]})

    def test_confirmed_not_received_cannot_override_isolated_response(self):
        self.add_task()
        self.add_run()
        self.add_provider(events=("started", "transport_error_unknown"))
        self.add_invocation()
        self.add_invocation_events(events=(
            ("2026-12-29T00:00:02+00:00", "child_started"),
            ("2026-12-29T00:00:03+00:00", "response_received"),
        ))
        self.add_reconciliation(
            resolution="confirmed_not_received",
            reconciled_at="2026-12-29T00:00:04+00:00",
        )
        report = self.report()
        self.assertFalse(report["ok"])
        codes = {item["code"] for item in report["issues"]}
        self.assertIn("provider_invocation_terminal_mismatch", codes)
        self.assertIn("contradictory_provider_reconciliation", codes)

    def test_unknown_invocation_terminal_matches_legacy_ambiguous_terminal(self):
        self.add_task()
        self.add_run()
        self.add_provider(events=("started", "transport_error_unknown"))
        self.add_invocation()
        self.add_invocation_events(events=(
            ("2026-12-29T00:00:02+00:00", "child_started"),
            ("2026-12-29T00:00:03+00:00", "cancelled_unknown"),
        ))
        report = self.report()
        self.assertTrue(report["ok"], report)
        item = report["items"][0]
        self.assertEqual(item["provider_safety"], "manual_reconciliation_required")

    def test_provider_dispatch_provider_id_must_match_provider_ledger(self):
        self.add_task()
        self.add_run()
        self.add_provider()
        self.add_invocation(provider_id="different-provider")
        report = self.report()
        self.assertFalse(report["ok"])
        self.assertIn("provider_attempt_dispatch_mismatch",
                      {item["code"] for item in report["issues"]})

    def test_provider_dispatch_model_id_must_match_provider_ledger(self):
        self.add_task()
        self.add_run()
        self.add_provider()
        self.add_invocation(model_id="different-model")
        report = self.report()
        self.assertFalse(report["ok"])
        self.assertIn("provider_attempt_dispatch_mismatch",
                      {item["code"] for item in report["issues"]})

    def test_provider_dispatch_worker_must_match_historical_queue_claim(self):
        self.add_task()
        self.add_run()
        self.add_provider()
        self.add_invocation()
        with sqlite3.connect(self.invocation) as db:
            db.execute(
                "UPDATE provider_invocation_dispatches SET worker_id='worker-other' "
                "WHERE attempt_id='attempt-1'"
            )
        report = self.report()
        self.assertFalse(report["ok"])
        self.assertIn("provider_dispatch_lease_mismatch",
                      {item["code"] for item in report["issues"]})

    def test_provider_dispatch_lease_generation_must_match_queue_claim(self):
        self.add_task()
        self.add_run()
        self.add_provider()
        self.add_invocation()
        with sqlite3.connect(self.invocation) as db:
            db.execute(
                "UPDATE provider_invocation_dispatches SET lease_generation=2 "
                "WHERE attempt_id='attempt-1'"
            )
        report = self.report()
        self.assertFalse(report["ok"])
        self.assertIn("provider_dispatch_lease_mismatch",
                      {item["code"] for item in report["issues"]})

    def test_historical_dispatch_remains_bound_to_original_lease_after_reclaim(self):
        self.add_task()
        self.add_run()
        self.add_provider()
        self.add_invocation()
        with sqlite3.connect(self.queue) as db:
            db.execute(
                """UPDATE queued_tasks SET worker_id='worker-2',
                   lease_until='2026-12-29T00:30:00+00:00',attempts=2,lease_generation=2
                   WHERE task_id='task-1'"""
            )
            db.execute(
                """INSERT INTO queue_events(
                    task_id,event_type,actor_id,occurred_at,previous_status,new_status,
                    attempt,reason,lease_generation
                ) VALUES('task-1','reclaimed','worker-2','2026-12-29T00:10:00+00:00',
                         'claimed','claimed',2,NULL,2)"""
            )
        report = self.report()
        self.assertTrue(report["ok"], report.get("issues"))

    def test_inspector_rejects_provider_response_without_child_start(self):
        self.add_task()
        self.add_run()
        self.add_provider(events=("started", "response_received"))
        self.add_invocation()
        with sqlite3.connect(self.invocation) as db:
            db.execute(
                "INSERT INTO provider_invocation_events VALUES(2,?,?,?)",
                ("attempt-1", "2026-12-29T00:00:02+00:00", "response_received"),
            )
        report = self.report()
        self.assertFalse(report["ok"])
        self.assertIn(
            "invalid_invocation_event_sequence",
            {item["code"] for item in report["issues"]},
        )

    def test_inspector_rejects_child_start_recorded_after_terminal_event(self):
        self.add_task()
        self.add_run()
        self.add_provider(events=("started", "response_received"))
        self.add_invocation()
        with sqlite3.connect(self.invocation) as db:
            db.executemany(
                "INSERT INTO provider_invocation_events VALUES(?,?,?,?)",
                [
                    (2, "attempt-1", "2026-12-29T00:00:02+00:00", "response_received"),
                    (3, "attempt-1", "2026-12-29T00:00:03+00:00", "child_started"),
                ],
            )
        report = self.report()
        self.assertFalse(report["ok"])
        self.assertIn(
            "invalid_invocation_event_sequence",
            {item["code"] for item in report["issues"]},
        )

    def test_pending_without_provider_attempt_is_dispatchable(self):
        self.add_task()
        self.add_run()
        report = self.report()
        self.assertTrue(report["ok"])
        self.assertEqual(report["items"][0]["classification"], "ready_for_normal_dispatch")
        self.assertFalse(report["automatic_provider_retry"])

    def test_crashed_started_provider_call_requires_manual_reconciliation(self):
        self.add_task()
        self.add_run()
        self.add_provider()
        item = self.report()["items"][0]
        self.assertEqual(item["classification"], "provider_outcome_unknown")
        self.assertEqual(item["recommendation"], "manual_provider_reconciliation_no_reissue")

    def test_response_without_saved_artifact_must_not_be_reissued(self):
        self.add_task()
        self.add_run()
        self.add_provider(events=("started", "response_received"))
        item = self.report()["items"][0]
        self.assertEqual(item["classification"], "provider_response_without_artifact")
        self.assertEqual(item["recommendation"], "manual_reconcile_do_not_reissue")

    def test_saved_artifact_is_reused_without_provider_attempt(self):
        self.add_task()
        self.add_run()
        with sqlite3.connect(self.runs) as db:
            db.execute(
                """INSERT INTO artifacts
                   (artifact_id,task_id,role,kind,phase)
                   VALUES('a1','task-1','SPECIALIST_ENGINEER','implementation','SPECIALIST_WORK')"""
            )
        item = self.report()["items"][0]
        self.assertEqual(item["classification"], "saved_artifacts_available")
        self.assertEqual(item["artifact_count"], 1)

    def test_artifact_without_parent_run_fails_closed(self):
        self.add_task()
        self.add_artifact()
        report = self.report()
        self.assertFalse(report["ok"])
        self.assertEqual(report["reason"], "cross_store_validation_failed")
        self.assertIn("orphan_artifact_run", {item["code"] for item in report["issues"]})
        self.assertEqual(report["items"], [])

    def test_declared_foreign_key_violation_fails_closed(self):
        self.add_task()
        with sqlite3.connect(self.runs) as db:
            db.execute("DROP TABLE artifacts")
            db.execute("""
                CREATE TABLE artifacts(
                    artifact_id TEXT PRIMARY KEY,
                    task_id TEXT NOT NULL REFERENCES task_runs(task_id),
                    role TEXT NOT NULL, kind TEXT NOT NULL, phase TEXT NOT NULL
                )
            """)
            db.execute(
                "INSERT INTO artifacts VALUES('orphan','missing-run','SPECIALIST_ENGINEER','implementation','SPECIALIST_WORK')"
            )
        report = self.report()
        self.assertFalse(report["ok"])
        self.assertEqual(report["reason"], "sqlite_foreign_key_failed")
        self.assertEqual(report["issues"][0]["code"], "foreign_key_check")
        self.assertEqual(report["items"], [])

    def test_terminal_task_is_never_resumed(self):
        self.add_task(status="completed")
        item = self.report()["items"][0]
        self.assertEqual(item["classification"], "terminal")
        self.assertEqual(item["recommendation"], "no_resume")

    def test_live_and_expired_leases_are_distinguished(self):
        self.add_task("live", "claimed", worker="w1", lease="2026-12-20T00:00:00+00:00")
        self.add_task("expired", "claimed", worker="w2", lease="2026-12-18T00:00:00+00:00")
        items = {x["task_id"]: x for x in self.report()["items"]}
        self.assertEqual(items["live"]["classification"], "active_lease")
        self.assertEqual(items["expired"]["classification"], "expired_lease")

    def test_future_retry_is_waiting(self):
        self.add_task(retry="2026-12-20T00:00:00+00:00")
        item = self.report()["items"][0]
        self.assertEqual(item["classification"], "scheduled_wait")

    def test_orphan_provider_reconciliation_fails_closed(self):
        self.add_task()
        self.add_reconciliation(attempt="missing-attempt")
        report = self.report()
        self.assertFalse(report["ok"])
        self.assertIn(
            "orphan_provider_reconciliation",
            {item["code"] for item in report["issues"]},
        )

    def test_confirmed_not_received_conflicts_with_provider_response(self):
        self.add_task()
        self.add_run()
        self.add_provider(events=("started", "response_received"))
        self.add_reconciliation(resolution="confirmed_not_received")
        report = self.report()
        self.assertFalse(report["ok"])
        self.assertIn(
            "contradictory_provider_reconciliation",
            {item["code"] for item in report["issues"]},
        )

    def test_confirmed_not_received_conflicts_with_provider_rejection(self):
        self.add_task()
        self.add_run()
        self.add_provider(events=("started", "provider_rejected"))
        self.add_reconciliation(resolution="confirmed_not_received")
        report = self.report()
        self.assertFalse(report["ok"])
        self.assertIn(
            "contradictory_provider_reconciliation",
            {item["code"] for item in report["issues"]},
        )

    def test_operator_confirmed_not_received_clears_ambiguous_attempt(self):
        self.add_task()
        self.add_run()
        self.add_provider()
        self.add_reconciliation(resolution="confirmed_not_received")
        item = self.report()["items"][0]
        self.assertEqual(item["classification"], "ready_for_normal_dispatch")

    def test_operator_confirmed_received_does_not_authorize_reissue(self):
        self.add_task()
        self.add_run()
        self.add_provider()
        self.add_reconciliation(resolution="confirmed_received")
        item = self.report()["items"][0]
        self.assertEqual(item["classification"], "provider_outcome_unknown")
        self.assertEqual(item["recommendation"], "manual_provider_reconciliation_no_reissue")

    def test_artifact_from_another_role_does_not_hide_missing_provider_output(self):
        self.add_task()
        self.add_run()
        self.add_provider(events=("started", "response_received"))
        with sqlite3.connect(self.runs) as db:
            db.execute(
                """INSERT INTO artifacts
                   (artifact_id,task_id,role,kind,phase)
                   VALUES('a1','task-1','QA_ENGINEER','qa_report','SPECIALIST_WORK')"""
            )
        item = self.report()["items"][0]
        self.assertEqual(item["classification"], "provider_response_without_artifact")

    def test_corrupt_provider_history_fails_closed(self):
        self.add_task()
        self.add_run()
        self.add_provider(events=("response_received",))
        report = self.report()
        self.assertFalse(report["ok"])
        self.assertEqual(report["reason"], "cross_store_validation_failed")
        self.assertEqual(report["items"], [])

    def test_missing_provider_context_fails_closed_for_partial_pair(self):
        self.add_task()
        with sqlite3.connect(self.provider) as db:
            db.execute(
                "INSERT INTO provider_request_events(attempt_id,occurred_at,provider_id,model_id,task_id,phase,role,event_type) "
                "VALUES('bad','2026-12-29T00:00:02+00:00','fixture-provider','fixture-model','task-1',NULL,'QA_ENGINEER','started')"
            )
        report = self.report()
        self.assertFalse(report["ok"])

    def test_output_is_bounded(self):
        self.add_task("one")
        self.add_task("two")
        report = self.report(max_items=1)
        self.assertEqual(report["returned_count"], 1)
        self.assertTrue(report["truncated"])

    def test_inspection_detects_same_count_content_change_during_read(self):
        from unittest.mock import patch
        from orchestrator import task_resume_coordinator as coordinator

        self.add_task()
        self.add_run()
        with sqlite3.connect(self.queue) as db:
            db.execute("PRAGMA journal_mode=WAL")

        original_open = coordinator._open_readonly
        calls = 0

        def open_with_concurrent_update(path):
            nonlocal calls
            calls += 1
            if calls == 5:
                with sqlite3.connect(self.queue) as writer:
                    writer.execute(
                        "UPDATE queued_tasks SET status='blocked' WHERE task_id='task-1'"
                    )
            return original_open(path)

        with patch.object(coordinator, "_open_readonly", side_effect=open_with_concurrent_update):
            report = self.report()

        self.assertFalse(report["ok"])
        self.assertEqual(report["reason"], "store_changed_during_inspection")
        self.assertEqual(report["issues"][0]["detail"], "queue")

    def test_inspection_does_not_mutate_any_store(self):
        self.add_task()
        self.add_run()
        before = []
        for path in (self.queue, self.runs, self.provider):
            with sqlite3.connect(path) as db:
                before.append(tuple(db.execute(
                    "SELECT name, sql FROM sqlite_master WHERE type IN ('table','index','trigger') ORDER BY name"
                )))
        self.report()
        after = []
        for path in (self.queue, self.runs, self.provider):
            with sqlite3.connect(path) as db:
                after.append(tuple(db.execute(
                    "SELECT name, sql FROM sqlite_master WHERE type IN ('table','index','trigger') ORDER BY name"
                )))
        self.assertEqual(before, after)


if __name__ == "__main__":
    unittest.main()
