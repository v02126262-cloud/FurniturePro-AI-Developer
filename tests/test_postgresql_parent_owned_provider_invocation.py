"""Real PostgreSQL integration coverage for the parent-owned provider boundary.

The provider child is replaced with a deterministic in-process launcher. Queue
claims, lease fencing, attempt state, dispatch intent, token accounting and
terminal journal evidence all use the real PostgreSQL schema.
"""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
import os
import unittest
import uuid

try:
    import psycopg
    from psycopg import sql
    from psycopg.conninfo import make_conninfo
except ImportError:  # pragma: no cover - optional outside PostgreSQL CI
    psycopg = None
    sql = None
    make_conninfo = None

from orchestrator.parent_owned_provider_invocation import (
    ParentOwnedProviderInvocationService,
    ProviderInvocationAmbiguousError,
    provider_attempt_id_for,
)
from orchestrator.parent_owned_task_lease import ParentOwnedTaskLease
from orchestrator.postgresql_migrations import PostgreSQLMigrationRunner
from orchestrator.postgresql_free_tier_registry import PostgreSQLFreeTierRegistry
from orchestrator.postgresql_provider_attempt_coordinator import (
    PostgreSQLProviderAttemptCoordinator,
    PostgreSQLProviderAttemptError,
)
from orchestrator.postgresql_task_queue import PostgreSQLTaskQueue
from orchestrator.provider_invocation_envelope import (
    ProviderInvocationRequest,
    ProviderInvocationResult,
)


DSN = os.environ.get("TEST_POSTGRES_DSN")
if DSN and make_conninfo is not None:
    DSN = make_conninfo(
        DSN,
        connect_timeout=10,
        options=(
            "-c statement_timeout=90000 "
            "-c lock_timeout=30000 "
            "-c idle_in_transaction_session_timeout=120000"
        ),
    )


@unittest.skipUnless(
    DSN and psycopg is not None,
    "Set TEST_POSTGRES_DSN and install psycopg[binary] for real PostgreSQL integration tests.",
)
class PostgreSQLParentOwnedProviderInvocationTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.admin = psycopg.connect(DSN)
        cls.migration_dir = (
            Path(__file__).resolve().parents[1] / "migrations" / "postgresql"
        )

    @classmethod
    def tearDownClass(cls):
        cls.admin.close()

    def setUp(self):
        cls = type(self)
        cls.schema = "fp_parent_provider_" + uuid.uuid4().hex

        def connect():
            connection = psycopg.connect(DSN)
            connection.execute(
                sql.SQL("SET search_path TO {}").format(sql.Identifier(cls.schema))
            )
            connection.commit()
            return connection

        cls.connect = staticmethod(connect)
        cls.admin.execute(
            sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(cls.schema))
        )
        cls.admin.commit()

        applied = PostgreSQLMigrationRunner(
            cls.connect, cls.migration_dir,
        ).apply_all()
        if tuple(item.version for item in applied) != tuple(range(1, 19)):
            raise AssertionError("Fresh PostgreSQL schema did not apply all 18 migrations.")

    def tearDown(self):
        cls = type(self)
        cls.admin.execute(
            sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(cls.schema))
        )
        cls.admin.commit()

    def test_real_queue_lease_and_attempt_journal_finalize_before_text_and_replay_fails_closed(self):
        queue = PostgreSQLTaskQueue(self.connect)
        task_id = "parent-provider-" + uuid.uuid4().hex[:12]
        worker_id = "parent-provider-worker-" + uuid.uuid4().hex[:8]
        queue.enqueue(
            task_id,
            {
                "task": "Exercise parent-owned provider invocation integration.",
                "project": "FurniturePro-AI-Developer",
                "allowed_paths": ["orchestrator/worker_runtime.py"],
            },
        )

        lease = ParentOwnedTaskLease(queue, worker_id, lease_seconds=120)
        claim = lease.acquire()
        self.assertIsNotNone(claim)
        self.assertEqual(claim.task_id, task_id)

        verified_at = datetime.now(timezone.utc)
        PostgreSQLFreeTierRegistry(self.connect).record_verification(
            provider_id="openrouter",
            model_id="openai/gpt-oss-120b:free",
            status="free",
            verified_at=verified_at,
            recheck_after=verified_at + timedelta(days=1),
            source_name="Integration fixture",
            source_url="https://openrouter.ai/models",
        )

        phase = "implementation"
        revision = "integration-revision-1"
        execution_id = "integration-execution-" + uuid.uuid4().hex
        attempt_id = provider_attempt_id_for(
            task_id=task_id,
            worker_id=worker_id,
            lease_generation=claim.lease_generation,
            phase=phase,
            request_revision=revision,
            execution_id=execution_id,
        )
        request = ProviderInvocationRequest(
            task_id=task_id,
            worker_id=worker_id,
            lease_generation=claim.lease_generation,
            attempt_id=attempt_id,
            phase=phase,
            request_revision=revision,
            execution_id=execution_id,
            provider_id="openrouter",
            model_id="openai/gpt-oss-120b:free",
            role="engineer",
            prompt="Return a deterministic integration-test result.",
            max_output_chars=512,
        )
        provider_result = ProviderInvocationResult(
            task_id=request.task_id,
            worker_id=request.worker_id,
            lease_generation=request.lease_generation,
            attempt_id=request.attempt_id,
            phase=request.phase,
            request_revision=request.request_revision,
            execution_id=request.execution_id,
            request_digest=request.request_digest,
            outcome="success",
            text="postgres-provider-invocation-ok",
            input_tokens=17,
            output_tokens=9,
        )

        launches = []

        def fake_launcher(received_request, api_key, **kwargs):
            launches.append((received_request, api_key, kwargs))
            return SimpleNamespace(result=provider_result)

        service = ParentOwnedProviderInvocationService(
            PostgreSQLProviderAttemptCoordinator(self.connect),
            launcher=fake_launcher,
        )
        try:
            outcome = service.invoke(
                request,
                "integration-only-secret",
                cwd=str(Path(__file__).resolve().parents[1]),
                lease=lease,
                daily_limit=20,
                token_daily_limit=1000,
                max_tokens_per_request=200,
            )

            self.assertEqual(outcome.outcome, "success")
            self.assertEqual(outcome.text, "postgres-provider-invocation-ok")
            self.assertEqual(outcome.input_tokens, 17)
            self.assertEqual(outcome.output_tokens, 9)
            self.assertEqual(len(launches), 1)

            with self.connect() as connection:
                attempt = connection.execute(
                    """SELECT state,input_tokens,output_tokens,usage_event_id,
                              require_verified_free_tier
                       FROM provider_attempt_states WHERE attempt_id=%s""",
                    (attempt_id,),
                ).fetchone()
                self.assertEqual(attempt[0:3], ("success", 17, 9))
                self.assertIsInstance(attempt[3], int)
                self.assertGreater(attempt[3], 0)
                self.assertIs(attempt[4], True)

                state_events = connection.execute(
                    """SELECT event_type FROM provider_attempt_state_events
                       WHERE attempt_id=%s ORDER BY event_id""",
                    (attempt_id,),
                ).fetchall()
                self.assertEqual(
                    [row[0] for row in state_events],
                    ["prepared", "dispatch_intent", "success"],
                )

                request_events = connection.execute(
                    """SELECT event_type FROM provider_request_events
                       WHERE attempt_id=%s ORDER BY event_id""",
                    (attempt_id,),
                ).fetchall()
                self.assertEqual(
                    [row[0] for row in request_events],
                    ["started", "response_received"],
                )

                usage = connection.execute(
                    """SELECT input_tokens,output_tokens,metered
                       FROM provider_daily_token_events WHERE event_id=%s""",
                    (attempt[3],),
                ).fetchone()
                self.assertEqual(usage, (17, 9, True))

            # A second call with the same deterministic identity sees the
            # terminal durable state during prepare and must not launch again.
            with self.assertRaises(ProviderInvocationAmbiguousError):
                service.invoke(
                    request,
                    "integration-only-secret",
                    cwd=str(Path(__file__).resolve().parents[1]),
                    lease=lease,
                    daily_limit=20,
                    token_daily_limit=1000,
                    max_tokens_per_request=200,
                )
            self.assertEqual(len(launches), 1)

            with self.connect() as connection:
                count = connection.execute(
                    """SELECT COUNT(*) FROM provider_attempt_state_events
                       WHERE attempt_id=%s AND event_type='dispatch_intent'""",
                    (attempt_id,),
                ).fetchone()[0]
                self.assertEqual(count, 1)
        finally:
            lease.close()



    def test_parent_owned_prepare_rejects_missing_non_free_and_expired_verification_without_quota(self):
        queue = PostgreSQLTaskQueue(self.connect)
        lease = None
        coordinator = PostgreSQLProviderAttemptCoordinator(self.connect)
        registry = PostgreSQLFreeTierRegistry(self.connect)
        model_id = "openai/gpt-oss-120b:free"
        worker_id = "free-tier-worker-" + uuid.uuid4().hex[:8]
        now = datetime.now(timezone.utc)

        def prepare(status_suffix):
            task_id = "free-tier-" + status_suffix + "-" + uuid.uuid4().hex[:8]
            queue.enqueue(task_id, {
                "task": "Verify free-tier enforcement before quota reservation.",
                "project": "FurniturePro-AI-Developer",
                "allowed_paths": ["orchestrator/postgresql_provider_attempt_coordinator.py"],
            })
            current_lease = ParentOwnedTaskLease(queue, worker_id + "-" + status_suffix, lease_seconds=120)
            claim = current_lease.acquire()
            self.assertIsNotNone(claim)
            attempt_id = "free-tier-" + status_suffix + "-" + uuid.uuid4().hex[:12]
            arguments = {
                "attempt_id": attempt_id,
                "task_id": task_id,
                "worker_id": claim.worker_id,
                "lease_generation": claim.lease_generation,
                "provider_id": "openrouter",
                "model_id": model_id,
                "role": "engineer",
                "phase": "implementation",
                "request_digest": "b" * 64,
                "daily_limit": 20,
                "require_verified_free_tier": True,
            }
            return current_lease, arguments

        leases = []
        try:
            lease_missing, missing = prepare("missing")
            leases.append(lease_missing)
            with self.assertRaisesRegex(PostgreSQLProviderAttemptError, "No operator-verified free-tier"):
                coordinator.prepare_attempt(**missing)

            registry.record_verification(
                provider_id="openrouter", model_id=model_id, status="not_free",
                verified_at=now - timedelta(days=2), recheck_after=now + timedelta(days=1),
                source_name="Integration fixture", source_url="https://openrouter.ai/models",
            )
            lease_non_free, non_free = prepare("not-free")
            leases.append(lease_non_free)
            with self.assertRaisesRegex(PostgreSQLProviderAttemptError, "non-free"):
                coordinator.prepare_attempt(**non_free)

            registry.record_verification(
                provider_id="openrouter", model_id=model_id, status="free",
                verified_at=now - timedelta(days=1), recheck_after=now - timedelta(minutes=1),
                source_name="Expired integration fixture", source_url="https://openrouter.ai/models",
            )
            lease_expired, expired = prepare("expired")
            leases.append(lease_expired)
            with self.assertRaisesRegex(PostgreSQLProviderAttemptError, "expired"):
                coordinator.prepare_attempt(**expired)

            with self.connect() as connection:
                usage = connection.execute(
                    "SELECT COALESCE(SUM(requests),0) FROM provider_daily_usage WHERE provider_id=%s",
                    ("openrouter",),
                ).fetchone()[0]
                attempts = connection.execute(
                    "SELECT COUNT(*) FROM provider_attempt_states WHERE provider_id=%s",
                    ("openrouter",),
                ).fetchone()[0]
                self.assertEqual(usage, 0)
                self.assertEqual(attempts, 0)
        finally:
            for current_lease in leases:
                current_lease.close()

    def test_prepare_attempt_replay_keeps_original_utc_quota_day_after_midnight(self):
        queue = PostgreSQLTaskQueue(self.connect)
        task_id = "midnight-provider-" + uuid.uuid4().hex[:12]
        worker_id = "midnight-worker-" + uuid.uuid4().hex[:8]
        queue.enqueue(
            task_id,
            {
                "task": "Verify provider-attempt idempotency across UTC midnight.",
                "project": "FurniturePro-AI-Developer",
                "allowed_paths": ["orchestrator/postgresql_provider_attempt_coordinator.py"],
            },
        )
        lease = ParentOwnedTaskLease(queue, worker_id, lease_seconds=3600)
        claim = lease.acquire()
        self.assertIsNotNone(claim)

        first_moment = datetime(2035, 1, 1, 23, 59, tzinfo=timezone.utc)
        retry_moment = datetime(2035, 1, 2, 0, 1, tzinfo=timezone.utc)
        with self.connect() as connection:
            connection.execute(
                "UPDATE queued_tasks SET lease_until=%s WHERE task_id=%s",
                (datetime(2035, 1, 3, 0, 0, tzinfo=timezone.utc), task_id),
            )

        attempt_id = provider_attempt_id_for(
            task_id=task_id,
            worker_id=worker_id,
            lease_generation=claim.lease_generation,
            phase="implementation",
            request_revision="midnight-revision",
            execution_id="midnight-execution",
        )
        coordinator = PostgreSQLProviderAttemptCoordinator(self.connect)
        arguments = {
            "attempt_id": attempt_id,
            "task_id": task_id,
            "worker_id": worker_id,
            "lease_generation": claim.lease_generation,
            "provider_id": "openrouter",
            "model_id": "openai/gpt-oss-120b:free",
            "role": "engineer",
            "phase": "implementation",
            "request_digest": "a" * 64,
            "daily_limit": 20,
            "token_daily_limit": 1000,
            "max_tokens_per_request": 200,
        }
        try:
            first = coordinator.prepare_attempt(**arguments, now=first_moment)
            replay = coordinator.prepare_attempt(**arguments, now=retry_moment)

            self.assertEqual(first.state, "prepared")
            self.assertEqual(replay.state, "prepared")
            self.assertEqual(first.utc_date, "2035-01-01")
            self.assertEqual(replay.utc_date, first.utc_date)
            self.assertEqual(replay.daily_request_count, first.daily_request_count)
            self.assertEqual(replay.token_reservation_id, first.token_reservation_id)

            with self.connect() as connection:
                request_rows = connection.execute(
                    """SELECT utc_date,requests FROM provider_daily_usage
                       WHERE provider_id=%s ORDER BY utc_date""",
                    ("openrouter",),
                ).fetchall()
                self.assertEqual(request_rows, [(datetime(2035, 1, 1).date(), 1)])
                reservation_count = connection.execute(
                    """SELECT COUNT(*) FROM provider_token_reservations
                       WHERE attempt_id=%s""",
                    (attempt_id,),
                ).fetchone()[0]
                self.assertEqual(reservation_count, 1)
        finally:
            lease.close()
