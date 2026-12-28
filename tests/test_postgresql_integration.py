"""Real PostgreSQL integration tests.

The CI PostgreSQL job sets TEST_POSTGRES_DSN and provisions an ephemeral service.
Local unit-test runs skip this module when no explicit test DSN is configured.
"""
from __future__ import annotations

from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor
import multiprocessing
import hashlib
import json
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
import os
from pathlib import Path
from threading import Barrier, Event
from time import monotonic
import shutil
import subprocess
import tempfile
import uuid
import unittest
from unittest.mock import patch
from urllib.parse import parse_qsl, quote, urlencode, urlsplit, urlunsplit

try:
    import psycopg
    from psycopg import sql
    from psycopg.conninfo import make_conninfo
except ImportError:  # pragma: no cover - optional outside the PostgreSQL CI job
    psycopg = None
    sql = None
    make_conninfo = None

from orchestrator.agents import Phase, Role
from orchestrator.approvals import ApprovalError, ApprovalStage
from orchestrator.dispatcher import advance_run, create_run, record_role_outputs
from orchestrator.controller import ControllerError, resume_claimed_task, role_artifact_digests, verify_task_handoff_coverage
from orchestrator.approvals import scope_fingerprint
from orchestrator.free_tier_registry import FreeTierVerificationError
from orchestrator.github_issue_source import IssueBatch, IssueTask
from orchestrator.postgresql_issue_intake import PostgreSQLIssueIntake
from orchestrator.postgresql_approvals import PostgreSQLApprovalLedger
from orchestrator.postgresql_sandbox_execution_requests import (
    PostgreSQLSandboxExecutionRequestStore,
)
from orchestrator.sandbox_execution_requests import SandboxRequestError
from orchestrator.postgresql_migrations import MigrationError, PostgreSQLMigrationRunner
from orchestrator.postgresql_worker_process_slots import (
    PostgreSQLWorkerProcessSlotRegistry,
    PostgreSQLWorkerSlotError,
)
from orchestrator.postgresql_fenced_run_store import PostgreSQLFencedRunStore
from orchestrator.postgresql_execution_store import PostgreSQLFencedExecutionStore
from orchestrator.storage_interfaces import FencedExecutionStore
from orchestrator.postgresql_handoff_journal import PostgreSQLHandoffJournal
from orchestrator.postgresql_task_resume import inspect_postgresql_task_resume_state
from orchestrator.handoff_journal import HandoffJournalError
from orchestrator.postgresql_free_tier_registry import PostgreSQLFreeTierRegistry
from orchestrator.postgresql_provider_usage import PostgreSQLProviderUsageLedger
from orchestrator.postgresql_provider_attempt_coordinator import (
    PostgreSQLProviderAttemptCoordinator,
    PostgreSQLProviderAttemptError,
)
from orchestrator.provider_usage import ProviderUsageLedgerError
from orchestrator.postgresql_quota_ledger import PostgreSQLDailyUsageLedger
from orchestrator.postgresql_task_queue import PostgreSQLTaskQueue
from orchestrator.postgresql_token_quota import PostgreSQLDailyTokenUsageLedger
from orchestrator.postgresql_worker import (
    run_one_parent_owned_postgresql_iteration,
    run_one_postgresql_iteration,
)
from orchestrator.worker_process_spec import WorkerProcessSpec
from orchestrator.worker_runtime import run_trusted_worker_runtime
from orchestrator.worker_child import run_worker_child
from orchestrator.worker_process_client import run_trusted_postgresql_openrouter_child
from orchestrator.parent_owned_provider_gateway import ParentOwnedProviderGateway
from orchestrator.parent_owned_provider_invocation import ParentOwnedProviderInvocationService
from orchestrator.provider_invocation_envelope import ProviderInvocationResult
from orchestrator.providers import ProviderConfig, ProviderGateway
from orchestrator.quota_ledger import DailyQuotaExceeded
from orchestrator.storage import RunStoreError, SQLiteRunStore
from orchestrator.task_contract import TaskSpec
from orchestrator.task_queue import QueueError
from orchestrator.token_quota import DailyTokenBudgetExceeded, TokenUsageUnavailable
from storage_contracts import (assert_fenced_queue_contract, assert_request_quota_contract, assert_token_budget_contract, assert_fenced_run_store_contract, assert_provider_request_journal_contract, assert_free_tier_registry_contract, assert_issue_intake_contract)


DSN = os.environ.get("TEST_POSTGRES_DSN")
if DSN and make_conninfo is not None:
    # Bound database waits so a lock/query regression fails with a useful error
    # instead of leaving the integration job apparently alive indefinitely.
    DSN = make_conninfo(
        DSN,
        connect_timeout=10,
        options=(
            "-c statement_timeout=90000 "
            "-c lock_timeout=30000 "
            "-c idle_in_transaction_session_timeout=120000"
        ),
    )
SKIP_REASON = "Set TEST_POSTGRES_DSN and install psycopg[binary] to run real PostgreSQL integration tests."
POSTGRES_VERSION = os.environ.get("TEST_POSTGRES_VERSION")


def make_run(task_id="fenced-run-1"):
    run = create_run(
        TaskSpec("Build safe storage", "Integration Demo", ("src/storage.py",)),
        task_id,
    )
    run = record_role_outputs(run, Role.COORDINATOR, {
        "task_record": "Task accepted",
        "status_report": "Ready for planning",
    })
    run = advance_run(run, Phase.PLANNING)
    return record_role_outputs(run, Role.TECHNICAL_LEAD, {
        "technical_plan": "Use transactional storage",
        "acceptance_criteria": "Round-trip and immutability tests pass",
    })


def _claim_task_in_process(dsn, schema, worker_id, now_iso):
    import psycopg
    from psycopg import sql as psycopg_sql
    from orchestrator.postgresql_task_queue import PostgreSQLTaskQueue

    def connect():
        conn = psycopg.connect(dsn)
        conn.execute(
            psycopg_sql.SQL("SET search_path TO {}").format(psycopg_sql.Identifier(schema))
        )
        conn.commit()
        return conn

    claim = PostgreSQLTaskQueue(connect).claim_next_fenced(
        worker_id, lease_seconds=120, now=datetime.fromisoformat(now_iso),
    )
    return claim.task_id if claim is not None else None




def _save_run_in_process(dsn, schema, task_id, claim_values, now_iso, *, raise_on_rejection=False):
    import psycopg
    from psycopg import sql as psycopg_sql
    from orchestrator.postgresql_fenced_run_store import PostgreSQLFencedRunStore
    from orchestrator.storage import RunStoreError
    from orchestrator.task_queue import LeaseClaim

    def connect():
        conn = psycopg.connect(dsn)
        conn.execute(
            psycopg_sql.SQL("SET search_path TO {}").format(psycopg_sql.Identifier(schema))
        )
        conn.commit()
        return conn

    claim = LeaseClaim(*claim_values)
    try:
        PostgreSQLFencedRunStore(connect).save_if_claim_owned(
            make_run(task_id), claim, now=datetime.fromisoformat(now_iso),
        )
        return "saved"
    except RunStoreError:
        if raise_on_rejection:
            raise
        return "rejected"


def _race_expired_save_in_process(dsn, schema, task_id, claim_values, now_iso, barrier, result_queue):
    """Compete with a new lease claim; an expired generation must never persist."""
    barrier.wait(timeout=20)
    result_queue.put(_save_run_in_process(
        dsn, schema, task_id, claim_values, now_iso,
    ))


def _race_reclaim_in_process(dsn, schema, worker_id, now_iso, barrier, result_queue):
    """Race a PostgreSQL reclaim against an expired worker's fenced save."""
    import psycopg
    from psycopg import sql as psycopg_sql
    from orchestrator.postgresql_task_queue import PostgreSQLTaskQueue

    def connect():
        conn = psycopg.connect(dsn)
        conn.execute(
            psycopg_sql.SQL("SET search_path TO {}").format(psycopg_sql.Identifier(schema))
        )
        conn.commit()
        return conn

    barrier.wait(timeout=20)
    # SKIP LOCKED is allowed to return no row while the competing stale
    # writer briefly owns the queue row. Retry the same deterministic claim
    # after that transaction releases its lock; do not treat contention as
    # proof that the task is unavailable.
    import time
    queue = PostgreSQLTaskQueue(connect)
    claim = None
    for _ in range(40):
        claim = queue.claim_next_fenced(
            worker_id, lease_seconds=300, now=datetime.fromisoformat(now_iso),
        )
        if claim is not None:
            break
        time.sleep(0.05)
    result_queue.put(None if claim is None else (
        claim.task_id, claim.worker_id, claim.lease_generation, claim.lease_until,
    ))


def _save_run_then_crash_in_process(dsn, schema, task_id, claim_values, now_iso):
    """Commit durable run state, then terminate abruptly before queue completion."""
    try:
        outcome = _save_run_in_process(
            dsn, schema, task_id, claim_values, now_iso, raise_on_rejection=True,
        )
    except RunStoreError as exc:
        print(f"Crash simulation persistence rejected: {exc}", flush=True)
        os._exit(74)
    os._exit(73 if outcome == "saved" else 74)





def _save_run_during_artifact_insert_in_process(
    dsn, schema, task_id, claim_values, now_iso, application_name,
):
    """Enter artifact persistence in a named backend so the parent can kill this worker."""
    import psycopg
    from psycopg import sql as psycopg_sql
    from orchestrator.postgresql_fenced_run_store import PostgreSQLFencedRunStore
    from orchestrator.task_queue import LeaseClaim

    def connect():
        conn = psycopg.connect(dsn)
        conn.execute(
            psycopg_sql.SQL("SET search_path TO {}").format(psycopg_sql.Identifier(schema))
        )
        conn.execute(
            "SELECT set_config('application_name', %s, false)", (application_name,),
        )
        conn.commit()
        return conn

    PostgreSQLFencedRunStore(connect).save_if_claim_owned(
        make_run(task_id), LeaseClaim(*claim_values),
        now=datetime.fromisoformat(now_iso),
    )
    os._exit(79)



def _claim_then_crash_in_process(dsn, schema, worker_id, now_iso, send_conn):
    """Claim a task, report the committed lease, then die before doing any work."""
    import psycopg
    from psycopg import sql as psycopg_sql
    from orchestrator.postgresql_task_queue import PostgreSQLTaskQueue

    def connect():
        conn = psycopg.connect(dsn)
        conn.execute(
            psycopg_sql.SQL("SET search_path TO {}").format(psycopg_sql.Identifier(schema))
        )
        conn.commit()
        return conn

    claim = PostgreSQLTaskQueue(connect).claim_next_fenced(
        worker_id, lease_seconds=120, now=datetime.fromisoformat(now_iso),
    )
    send_conn.send(None if claim is None else (
        claim.task_id, claim.worker_id, claim.lease_generation, claim.lease_until,
    ))
    send_conn.close()
    os._exit(77 if claim is not None else 78)



def _insert_then_crash_before_commit(dsn, schema, marker, ready_event):
    """Exit abruptly with an open transaction so PostgreSQL must roll it back."""
    import psycopg
    from psycopg import sql as psycopg_sql

    conn = psycopg.connect(dsn)
    conn.execute(
        psycopg_sql.SQL("SET search_path TO {}").format(psycopg_sql.Identifier(schema))
    )
    conn.execute(
        "INSERT INTO crash_atomicity_probe(marker) VALUES (%s)", (marker,),
    )
    ready_event.set()
    os._exit(75)


def _create_migration_objects_then_crash(dsn, schema, ready_event):
    """Die after transactional DDL but before its migration ledger commit."""
    import psycopg
    from psycopg import sql as psycopg_sql

    conn = psycopg.connect(dsn)
    conn.execute(
        psycopg_sql.SQL("SET search_path TO {}").format(psycopg_sql.Identifier(schema))
    )
    conn.execute("SELECT pg_advisory_xact_lock(%s,%s)", (731904221, 0))
    conn.execute("CREATE TABLE migration_crash_probe(id INTEGER PRIMARY KEY)")
    conn.execute("INSERT INTO migration_crash_probe(id) VALUES (1)")
    # Model the runner's ledger write in the same still-open transaction.
    # A process death before COMMIT must roll back both the DDL and this row.
    conn.execute(
        """INSERT INTO schema_migrations(
               version,migration_name,checksum_sha256
           ) VALUES (3,'0003_crash_retry_probe',%s)""",
        ("0" * 64,),
    )
    ready_event.set()
    os._exit(76)

def _reserve_quota_in_process(dsn, schema, provider_id, now_iso):
    import psycopg
    from psycopg import sql as psycopg_sql
    from orchestrator.postgresql_quota_ledger import PostgreSQLDailyUsageLedger
    from orchestrator.quota_ledger import DailyQuotaExceeded

    def connect():
        conn = psycopg.connect(dsn)
        conn.execute(
            psycopg_sql.SQL("SET search_path TO {}").format(psycopg_sql.Identifier(schema))
        )
        conn.commit()
        return conn

    try:
        return PostgreSQLDailyUsageLedger(connect).reserve(
            provider_id, 1, now=datetime.fromisoformat(now_iso),
        )
    except DailyQuotaExceeded:
        return "exhausted"


@unittest.skipUnless(DSN and psycopg is not None, SKIP_REASON)
class PostgreSQLRealIntegrationTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.admin = psycopg.connect(DSN)
        cls.migration_dir = Path(__file__).resolve().parents[1] / "migrations" / "postgresql"

        def connect():
            conn = psycopg.connect(DSN)
            conn.execute(
                sql.SQL("SET search_path TO {}").format(sql.Identifier(cls.schema))
            )
            conn.commit()
            return conn

        cls.connect = staticmethod(connect)

    @classmethod
    def tearDownClass(cls):
        cls.admin.close()

    def setUp(self):
        # Every test gets a fresh schema. Sharing one schema made tests order-
        # dependent: pending queue rows, migration-ledger edits and fixed test
        # identifiers leaked into later tests and caused false CI failures.
        cls = type(self)
        cls.schema = "fp_it_" + uuid.uuid4().hex
        cls.admin.execute(
            sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(cls.schema))
        )
        cls.admin.commit()
        self.migration_runner = PostgreSQLMigrationRunner(
            cls.connect, cls.migration_dir,
        )
        applied = self.migration_runner.apply_all()
        if tuple(item.version for item in applied) != tuple(range(1, 19)):
            raise AssertionError("Fresh PostgreSQL schema did not apply all migrations.")
        self.now = datetime.now(timezone.utc)

    def tearDown(self):
        cls = type(self)
        cls.admin.execute(
            sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(cls.schema))
        )
        cls.admin.commit()

    def test_process_slot_registry_bounds_advisory_lock_wait(self):
        blocker = self.connect()
        try:
            blocker.execute(
                "SELECT pg_advisory_xact_lock(%s,%s)", (731904221, 1),
            )
            registry = PostgreSQLWorkerProcessSlotRegistry(
                self.connect, lock_timeout_ms=150, statement_timeout_ms=1000,
            )
            started = monotonic()
            with self.assertRaises(PostgreSQLWorkerSlotError):
                registry.reserve(
                    "integration-lock-timeout", "worker-lock-timeout",
                    capacity=1, lease_seconds=30,
                )
            elapsed = monotonic() - started
            self.assertLess(elapsed, 2.0)
        finally:
            blocker.rollback()
            blocker.close()

    def test_global_process_slot_capacity_serializes_independent_dispatchers(self):
        barrier = Barrier(2)
        registries = (
            PostgreSQLWorkerProcessSlotRegistry(self.connect),
            PostgreSQLWorkerProcessSlotRegistry(self.connect),
        )

        def reserve(index):
            barrier.wait(timeout=10)
            return registries[index].reserve(
                "integration-global-fleet", f"worker-{index}",
                capacity=1, lease_seconds=30,
            )

        with ThreadPoolExecutor(max_workers=2) as pool:
            outcomes = list(pool.map(reserve, (0, 1)))

        winners = [item for item in outcomes if item is not None]
        self.assertEqual(len(winners), 1)
        self.assertTrue(registries[0].release(
            winners[0].reservation_id, winners[0].generation,
        ))
        self.assertFalse(registries[0].release(
            winners[0].reservation_id, winners[0].generation,
        ))

    def test_supervised_dispatcher_holds_real_postgresql_slot_until_child_exit(self):
        import orchestrator.supervised_worker_dispatcher as supervised_dispatcher

        worker_id = "integration-dispatcher-" + uuid.uuid4().hex[:8]
        registry = PostgreSQLWorkerProcessSlotRegistry(self.connect)
        spec = WorkerProcessSpec(
            worker_id=worker_id,
            backend="sqlite",
            provider_id="openrouter",
            model_id="openai/gpt-oss-120b:free",
            api_key_env="OPENROUTER_API_KEY",
            sqlite_database_path=str(Path(tempfile.gettempdir()) / (worker_id + ".sqlite")),
            max_iterations=1,
            execution_timeout_seconds=10,
            output_limit_bytes=4096,
        )
        observed = []

        def fake_child(*args, **kwargs):
            with self.connect() as connection:
                row = connection.execute(
                    """SELECT status,expires_at > clock_timestamp()
                       FROM worker_process_slot_reservations
                       WHERE scope_id=%s AND worker_id=%s""",
                    ("integration-dispatcher-fleet", worker_id),
                ).fetchone()
            observed.append(row)
            self.assertEqual(row, ("active", True))
            return object()

        launcher_name = (
            "run_trusted_sqlite_openrouter_windows_child"
            if os.name == "nt" else "run_trusted_sqlite_openrouter_child"
        )
        with patch.object(
            supervised_dispatcher, launcher_name, side_effect=fake_child,
        ) as launcher:
            report = supervised_dispatcher.run_supervised_worker_fleet(
                [worker_id],
                lambda _worker_id: spec,
                lambda _worker_id: ("test-api-key", None),
                max_parallel_workers=1,
                slot_registry=registry,
                slot_scope_id="integration-dispatcher-fleet",
                global_capacity=1,
                slot_lease_seconds=30,
            )

        self.assertEqual(report.workers_succeeded, 1)
        self.assertEqual(launcher.call_count, 1)
        self.assertEqual(observed, [("active", True)])
        with self.connect() as connection:
            row = connection.execute(
                """SELECT status,expires_at <= clock_timestamp()
                   FROM worker_process_slot_reservations
                   WHERE scope_id=%s AND worker_id=%s""",
                ("integration-dispatcher-fleet", worker_id),
            ).fetchone()
        self.assertEqual(row, ("released", True))

    def test_process_slot_scope_rejects_capacity_changes(self):
        registry = PostgreSQLWorkerProcessSlotRegistry(self.connect)
        first = registry.reserve(
            "integration-fixed-capacity", "worker-fixed-capacity",
            capacity=2, lease_seconds=30,
        )
        self.assertIsNotNone(first)
        with self.assertRaisesRegex(RuntimeError, "cannot change its configured global capacity"):
            registry.reserve(
                "integration-fixed-capacity", "worker-other-capacity",
                capacity=3, lease_seconds=30,
            )
        self.assertTrue(registry.release(first.reservation_id, first.generation))

    def test_process_slot_generation_fences_stale_renewal_and_release(self):
        registry = PostgreSQLWorkerProcessSlotRegistry(self.connect)
        first = registry.reserve(
            "integration-generation-fleet", "worker-generation",
            capacity=1, lease_seconds=30,
        )
        self.assertIsNotNone(first)
        self.assertTrue(registry.release(first.reservation_id, first.generation))

        second = registry.reserve(
            "integration-generation-fleet", "worker-generation",
            capacity=1, lease_seconds=30,
        )
        self.assertIsNotNone(second)
        self.assertEqual(second.generation, first.generation + 1)
        self.assertFalse(registry.renew(
            first.reservation_id, first.generation, lease_seconds=30,
        ))
        self.assertFalse(registry.release(first.reservation_id, first.generation))
        self.assertTrue(registry.renew(
            second.reservation_id, second.generation, lease_seconds=30,
        ))
        self.assertTrue(registry.release(
            second.reservation_id, second.generation,
        ))

    def test_process_slot_expired_lease_is_reclaimed_with_new_generation(self):
        registry = PostgreSQLWorkerProcessSlotRegistry(self.connect)
        first = registry.reserve(
            "integration-expiry-fleet", "worker-expiry",
            capacity=1, lease_seconds=30,
        )
        self.assertIsNotNone(first)
        with self.connect() as connection:
            connection.execute(
                """UPDATE worker_process_slot_reservations
                   SET expires_at=clock_timestamp() - interval '1 second'
                   WHERE reservation_id=%s""",
                (first.reservation_id,),
            )
        second = registry.reserve(
            "integration-expiry-fleet", "worker-expiry",
            capacity=1, lease_seconds=30,
        )
        self.assertIsNotNone(second)
        self.assertEqual(second.generation, first.generation + 1)
        self.assertNotEqual(second.reservation_id, first.reservation_id)
        self.assertFalse(registry.release(first.reservation_id, first.generation))
        self.assertTrue(registry.release(second.reservation_id, second.generation))

    def test_process_slot_stale_release_racing_reclaim_cannot_release_new_generation(self):
        registry = PostgreSQLWorkerProcessSlotRegistry(self.connect)
        first = registry.reserve(
            "integration-reclaim-race-fleet", "worker-reclaim-race",
            capacity=1, lease_seconds=30,
        )
        self.assertIsNotNone(first)
        with self.connect() as connection:
            connection.execute(
                """UPDATE worker_process_slot_reservations
                   SET expires_at=clock_timestamp() - interval '1 second'
                   WHERE reservation_id=%s""",
                (first.reservation_id,),
            )

        barrier = Barrier(2)

        def reclaim():
            barrier.wait(timeout=10)
            return registry.reserve(
                "integration-reclaim-race-fleet", "worker-reclaim-race",
                capacity=1, lease_seconds=30,
            )

        def stale_release():
            barrier.wait(timeout=10)
            return registry.release(first.reservation_id, first.generation)

        with ThreadPoolExecutor(max_workers=2) as pool:
            reclaim_future = pool.submit(reclaim)
            release_future = pool.submit(stale_release)
            second = reclaim_future.result(timeout=15)
            stale_release_result = release_future.result(timeout=15)

        self.assertIsNotNone(second)
        self.assertEqual(second.generation, first.generation + 1)
        self.assertNotEqual(second.reservation_id, first.reservation_id)
        # The stale release may win before reclaim, but it must never release
        # the newly issued generation. The reclaimed reservation stays active.
        self.assertIn(stale_release_result, (True, False))
        with self.connect() as connection:
            row = connection.execute(
                """SELECT reservation_id,generation,status,
                          expires_at > clock_timestamp()
                   FROM worker_process_slot_reservations
                   WHERE scope_id=%s AND worker_id=%s""",
                ("integration-reclaim-race-fleet", "worker-reclaim-race"),
            ).fetchone()
        self.assertEqual(row, (second.reservation_id, second.generation, "active", True))
        self.assertTrue(registry.release(second.reservation_id, second.generation))

    def test_process_slot_active_worker_cannot_reserve_twice(self):
        registry = PostgreSQLWorkerProcessSlotRegistry(self.connect)
        first = registry.reserve(
            "integration-duplicate-fleet", "worker-duplicate",
            capacity=2, lease_seconds=30,
        )
        self.assertIsNotNone(first)
        duplicate = registry.reserve(
            "integration-duplicate-fleet", "worker-duplicate",
            capacity=2, lease_seconds=30,
        )
        self.assertIsNone(duplicate)
        self.assertTrue(registry.release(first.reservation_id, first.generation))

    def test_trusted_postgresql_child_process_runs_idle_iteration_with_verify_full(self):
        ssl_root_cert = os.environ.get("TEST_POSTGRES_SSLROOTCERT")
        if not ssl_root_cert:
            self.skipTest("CI TLS root certificate is required for the real PostgreSQL child-process test.")

        model_id = "openai/gpt-oss-120b:free"
        registry = PostgreSQLFreeTierRegistry(self.connect)
        registry.record_verification(
            provider_id="openrouter",
            model_id=model_id,
            status="free",
            verified_at=self.now,
            recheck_after=self.now + timedelta(days=1),
            source_name="integration-test-operator-evidence",
            source_url="https://example.com/operator-free-tier-evidence",
        )

        # Give the child a dedicated least-privilege login whose default
        # search_path is this test's isolated schema. The admin DSN is never
        # passed to the child process.
        role = "fp_worker_" + uuid.uuid4().hex[:20]
        password = uuid.uuid4().hex + uuid.uuid4().hex
        self.admin.execute(
            sql.SQL("CREATE ROLE {} LOGIN PASSWORD {}").format(
                sql.Identifier(role), sql.Literal(password)
            )
        )
        self.admin.execute(
            sql.SQL("GRANT CONNECT ON DATABASE {} TO {}").format(
                sql.Identifier("postgres"), sql.Identifier(role)
            )
        )
        self.admin.execute(
            sql.SQL("GRANT USAGE ON SCHEMA {} TO {}").format(
                sql.Identifier(type(self).schema), sql.Identifier(role)
            )
        )
        self.admin.execute(
            sql.SQL("GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA {} TO {}").format(
                sql.Identifier(type(self).schema), sql.Identifier(role)
            )
        )
        self.admin.execute(
            sql.SQL("GRANT ALL PRIVILEGES ON ALL SEQUENCES IN SCHEMA {} TO {}").format(
                sql.Identifier(type(self).schema), sql.Identifier(role)
            )
        )
        self.admin.execute(
            sql.SQL("ALTER ROLE {} IN DATABASE {} SET search_path = {}").format(
                sql.Identifier(role),
                sql.Identifier("postgres"),
                sql.Literal(type(self).schema),
            )
        )
        self.admin.commit()

        try:
            admin_url = urlsplit(os.environ["TEST_POSTGRES_DSN"])
            if not admin_url.hostname or not admin_url.port:
                raise AssertionError("The PostgreSQL integration DSN must include a host and port.")
            child_query = dict(parse_qsl(admin_url.query, keep_blank_values=True))
            child_query.update({
                "sslmode": "verify-full",
                "sslrootcert": ssl_root_cert,
            })
            child_dsn = urlunsplit((
                admin_url.scheme,
                f"{quote(role, safe='')}:{quote(password, safe='')}@{admin_url.hostname}:{admin_url.port}",
                admin_url.path,
                urlencode(child_query),
                "",
            ))

            spec = WorkerProcessSpec(
                worker_id="trusted-pg-child-" + uuid.uuid4().hex[:12],
                backend="postgresql",
                provider_id="openrouter",
                model_id=model_id,
                api_key_env="OPENROUTER_API_KEY",
                database_url_env="WORKER_DATABASE_URL",
                max_iterations=1,
                lease_seconds=60,
                execution_timeout_seconds=20,
                output_limit_bytes=4096,
            )
            outcome = run_trusted_postgresql_openrouter_child(
                spec,
                "integration-test-placeholder-key",
                child_dsn,
                cwd=str(Path(__file__).resolve().parents[1]),
            )
            self.assertEqual(outcome.response.status, "ok")
            self.assertEqual(outcome.response.worker_id, spec.worker_id)
            self.assertEqual(outcome.response.result["worker_id"], spec.worker_id)
            self.assertEqual(outcome.response.result["iterations"], 1)
            self.assertEqual(outcome.response.result["idle"], 1)
            self.assertEqual(outcome.response.result["executed"], 0)
            self.assertEqual(outcome.response.result["stop_reason"], "iteration_limit")
            self.assertEqual(outcome.process.exit_code, 0)
            self.assertFalse(outcome.process.timed_out)
            self.assertFalse(outcome.process.output_limited)
        finally:
            self.admin.execute(
                sql.SQL("DROP OWNED BY {}").format(sql.Identifier(role))
            )
            self.admin.execute(
                sql.SQL("DROP ROLE {}").format(sql.Identifier(role))
            )
            self.admin.commit()

    def test_postgresql_handoff_journal_is_idempotent_append_only_and_concurrency_safe(self):
        journal = PostgreSQLHandoffJournal(self.connect)
        base = {
            "task_id": "handoff-contract-main",
            "from_agent": "orchestrator",
            "to_agent": "specialist-engineer",
            "phase": "implementation",
            "artifact_digests": ("a" * 64, "b" * 64),
            "idempotency_key": "handoff-main-1",
            "occurred_at": 1_800_000_000,
        }
        self.assertTrue(journal.record_handoff(**base))
        self.assertFalse(journal.record_handoff(**base))
        changed = dict(base, artifact_digests=("c" * 64,))
        with self.assertRaises(HandoffJournalError):
            journal.record_handoff(**changed)

        events = journal.events(base["task_id"])
        self.assertEqual(len(events), 1)
        self.assertEqual(events[0]["artifact_digests"], ["a" * 64, "b" * 64])
        report = journal.verify()
        self.assertTrue(report["ok"], report["issues"])
        self.assertEqual(report["event_count"], 1)

        # The database, not just the Python adapter, protects immutable history.
        with self.connect() as connection:
            with self.assertRaises(psycopg.Error):
                connection.execute(
                    "UPDATE agent_handoff_events SET phase='tampered' WHERE idempotency_key=%s",
                    (base["idempotency_key"],),
                )
            connection.rollback()
            with self.assertRaises(psycopg.Error):
                connection.execute("TRUNCATE agent_handoff_events")
            connection.rollback()

        barrier = Barrier(2)

        def append_concurrently(index):
            worker_journal = PostgreSQLHandoffJournal(self.connect)
            barrier.wait(timeout=10)
            return worker_journal.record_handoff(
                task_id=f"handoff-concurrent-{index}",
                from_agent="orchestrator",
                to_agent="qa-engineer",
                phase="qa",
                artifact_digests=(str(index) * 64,),
                idempotency_key=f"handoff-concurrent-key-{index}",
                occurred_at=1_800_000_010 + index,
            )

        with ThreadPoolExecutor(max_workers=2) as pool:
            appended = list(pool.map(append_concurrently, (1, 2)))
        self.assertEqual(appended, [True, True])
        final_report = journal.verify()
        self.assertTrue(final_report["ok"], final_report["issues"])
        self.assertEqual(final_report["event_count"], 3)
        self.assertEqual(len(final_report["last_hash"]), 64)

    def test_postgresql_handoff_verifier_rejects_disabled_append_only_trigger(self):
        journal = PostgreSQLHandoffJournal(self.connect)
        base = {
            "task_id": "handoff-disabled-trigger",
            "from_agent": "orchestrator",
            "to_agent": "technical-lead",
            "phase": "planning",
            "artifact_digests": ("d" * 64,),
            "idempotency_key": "handoff-disabled-trigger-1",
            "occurred_at": 1_800_000_100,
        }
        journal.record_handoff(**base)
        with self.connect() as connection:
            connection.execute(
                "ALTER TABLE agent_handoff_events "
                "DISABLE TRIGGER agent_handoff_events_no_update_or_delete"
            )
        try:
            report = journal.verify()
        finally:
            with self.connect() as connection:
                connection.execute(
                    "ALTER TABLE agent_handoff_events "
                    "ENABLE TRIGGER agent_handoff_events_no_update_or_delete"
                )
        self.assertFalse(report["ok"])
        self.assertIn(
            {
                "code": "disabled_append_only_trigger",
                "detail": "agent_handoff_events_no_update_or_delete",
            },
            report["issues"],
        )

    def test_postgresql_provider_recovery_inspector_rejects_disabled_journal_trigger(self):
        with self.connect() as connection:
            connection.execute(
                "ALTER TABLE provider_request_events "
                "DISABLE TRIGGER provider_request_no_update_or_delete"
            )
        try:
            report = inspect_postgresql_task_resume_state(self.connect)
        finally:
            with self.connect() as connection:
                connection.execute(
                    "ALTER TABLE provider_request_events "
                    "ENABLE TRIGGER provider_request_no_update_or_delete"
                )
        self.assertFalse(report["ok"])
        self.assertEqual(report["provider_safety"], "manual_reconciliation_required")
        self.assertFalse(report["automatic_provider_retry"])
        self.assertIn(
            {
                "code": "disabled_append_only_trigger",
                "detail": "provider_request_events.provider_request_no_update_or_delete",
            },
            report["issues"],
        )

    def test_postgresql_composite_execution_store_implements_portable_fenced_boundary(self):
        store = PostgreSQLFencedExecutionStore(self.connect)
        self.assertIsInstance(store, FencedExecutionStore)
        run = make_run("pg-composite-execution")
        store.enqueue(run.task_id, {
            "task": run.spec.task,
            "project": run.spec.project,
            "allowed_paths": list(run.spec.allowed_paths),
        }, now=self.now)
        stale = store.claim_next_fenced(
            "pg-composite-worker-a", lease_seconds=30, now=self.now,
        )
        current = store.claim_next_fenced(
            "pg-composite-worker-b", lease_seconds=60,
            now=self.now + timedelta(seconds=31),
        )
        self.assertIsNotNone(stale)
        self.assertIsNotNone(current)
        self.assertGreater(current.lease_generation, stale.lease_generation)

        with self.assertRaises(RunStoreError):
            store.persist_run(
                run, stale, now=self.now + timedelta(seconds=32),
            )
        with store.heartbeat(
            current, lease_seconds=60, interval_seconds=10,
        ) as heartbeat:
            heartbeat.require_live()
            store.persist_run(
                run, current, now=self.now + timedelta(seconds=33),
            )
        self.assertEqual(store.load_run(run.task_id), run)
        completed = store.complete_claim(
            current, now=self.now + timedelta(seconds=34),
        )
        self.assertEqual(completed.status.value, "completed")
        store.close()

    def test_postgresql_worker_blocks_unapproved_task_without_provider_call(self):
        factory = self.connect
        queue = PostgreSQLTaskQueue(factory)
        store = PostgreSQLFencedRunStore(factory)
        approvals = PostgreSQLApprovalLedger(factory)
        quota = PostgreSQLDailyUsageLedger(factory)
        telemetry = PostgreSQLProviderUsageLedger(factory)

        class NeverCallAdapter:
            provider_id = "offline-worker"
            model_id = "deterministic-v1"

            def __init__(self):
                self.calls = 0

            def generate(self, request):
                self.calls += 1
                raise AssertionError("Provider must not be called without intake approval.")

        adapter = NeverCallAdapter()
        gateway = ProviderGateway(
            ProviderConfig(
                "offline-worker", "deterministic-v1",
                free_tier_only=False, max_requests_per_day=10,
            ),
            adapter, usage_ledger=quota, telemetry_ledger=telemetry,
        )
        run = make_run("pg-worker-unapproved")
        queue.enqueue(run.task_id, {
            "task": run.spec.task,
            "project": run.spec.project,
            "allowed_paths": list(run.spec.allowed_paths),
        }, now=self.now)
        seed_claim = queue.claim_next_fenced(
            "pg-worker-seed", lease_seconds=60, now=self.now,
        )
        store.save_if_claim_owned(
            run, seed_claim, now=self.now + timedelta(seconds=1),
        )
        journal = PostgreSQLHandoffJournal(factory)
        for role, phase in (
            (Role.COORDINATOR, Phase.INTAKE),
            (Role.TECHNICAL_LEAD, Phase.PLANNING),
        ):
            journal.record_handoff(
                task_id=run.task_id, from_agent="orchestrator",
                to_agent=role.value, phase=phase.value,
                artifact_digests=role_artifact_digests(run, role, phase=phase),
                idempotency_key=f"role:{run.task_id}:{phase.value}:{role.value}",
                occurred_at=int(self.now.timestamp()),
            )
        journal.close()
        queue.block_claim(seed_claim, reason="prepare saved run", now=self.now + timedelta(seconds=2))
        queue.requeue(
            run.task_id, "pg-worker-operator",
            reason="return seeded task to pending", now=self.now + timedelta(seconds=3),
        )

        result = run_one_postgresql_iteration(
            "pg-worker", gateway, queue, store, approvals,
            connection_factory=factory, lease_seconds=60,
            now=self.now + timedelta(seconds=4),
        )
        self.assertEqual(result.outcome, "BLOCKED")
        self.assertEqual(result.reason_code, "ControllerError")
        self.assertEqual(adapter.calls, 0)
        self.assertEqual(queue.get(run.task_id).status.value, "blocked")
        with self.connect() as connection:
            request_count = connection.execute(
                "SELECT COUNT(*) FROM provider_request_events WHERE task_id=%s",
                (run.task_id,),
            ).fetchone()[0]
        self.assertEqual(request_count, 0)

    def test_postgresql_worker_reconciles_saved_role_artifact_into_handoff_journal(self):
        factory = self.connect
        queue = PostgreSQLTaskQueue(factory)
        store = PostgreSQLFencedRunStore(factory)
        approvals = PostgreSQLApprovalLedger(factory)
        quota = PostgreSQLDailyUsageLedger(factory)
        telemetry = PostgreSQLProviderUsageLedger(factory)

        class NeverCallAdapter:
            provider_id = "offline-handoff"
            model_id = "deterministic-v1"

            def __init__(self):
                self.calls = 0

            def generate(self, request):
                self.calls += 1
                raise AssertionError("Saved role artifacts must be reused without provider calls.")

        adapter = NeverCallAdapter()
        gateway = ProviderGateway(
            ProviderConfig(
                "offline-handoff", "deterministic-v1",
                free_tier_only=False, max_requests_per_day=10,
            ),
            adapter, usage_ledger=quota, telemetry_ledger=telemetry,
        )
        run = make_run("pg-worker-handoff-reconcile")
        queue.enqueue(run.task_id, {
            "task": run.spec.task,
            "project": run.spec.project,
            "allowed_paths": list(run.spec.allowed_paths),
        }, now=self.now)
        seed_claim = queue.claim_next_fenced(
            "pg-handoff-seed", lease_seconds=60, now=self.now,
        )
        store.save_if_claim_owned(
            run, seed_claim, now=self.now + timedelta(seconds=1),
        )
        journal = PostgreSQLHandoffJournal(factory)
        historical_digests = role_artifact_digests(
            run, Role.COORDINATOR, phase=Phase.INTAKE,
        )
        journal.record_handoff(
            task_id=run.task_id, from_agent="orchestrator",
            to_agent=Role.COORDINATOR.value, phase=Phase.INTAKE.value,
            artifact_digests=historical_digests,
            idempotency_key=f"role:{run.task_id}:intake:{Role.COORDINATOR.value}",
            occurred_at=int(self.now.timestamp()),
        )
        approvals.record_decision(
            run.task_id, ApprovalStage.INTAKE, "pg-human-reviewer",
            scope_fingerprint(run.spec), True, now=self.now + timedelta(seconds=2),
        )
        queue.block_claim(seed_claim, reason="prepare saved run", now=self.now + timedelta(seconds=3))
        queue.requeue(
            run.task_id, "pg-handoff-operator",
            reason="return seeded task to pending", now=self.now + timedelta(seconds=4),
        )

        result = run_one_postgresql_iteration(
            "pg-handoff-worker", gateway, queue, store, approvals,
            connection_factory=factory, lease_seconds=60,
            now=self.now + timedelta(seconds=5),
        )
        self.assertEqual(result.outcome, "PHASE_EXECUTED")
        self.assertEqual(adapter.calls, 0)
        report = journal.verify()
        self.assertTrue(report["ok"], report["issues"])
        events = journal.events(run.task_id)
        self.assertEqual(len(events), 2)
        current_event = next(event for event in events if event["phase"] == run.workflow.phase.value)
        self.assertEqual(current_event["from_agent"], "orchestrator")
        self.assertEqual(current_event["to_agent"], Role.TECHNICAL_LEAD.value)
        self.assertEqual(len(current_event["artifact_digests"]), 2)

    def test_postgresql_worker_blocks_legacy_artifacts_without_historical_handoff(self):
        factory = self.connect
        queue = PostgreSQLTaskQueue(factory)
        store = PostgreSQLFencedRunStore(factory)
        approvals = PostgreSQLApprovalLedger(factory)
        quota = PostgreSQLDailyUsageLedger(factory)
        telemetry = PostgreSQLProviderUsageLedger(factory)

        class NeverCallAdapter:
            provider_id = "offline-legacy-handoff"
            model_id = "deterministic-v1"

            def __init__(self):
                self.calls = 0

            def generate(self, request):
                self.calls += 1
                raise AssertionError("Legacy handoff gaps must block before provider calls.")

        adapter = NeverCallAdapter()
        gateway = ProviderGateway(
            ProviderConfig(
                "offline-legacy-handoff", "deterministic-v1",
                free_tier_only=False, max_requests_per_day=10,
            ),
            adapter, usage_ledger=quota, telemetry_ledger=telemetry,
        )
        run = make_run("pg-worker-legacy-handoff")
        queue.enqueue(run.task_id, {
            "task": run.spec.task,
            "project": run.spec.project,
            "allowed_paths": list(run.spec.allowed_paths),
        }, now=self.now)
        seed_claim = queue.claim_next_fenced(
            "pg-legacy-seed", lease_seconds=60, now=self.now,
        )
        store.save_if_claim_owned(
            run, seed_claim, now=self.now + timedelta(seconds=1),
        )
        approvals.record_decision(
            run.task_id, ApprovalStage.INTAKE, "pg-human-reviewer",
            scope_fingerprint(run.spec), True, now=self.now + timedelta(seconds=2),
        )
        queue.block_claim(seed_claim, reason="prepare legacy run", now=self.now + timedelta(seconds=3))
        queue.requeue(
            run.task_id, "pg-legacy-operator",
            reason="exercise historical handoff coverage", now=self.now + timedelta(seconds=4),
        )

        result = run_one_postgresql_iteration(
            "pg-legacy-worker", gateway, queue, store, approvals,
            connection_factory=factory, lease_seconds=60,
            now=self.now + timedelta(seconds=5),
        )
        self.assertEqual(result.outcome, "BLOCKED")
        self.assertEqual(result.reason_code, "HandoffJournalCoverageFailure")
        self.assertEqual(adapter.calls, 0)
        self.assertEqual(queue.get(run.task_id).status.value, "blocked")

    def test_postgresql_worker_blocks_ambiguous_provider_attempt_without_replay(self):
        factory = self.connect
        queue = PostgreSQLTaskQueue(factory)
        store = PostgreSQLFencedRunStore(factory)
        approvals = PostgreSQLApprovalLedger(factory)
        quota = PostgreSQLDailyUsageLedger(factory)
        telemetry = PostgreSQLProviderUsageLedger(factory)

        class NeverReplayAdapter:
            provider_id = "offline-recovery"
            model_id = "deterministic-v1"

            def __init__(self):
                self.calls = 0

            def generate(self, request):
                self.calls += 1
                raise AssertionError("An ambiguous provider attempt must never be replayed.")

        adapter = NeverReplayAdapter()
        gateway = ProviderGateway(
            ProviderConfig(
                "offline-recovery", "deterministic-v1",
                free_tier_only=False, max_requests_per_day=10,
            ),
            adapter, usage_ledger=quota, telemetry_ledger=telemetry,
        )
        run = make_run("pg-worker-ambiguous")
        queue.enqueue(run.task_id, {
            "task": run.spec.task,
            "project": run.spec.project,
            "allowed_paths": list(run.spec.allowed_paths),
        }, now=self.now)
        seed_claim = queue.claim_next_fenced(
            "pg-ambiguous-seed", lease_seconds=60, now=self.now,
        )
        store.save_if_claim_owned(
            run, seed_claim, now=self.now + timedelta(seconds=1),
        )
        # Seed the durable historical handoffs for the already-saved artifacts.
        # The worker must pass artifact coverage before it can inspect the
        # ambiguous provider attempt; otherwise the test exercises the wrong gate.
        journal = PostgreSQLHandoffJournal(factory)
        for role, phase in (
            (Role.COORDINATOR, Phase.INTAKE),
            (Role.TECHNICAL_LEAD, Phase.PLANNING),
        ):
            journal.record_handoff(
                task_id=run.task_id, from_agent="orchestrator",
                to_agent=role.value, phase=phase.value,
                artifact_digests=role_artifact_digests(run, role, phase=phase),
                idempotency_key=f"role:{run.task_id}:{phase.value}:{role.value}",
                occurred_at=int(self.now.timestamp()),
            )
        coverage = verify_task_handoff_coverage(run, journal)
        self.assertTrue(coverage.get("ok"), coverage.get("issues"))
        journal.close()
        attempt_id = telemetry.begin_request(
            provider_id="offline-recovery", model_id="deterministic-v1",
            role="technical_lead", task_id=run.task_id,
            phase=run.workflow.phase.value, now=self.now + timedelta(seconds=2),
        )
        telemetry.finish_request(
            attempt_id, "transport_error_unknown",
            now=self.now + timedelta(seconds=3),
        )
        queue.block_claim(seed_claim, reason="prepare ambiguous attempt", now=self.now + timedelta(seconds=4))
        queue.requeue(
            run.task_id, "pg-ambiguous-operator",
            reason="recovery inspection must decide replay safety", now=self.now + timedelta(seconds=5),
        )

        result = run_one_postgresql_iteration(
            "pg-ambiguous-worker", gateway, queue, store, approvals,
            connection_factory=factory, lease_seconds=60,
            now=self.now + timedelta(seconds=6),
        )
        self.assertEqual(result.outcome, "BLOCKED")
        self.assertEqual(result.reason_code, "ProviderReconciliationRequired")
        self.assertEqual(adapter.calls, 0)
        self.assertEqual(queue.get(run.task_id).status.value, "blocked")

    def test_postgresql_provider_attempt_terminal_success_is_atomic_replay_safe_and_lease_independent(self):
        queue = PostgreSQLTaskQueue(self.connect)
        coordinator = PostgreSQLProviderAttemptCoordinator(self.connect)
        task_id = "pg-attempt-finalize-" + uuid.uuid4().hex[:10]
        actual_now = datetime.now(timezone.utc)
        queue.enqueue(task_id, {
            "task": "Verify durable provider attempt finalization",
            "project": "Integration Demo",
            "allowed_paths": ["orchestrator/postgresql_provider_attempt_coordinator.py"],
        }, now=actual_now)
        stale_claim = queue.claim_next_fenced(
            "pg-attempt-old-worker", lease_seconds=60, now=actual_now,
        )
        provider_id = "integration-provider-" + uuid.uuid4().hex[:8]
        model_id = "integration-model-" + uuid.uuid4().hex[:8]
        attempt_id = "attempt-" + uuid.uuid4().hex[:12]
        request_digest = hashlib.sha256(
            b"postgresql-attempt-finalization-success"
        ).hexdigest()
        prepared = coordinator.prepare_attempt(
            attempt_id=attempt_id, task_id=task_id,
            worker_id=stale_claim.worker_id,
            lease_generation=stale_claim.lease_generation,
            provider_id=provider_id, model_id=model_id,
            role="technical_lead", phase="implementation",
            request_digest=request_digest, daily_limit=20,
            token_daily_limit=1000, max_tokens_per_request=100,
            now=actual_now,
        )
        self.assertEqual(prepared.state, "prepared")
        coordinator.mark_dispatch_intent(attempt_id)

        current_claim = queue.claim_next_fenced(
            "pg-attempt-new-worker", lease_seconds=120,
            now=actual_now + timedelta(seconds=61),
        )
        self.assertGreater(current_claim.lease_generation, stale_claim.lease_generation)

        barrier = Barrier(2)

        def finalize_once():
            local = PostgreSQLProviderAttemptCoordinator(self.connect)
            barrier.wait(timeout=10)
            return local.finalize_attempt(
                attempt_id, "success", input_tokens=13, output_tokens=7,
                now=actual_now + timedelta(seconds=62),
            )

        with ThreadPoolExecutor(max_workers=2) as pool:
            results = list(pool.map(lambda _: finalize_once(), range(2)))
        self.assertEqual([item.state for item in results], ["success", "success"])

        with self.connect() as connection:
            state = connection.execute(
                """SELECT state,input_tokens,output_tokens
                   FROM provider_attempt_states WHERE attempt_id=%s""",
                (attempt_id,),
            ).fetchone()
            self.assertEqual(state, ("success", 13, 7))
            self.assertEqual(
                connection.execute(
                    """SELECT COUNT(*) FROM provider_attempt_state_events
                       WHERE attempt_id=%s AND event_type='success'""",
                    (attempt_id,),
                ).fetchone()[0],
                1,
            )
            self.assertEqual(
                connection.execute(
                    """SELECT COUNT(*) FROM provider_request_events
                       WHERE attempt_id=%s AND event_type='response_received'""",
                    (attempt_id,),
                ).fetchone()[0],
                1,
            )
            usage = connection.execute(
                """SELECT input_tokens,output_tokens,metered
                   FROM provider_daily_token_events
                   WHERE provider_id=%s
                     AND model_id=%s AND utc_date=%s""",
                (provider_id,model_id,actual_now.date()),
            ).fetchall()
            self.assertEqual(usage, [(13, 7, True)])
            reservation = connection.execute(
                "SELECT COUNT(*) FROM provider_token_reservations WHERE attempt_id=%s",
                (attempt_id,),
            ).fetchone()[0]
            self.assertEqual(reservation, 0)
            terminals = connection.execute(
                """SELECT event_type,token_count,usage_event_id
                   FROM provider_token_reservation_events
                   WHERE attempt_id=%s AND event_type IN ('settled','unknown','not_sent')""",
                (attempt_id,),
            ).fetchall()
            self.assertEqual(len(terminals), 1)
            self.assertEqual(terminals[0][0:2], ("settled", 20))

            queue_row = connection.execute(
                "SELECT status,worker_id,lease_generation FROM queued_tasks WHERE task_id=%s",
                (task_id,),
            ).fetchone()
            self.assertEqual(
                queue_row, ("claimed", "pg-attempt-new-worker", current_claim.lease_generation)
            )

        with self.assertRaises(PostgreSQLProviderAttemptError):
            coordinator.finalize_attempt(
                attempt_id, "success", input_tokens=13, output_tokens=8,
            )

    def test_postgresql_provider_attempt_unknown_and_not_sent_release_reservations_safely(self):
        queue = PostgreSQLTaskQueue(self.connect)
        coordinator = PostgreSQLProviderAttemptCoordinator(self.connect)

        unknown_task = "pg-attempt-unknown-" + uuid.uuid4().hex[:10]
        unknown_now = datetime.now(timezone.utc)
        queue.enqueue(unknown_task, {
            "task": "Verify ambiguous provider result accounting",
            "project": "Integration Demo",
            "allowed_paths": ["orchestrator/postgresql_provider_attempt_coordinator.py"],
        }, now=unknown_now)
        unknown_claim = queue.claim_next_fenced(
            "pg-attempt-unknown-worker", lease_seconds=180, now=unknown_now,
        )
        unknown_provider = "integration-provider-unknown-" + uuid.uuid4().hex[:8]
        unknown_model = "integration-model-unknown-" + uuid.uuid4().hex[:8]
        unknown_id = "attempt-" + uuid.uuid4().hex[:12]
        unknown = coordinator.prepare_attempt(
            attempt_id=unknown_id, task_id=unknown_task,
            worker_id=unknown_claim.worker_id,
            lease_generation=unknown_claim.lease_generation,
            provider_id=unknown_provider, model_id=unknown_model,
            role="technical_lead", request_digest=hashlib.sha256(
                b"postgresql-attempt-unknown"
            ).hexdigest(),
            daily_limit=20, token_daily_limit=1000,
            max_tokens_per_request=100, now=unknown_now,
        )
        coordinator.mark_dispatch_intent(unknown_id)
        coordinator.finalize_attempt(unknown_id, "unknown", now=unknown_now)
        coordinator.finalize_attempt(unknown_id, "unknown", now=unknown_now)
        with self.connect() as connection:
            unknown_usage = connection.execute(
                """SELECT input_tokens,output_tokens,metered
                   FROM provider_daily_token_events
                   WHERE provider_id=%s
                     AND model_id=%s AND utc_date=%s""",
                (unknown_provider,unknown_model,unknown_now.date()),
            ).fetchall()
            self.assertEqual(unknown_usage, [(None, None, False)])
            unknown_terminal = connection.execute(
                """SELECT event_type,token_count,usage_event_id
                   FROM provider_token_reservation_events
                   WHERE attempt_id=%s AND event_type IN ('settled','unknown','not_sent')""",
                (unknown_id,),
            ).fetchone()
            self.assertEqual(unknown_terminal[0:2], ("unknown", 0))
            self.assertIsNotNone(unknown_terminal[2])
            self.assertEqual(
                connection.execute(
                    "SELECT COUNT(*) FROM provider_token_reservations WHERE attempt_id=%s",
                    (unknown_id,),
                ).fetchone()[0],
                0,
            )

        not_sent_task = "pg-attempt-not-sent-" + uuid.uuid4().hex[:10]
        not_sent_now = unknown_now + timedelta(seconds=5)
        queue.enqueue(not_sent_task, {
            "task": "Verify pre-dispatch reservation release",
            "project": "Integration Demo",
            "allowed_paths": ["orchestrator/postgresql_provider_attempt_coordinator.py"],
        }, now=not_sent_now)
        not_sent_claim = queue.claim_next_fenced(
            "pg-attempt-not-sent-worker", lease_seconds=180, now=not_sent_now,
        )
        not_sent_provider = "integration-provider-not-sent-" + uuid.uuid4().hex[:8]
        not_sent_model = "integration-model-not-sent-" + uuid.uuid4().hex[:8]
        not_sent_id = "attempt-" + uuid.uuid4().hex[:12]
        coordinator.prepare_attempt(
            attempt_id=not_sent_id, task_id=not_sent_task,
            worker_id=not_sent_claim.worker_id,
            lease_generation=not_sent_claim.lease_generation,
            provider_id=not_sent_provider, model_id=not_sent_model,
            role="technical_lead", request_digest=hashlib.sha256(
                b"postgresql-attempt-not-sent"
            ).hexdigest(),
            daily_limit=20, token_daily_limit=1000,
            max_tokens_per_request=100, now=not_sent_now,
        )
        coordinator.finalize_attempt(not_sent_id, "not_sent", now=not_sent_now)
        with self.connect() as connection:
            self.assertEqual(
                connection.execute(
                    """SELECT event_type,token_count,usage_event_id
                       FROM provider_token_reservation_events
                       WHERE attempt_id=%s AND event_type='not_sent'""",
                    (not_sent_id,),
                ).fetchall(),
                [("not_sent", 0, None)],
            )
            self.assertEqual(
                connection.execute(
                    "SELECT COUNT(*) FROM provider_token_reservations WHERE attempt_id=%s",
                    (not_sent_id,),
                ).fetchone()[0],
                0,
            )
            self.assertEqual(
                connection.execute(
                    """SELECT COUNT(*) FROM provider_daily_token_events
                       WHERE provider_id=%s AND model_id=%s AND utc_date=%s""",
                    (not_sent_provider,not_sent_model,not_sent_now.date()),
                ).fetchone()[0],
                0,
            )

    def test_postgresql_pre_dispatch_recovery_is_idempotent_and_dispatch_intent_stays_ambiguous(self):
        queue = PostgreSQLTaskQueue(self.connect)
        coordinator = PostgreSQLProviderAttemptCoordinator(self.connect)
        now = datetime.now(timezone.utc)

        def prepare(label, dispatch):
            task_id = f"pg-recovery-{label}-" + uuid.uuid4().hex[:10]
            queue.enqueue(task_id, {
                "task": "Verify durable provider-attempt recovery",
                "project": "Integration Demo",
                "allowed_paths": ["orchestrator/postgresql_provider_attempt_coordinator.py"],
            }, now=now)
            claim = queue.claim_next_fenced(
                f"pg-recovery-{label}-worker", lease_seconds=180, now=now,
            )
            provider_id = f"recovery-provider-{label}-" + uuid.uuid4().hex[:8]
            model_id = f"recovery-model-{label}-" + uuid.uuid4().hex[:8]
            attempt_id = "attempt-" + uuid.uuid4().hex[:12]
            coordinator.prepare_attempt(
                attempt_id=attempt_id, task_id=task_id,
                worker_id=claim.worker_id, lease_generation=claim.lease_generation,
                provider_id=provider_id, model_id=model_id, role="technical_lead",
                request_digest=hashlib.sha256(
                    f"postgresql-recovery-{label}".encode()
                ).hexdigest(),
                daily_limit=20, token_daily_limit=1000,
                max_tokens_per_request=100, now=now,
            )
            if dispatch:
                coordinator.mark_dispatch_intent(attempt_id)
            return task_id, provider_id, model_id, attempt_id

        task_id, provider_id, model_id, prepared_id = prepare("prepared", False)
        first = coordinator.recover_pre_dispatch_attempt(prepared_id)
        replay = coordinator.recover_pre_dispatch_attempt(prepared_id)
        self.assertEqual(first.state, "not_sent")
        self.assertEqual(replay.state, "not_sent")
        with self.connect() as connection:
            self.assertEqual(
                connection.execute(
                    "SELECT COUNT(*) FROM provider_token_reservations WHERE attempt_id=%s",
                    (prepared_id,),
                ).fetchone()[0],
                0,
            )
            self.assertEqual(
                connection.execute(
                    """SELECT event_type FROM provider_token_reservation_events
                       WHERE attempt_id=%s AND event_type IN ('not_sent','settled','unknown')""",
                    (prepared_id,),
                ).fetchall(),
                [("not_sent",)],
            )
            self.assertEqual(
                connection.execute(
                    """SELECT COUNT(*) FROM provider_daily_token_events
                       WHERE provider_id=%s AND model_id=%s AND utc_date=%s""",
                    (provider_id,model_id,now.date()),
                ).fetchone()[0],
                0,
            )
            self.assertEqual(
                connection.execute(
                    "SELECT status FROM queued_tasks WHERE task_id=%s",
                    (task_id,),
                ).fetchone()[0],
                "claimed",
            )

        ambiguous_task, ambiguous_provider, ambiguous_model, dispatched_id = prepare(
            "dispatched", True
        )
        with self.assertRaises(PostgreSQLProviderAttemptError):
            coordinator.recover_pre_dispatch_attempt(dispatched_id)
        with self.connect() as connection:
            self.assertEqual(
                connection.execute(
                    "SELECT state FROM provider_attempt_states WHERE attempt_id=%s",
                    (dispatched_id,),
                ).fetchone()[0],
                "dispatch_intent",
            )
            self.assertEqual(
                connection.execute(
                    "SELECT COUNT(*) FROM provider_token_reservations WHERE attempt_id=%s",
                    (dispatched_id,),
                ).fetchone()[0],
                1,
            )
            self.assertEqual(
                connection.execute(
                    """SELECT COUNT(*) FROM provider_token_reservation_events
                       WHERE attempt_id=%s AND event_type='dispatch_intent'""",
                    (dispatched_id,),
                ).fetchone()[0],
                1,
            )
            self.assertEqual(
                connection.execute(
                    """SELECT COUNT(*) FROM provider_daily_token_events
                       WHERE provider_id=%s AND model_id=%s AND utc_date=%s""",
                    (ambiguous_provider,ambiguous_model,now.date()),
                ).fetchone()[0],
                0,
            )
            self.assertEqual(
                connection.execute(
                    "SELECT status FROM queued_tasks WHERE task_id=%s",
                    (ambiguous_task,),
                ).fetchone()[0],
                "claimed",
            )

        # A second dispatch-intent call must not look like a fresh authorization
        # to invoke the provider again. The original network outcome is ambiguous.
        with self.assertRaisesRegex(
            PostgreSQLProviderAttemptError, "provider call must not be repeated"
        ):
            coordinator.mark_dispatch_intent(dispatched_id)
        with self.connect() as connection:
            self.assertEqual(
                connection.execute(
                    "SELECT state FROM provider_attempt_states WHERE attempt_id=%s",
                    (dispatched_id,),
                ).fetchone()[0],
                "dispatch_intent",
            )
            self.assertEqual(
                connection.execute(
                    """SELECT COUNT(*) FROM provider_token_reservation_events
                       WHERE attempt_id=%s AND event_type='dispatch_intent'""",
                    (dispatched_id,),
                ).fetchone()[0],
                1,
            )

    def test_postgresql_provider_attempt_records_usage_without_token_reservation(self):
        queue = PostgreSQLTaskQueue(self.connect)
        coordinator = PostgreSQLProviderAttemptCoordinator(self.connect)
        task_id = "pg-attempt-no-budget-" + uuid.uuid4().hex[:10]
        actual_now = datetime.now(timezone.utc)
        queue.enqueue(task_id, {
            "task": "Verify usage accounting without token reservations",
            "project": "Integration Demo",
            "allowed_paths": ["orchestrator/postgresql_provider_attempt_coordinator.py"],
        }, now=actual_now)
        claim = queue.claim_next_fenced(
            "pg-attempt-no-budget-worker", lease_seconds=180, now=actual_now,
        )
        provider_id = "integration-provider-no-budget-" + uuid.uuid4().hex[:8]
        model_id = "integration-model-no-budget-" + uuid.uuid4().hex[:8]
        attempt_id = "attempt-" + uuid.uuid4().hex[:12]
        coordinator.prepare_attempt(
            attempt_id=attempt_id, task_id=task_id,
            worker_id=claim.worker_id, lease_generation=claim.lease_generation,
            provider_id=provider_id,
            model_id=model_id, role="technical_lead",
            request_digest=hashlib.sha256(
                b"postgresql-attempt-without-token-reservation"
            ).hexdigest(),
            daily_limit=20, now=actual_now,
        )
        coordinator.mark_dispatch_intent(attempt_id)
        coordinator.finalize_attempt(
            attempt_id, "success", input_tokens=5, output_tokens=6,
            now=actual_now,
        )
        coordinator.finalize_attempt(
            attempt_id, "success", input_tokens=5, output_tokens=6,
            now=actual_now,
        )

        with self.connect() as connection:
            state = connection.execute(
                """SELECT state,input_tokens,output_tokens,usage_event_id
                   FROM provider_attempt_states WHERE attempt_id=%s""",
                (attempt_id,),
            ).fetchone()
            self.assertEqual(state[:3], ("success", 5, 6))
            self.assertIsInstance(state[3], int)
            usage = connection.execute(
                """SELECT provider_id,model_id,utc_date,input_tokens,output_tokens,metered
                   FROM provider_daily_token_events WHERE event_id=%s""",
                (state[3],),
            ).fetchone()
            self.assertEqual(
                usage,
                (provider_id,model_id,
                 actual_now.date(),5,6,True),
            )
            self.assertEqual(
                connection.execute(
                    """SELECT COUNT(*) FROM provider_daily_token_events
                       WHERE provider_id=%s AND model_id=%s AND utc_date=%s""",
                    (provider_id,model_id,actual_now.date()),
                ).fetchone()[0],
                1,
            )
            self.assertEqual(
                connection.execute(
                    "SELECT COUNT(*) FROM provider_token_reservations WHERE attempt_id=%s",
                    (attempt_id,),
                ).fetchone()[0],
                0,
            )

    def test_postgresql_provider_start_is_fenced_to_live_queue_generation(self):
        queue = PostgreSQLTaskQueue(self.connect)
        ledger = PostgreSQLProviderUsageLedger(self.connect)
        task_id = "pg-fenced-provider-start"
        actual_now = datetime.now(timezone.utc)
        queue.enqueue(task_id, {
            "task": "Check provider dispatch fencing",
            "project": "Integration Demo",
            "allowed_paths": ["orchestrator/providers.py"],
        }, now=actual_now)
        stale = queue.claim_next_fenced(
            "pg-dispatch-worker-a", lease_seconds=30, now=actual_now,
        )
        current = queue.claim_next_fenced(
            "pg-dispatch-worker-b", lease_seconds=60,
            now=actual_now + timedelta(seconds=31),
        )
        self.assertGreater(current.lease_generation, stale.lease_generation)

        with self.assertRaises(ProviderUsageLedgerError):
            ledger.begin_request_fenced(
                provider_id="offline-fenced", model_id="deterministic-v1",
                role="technical_lead", task_id=task_id, phase="planning",
                lease_claim=stale,
            )
        with self.connect() as connection:
            self.assertEqual(
                connection.execute(
                    "SELECT COUNT(*) FROM provider_request_events WHERE task_id=%s",
                    (task_id,),
                ).fetchone()[0],
                0,
            )

        attempt_id = ledger.begin_request_fenced(
            provider_id="offline-fenced", model_id="deterministic-v1",
            role="technical_lead", task_id=task_id, phase="planning",
            lease_claim=current,
        )
        ledger.finish_request(attempt_id, "provider_rejected")
        with self.connect() as connection:
            rows = connection.execute(
                """SELECT event_type FROM provider_request_events
                   WHERE attempt_id=%s ORDER BY event_id""",
                (attempt_id,),
            ).fetchall()
        self.assertEqual([row[0] for row in rows], ["started", "provider_rejected"])

    def test_postgresql_issue_intake_is_atomic_idempotent_and_conflict_safe(self):
        intake = PostgreSQLIssueIntake(self.connect)
        spec = TaskSpec(
            "Prepare a bounded implementation plan", "AI Developer",
            ("orchestrator/plan.py", "tests/test_plan.py"),
        )
        issue = IssueTask(
            4201, "AI task: plan feature",
            "https://github.com/example/ai-developer/issues/4201", spec,
        )
        batch = IssueBatch((issue,), ())
        first = intake.ingest(batch, "example/ai-developer", now=self.now)
        second = intake.ingest(batch, "example/ai-developer", now=self.now)

        self.assertEqual(first.added, (4201,))
        self.assertEqual(second.already_present, (4201,))
        task_id = intake._identity("example/ai-developer", 4201)
        with self.connect() as conn:
            queued = conn.execute(
                "SELECT spec_json,status FROM queued_tasks WHERE task_id=%s",
                (task_id,),
            ).fetchone()
            event_count = conn.execute(
                "SELECT COUNT(*) FROM queue_events WHERE task_id=%s AND event_type='enqueued'",
                (task_id,),
            ).fetchone()[0]
            ledger_count = conn.execute(
                "SELECT COUNT(*) FROM github_issue_intake WHERE repository=%s AND issue_number=%s",
                ("example/ai-developer", 4201),
            ).fetchone()[0]
        self.assertEqual(queued[1], "pending")
        self.assertEqual(event_count, 1)
        self.assertEqual(ledger_count, 1)

        changed = TaskSpec(
            "A different task body must not overwrite the accepted task",
            "AI Developer", ("orchestrator/plan.py",),
        )
        conflict = intake.ingest(
            IssueBatch((IssueTask(
                4201, issue.title, issue.html_url, changed,
            ),), ()),
            "example/ai-developer", now=self.now + timedelta(seconds=1),
        )
        self.assertEqual(conflict.conflicts[0].issue_number, 4201)
        other_repository_issue = IssueTask(
            4201, issue.title,
            "https://github.com/another-owner/another-repo/issues/4201",
            spec,
        )
        self.assertEqual(intake.ingest(
            IssueBatch((other_repository_issue,), ()), "another-owner/another-repo",
            now=self.now + timedelta(seconds=2),
        ).added, (4201,))
        self.assertNotEqual(
            task_id, intake._identity("another-owner/another-repo", 4201),
        )

    def test_issue_intake_reports_task_id_collision_from_another_source(self):
        intake = PostgreSQLIssueIntake(self.connect)
        repository = "example/ai-developer"
        issue_number = 4203
        task_id = intake._identity(repository, issue_number)
        existing_spec = TaskSpec(
            "Existing unrelated queue task", "AI Developer",
            ("orchestrator/existing.py",),
        )
        queue = PostgreSQLTaskQueue(self.connect)
        queue.enqueue(task_id, {
            "task": existing_spec.task,
            "project": existing_spec.project,
            "allowed_paths": list(existing_spec.allowed_paths),
        }, now=self.now)

        other_repository = "another-owner/another-repo"
        with self.connect() as conn:
            conn.execute(
                """INSERT INTO github_issue_intake(
                       repository,issue_number,content_sha256,task_id,
                       issue_title,issue_url,accepted_at
                   ) VALUES (%s,%s,%s,%s,%s,%s,%s)""",
                (
                    other_repository, 9901, "a" * 64, task_id,
                    "Existing source identity",
                    f"https://github.com/{other_repository}/issues/9901",
                    self.now,
                ),
            )

        attempted = IssueTask(
            issue_number, "AI task: colliding task ID",
            f"https://github.com/{repository}/issues/{issue_number}",
            TaskSpec(
                "A distinct incoming task", "AI Developer",
                ("orchestrator/incoming.py",),
            ),
        )
        report = intake.ingest(
            IssueBatch((attempted,), ()), repository,
            now=self.now + timedelta(seconds=1),
        )
        self.assertEqual(report.added, ())
        self.assertEqual(report.already_present, ())
        self.assertEqual(len(report.conflicts), 1)
        self.assertEqual(report.conflicts[0].issue_number, issue_number)
        with self.connect() as conn:
            self.assertEqual(conn.execute(
                "SELECT COUNT(*) FROM github_issue_intake WHERE repository=%s AND issue_number=%s",
                (repository, issue_number),
            ).fetchone()[0], 0)

    def test_postgresql_issue_intake_matches_shared_backend_contract(self):
        intake = PostgreSQLIssueIntake(self.connect)
        queue = PostgreSQLTaskQueue(self.connect)

        def ingest(batch, repository, now):
            return intake.ingest(batch, repository, now=now)

        assert_issue_intake_contract(
            self,
            ingest,
            queue,
            now=self.now,
        )

    def test_concurrent_postgresql_issue_ingestion_creates_one_queue_task(self):
        intake = PostgreSQLIssueIntake(self.connect)
        issue = IssueTask(
            4202, "AI task: concurrent intake",
            "https://github.com/example/ai-developer/issues/4202",
            TaskSpec(
                "Ingest the same issue concurrently", "AI Developer",
                ("orchestrator/intake.py",),
            ),
        )
        batch = IssueBatch((issue,), ())
        barrier = Barrier(2)

        def ingest(_):
            barrier.wait(timeout=10)
            return intake.ingest(batch, "example/ai-developer", now=self.now)

        with ThreadPoolExecutor(max_workers=2) as pool:
            reports = list(pool.map(ingest, range(2)))
        self.assertEqual(sum(len(report.added) for report in reports), 1)
        self.assertEqual(sum(len(report.already_present) for report in reports), 1)
        task_id = intake._identity("example/ai-developer", 4202)
        with self.connect() as conn:
            self.assertEqual(conn.execute(
                "SELECT COUNT(*) FROM queued_tasks WHERE task_id=%s",
                (task_id,),
            ).fetchone()[0], 1)
            self.assertEqual(conn.execute(
                "SELECT COUNT(*) FROM queue_events WHERE task_id=%s AND event_type='enqueued'",
                (task_id,),
            ).fetchone()[0], 1)

    def test_controller_resumes_a_claimed_task_with_postgresql_adapters(self):
        """Exercise the real controller through PostgreSQL queue, approval and fenced run stores."""
        task_id = "controller-pg-" + uuid.uuid4().hex[:12]
        spec = TaskSpec(
            "Create a bounded storage feature", "Controller Integration",
            ("src/storage.py",),
        )
        run = create_run(spec, task_id)
        queue = PostgreSQLTaskQueue(self.connect)
        approvals = PostgreSQLApprovalLedger(self.connect)
        store = PostgreSQLFencedRunStore(self.connect)

        class CoordinatorAdapter:
            provider_id = "offline"
            model_id = "controller-fixture"

            def generate(self, request):
                self.last_request = request
                return json.dumps({
                    "task_record": "Scope accepted",
                    "status_report": "Ready for planning",
                })

            def generate_with_context(self, request, execution):
                execution.raise_if_cancelled()
                return self.generate(request)

        queue.enqueue(task_id, {
            "task": spec.task,
            "project": spec.project,
            "allowed_paths": list(spec.allowed_paths),
        }, now=self.now)
        claim = queue.claim_next_fenced(
            "controller-integration-worker", lease_seconds=120, now=self.now,
        )
        self.assertIsNotNone(claim)
        store.save_if_claim_owned(run, claim, now=self.now)
        approvals.record_decision(
            task_id, ApprovalStage.INTAKE, "integration-reviewer",
            scope_fingerprint(spec), True, now=self.now,
        )
        adapter = CoordinatorAdapter()
        gateway = ProviderGateway(
            ProviderConfig(
                "offline", "controller-fixture", free_tier_only=False,
                max_requests_per_run=5, max_input_chars=20_000,
                max_output_chars=8_000, max_total_chars_per_run=60_000,
            ),
            adapter, usage_ledger=PostgreSQLDailyUsageLedger(self.connect),
            telemetry_ledger=PostgreSQLProviderUsageLedger(self.connect),
        )

        result = resume_claimed_task(
            task_id, "controller-integration-worker", gateway,
            queue, store, approval_ledger=approvals, lease_claim=claim,
            lease_seconds=120, now=self.now,
        )

        self.assertEqual(result.completed_roles, (Role.COORDINATOR.value,))
        self.assertEqual(len(result.run.artifacts), 2)
        persisted = store.load(task_id)
        self.assertIsNotNone(persisted)
        self.assertEqual(len(persisted.artifacts), 2)
        queued = queue.get(task_id)
        self.assertEqual(queued.status.value, "claimed")
        self.assertEqual(queued.worker_id, "controller-integration-worker")
        self.assertEqual(queued.lease_generation, claim.lease_generation)
        self.assertEqual(adapter.last_request.task_id, task_id)

    def test_controller_recovers_independent_review_without_replaying_saved_security_review(self):
        """A reclaimed worker skips durable review output and executes only the missing reviewer."""
        task_id = "controller-review-" + uuid.uuid4().hex[:12]
        spec = TaskSpec(
            "Recover a partially completed independent review", "Controller Recovery",
            ("src/review.py",),
        )
        run = create_run(spec, task_id)
        run = record_role_outputs(run, Role.COORDINATOR, {
            "task_record": "Review scope accepted",
            "status_report": "Intake completed",
        })
        run = advance_run(run, Phase.PLANNING)
        run = record_role_outputs(run, Role.TECHNICAL_LEAD, {
            "technical_plan": "Bounded implementation plan",
            "acceptance_criteria": "All required checks are reproducible",
        })
        run = advance_run(run, Phase.SPECIALIST_WORK, human_approval=True)
        run = record_role_outputs(run, Role.SPECIALIST_ENGINEER, {
            "implementation_proposal": "Implementation evidence is available",
            "changed_file_list": "src/review.py",
        })
        run = advance_run(run, Phase.QA, human_approval=True)
        run = record_role_outputs(run, Role.QA_ENGINEER, {
            "test_plan": "Run the focused regression suite",
            "test_evidence": "Focused regression suite passed",
        })
        run = advance_run(run, Phase.INDEPENDENT_REVIEW, qa_passed=True)
        run = record_role_outputs(run, Role.SECURITY_REVIEWER, {
            "security_findings": "No secrets or permission-boundary violations found",
        })

        queue = PostgreSQLTaskQueue(self.connect)
        approvals = PostgreSQLApprovalLedger(self.connect)
        store = PostgreSQLFencedRunStore(self.connect)
        queue.enqueue(task_id, {
            "task": spec.task,
            "project": spec.project,
            "allowed_paths": list(spec.allowed_paths),
        }, now=self.now)
        first_claim = queue.claim_next_fenced(
            "review-recovery-worker", lease_seconds=120, now=self.now,
        )
        self.assertIsNotNone(first_claim)
        store.save_if_claim_owned(run, first_claim, now=self.now)
        recovered_claim = queue.claim_next_fenced(
            "review-recovery-worker", lease_seconds=120,
            now=self.now + timedelta(seconds=121),
        )
        self.assertIsNotNone(recovered_claim)
        self.assertEqual(
            recovered_claim.lease_generation, first_claim.lease_generation + 1,
        )
        approvals.record_decision(
            task_id, ApprovalStage.INTAKE, "integration-reviewer",
            scope_fingerprint(spec), True, now=self.now + timedelta(seconds=121),
        )

        class IndependentReviewerAdapter:
            provider_id = "offline"
            model_id = "review-recovery-fixture"

            def __init__(self):
                self.calls = 0

            def generate(self, request):
                self.calls += 1
                return json.dumps({
                    "review_report": "The saved implementation and QA evidence are consistent",
                    "blockers": "None",
                })

            def generate_with_context(self, request, execution):
                execution.raise_if_cancelled()
                return self.generate(request)

        adapter = IndependentReviewerAdapter()
        gateway = ProviderGateway(
            ProviderConfig(
                "offline", "review-recovery-fixture", free_tier_only=False,
                max_requests_per_run=5, max_input_chars=20_000,
                max_output_chars=8_000, max_total_chars_per_run=60_000,
            ),
            adapter, usage_ledger=PostgreSQLDailyUsageLedger(self.connect),
            telemetry_ledger=PostgreSQLProviderUsageLedger(self.connect),
        )
        result = resume_claimed_task(
            task_id, "review-recovery-worker", gateway,
            queue, store, approval_ledger=approvals, lease_claim=recovered_claim,
            lease_seconds=120, now=self.now + timedelta(seconds=122),
        )

        self.assertEqual(result.run.workflow.phase, Phase.INDEPENDENT_REVIEW)
        self.assertEqual(result.completed_roles, (Role.INDEPENDENT_REVIEWER.value,))
        self.assertEqual(result.skipped_roles, (Role.SECURITY_REVIEWER.value,))
        self.assertEqual(adapter.calls, 1)
        persisted = store.load(task_id)
        self.assertIsNotNone(persisted)
        self.assertEqual(len(persisted.artifacts), 11)
        self.assertEqual(persisted.workflow.history, (
            Phase.INTAKE.value, Phase.PLANNING.value, Phase.SPECIALIST_WORK.value,
            Phase.QA.value, Phase.INDEPENDENT_REVIEW.value,
        ))
        self.assertEqual(
            next(item.content for item in persisted.artifacts
                 if item.kind == "security_findings"),
            "No secrets or permission-boundary violations found",
        )
        self.assertEqual(
            next(item.content for item in persisted.artifacts
                 if item.kind == "review_report"),
            "The saved implementation and QA evidence are consistent",
        )
        queued = queue.get(task_id)
        self.assertEqual(queued.status.value, "claimed")
        self.assertEqual(queued.lease_generation, recovered_claim.lease_generation)

    def test_controller_recovers_postgresql_workflow_from_persisted_planning_phase(self):
        """A reclaimed worker resumes the saved phase without replaying completed intake."""
        task_id = "controller-resume-" + uuid.uuid4().hex[:12]
        spec = TaskSpec(
            "Resume a partially completed workflow", "Controller Recovery",
            ("src/recovery.py",),
        )
        run = create_run(spec, task_id)
        run = record_role_outputs(run, Role.COORDINATOR, {
            "task_record": "Original intake scope",
            "status_report": "Intake completed before worker interruption",
        })
        run = advance_run(run, Phase.PLANNING)

        queue = PostgreSQLTaskQueue(self.connect)
        approvals = PostgreSQLApprovalLedger(self.connect)
        store = PostgreSQLFencedRunStore(self.connect)
        queue.enqueue(task_id, {
            "task": spec.task,
            "project": spec.project,
            "allowed_paths": list(spec.allowed_paths),
        }, now=self.now)
        first_claim = queue.claim_next_fenced(
            "planning-recovery-worker", lease_seconds=120, now=self.now,
        )
        self.assertIsNotNone(first_claim)
        store.save_if_claim_owned(run, first_claim, now=self.now)
        stale_claim = first_claim
        recovered_claim = queue.claim_next_fenced(
            "planning-recovery-worker", lease_seconds=120,
            now=self.now + timedelta(seconds=121),
        )
        self.assertIsNotNone(recovered_claim)
        self.assertEqual(
            recovered_claim.lease_generation, stale_claim.lease_generation + 1,
        )
        approvals.record_decision(
            task_id, ApprovalStage.INTAKE, "integration-reviewer",
            scope_fingerprint(spec), True, now=self.now + timedelta(seconds=121),
        )

        class TechnicalLeadAdapter:
            provider_id = "offline"
            model_id = "planning-recovery-fixture"

            def __init__(self):
                self.calls = 0

            def generate(self, request):
                self.calls += 1
                return json.dumps({
                    "technical_plan": "Resume from the durable planning checkpoint",
                    "acceptance_criteria": "Preserve intake and persist both planning outputs",
                })

            def generate_with_context(self, request, execution):
                execution.raise_if_cancelled()
                return self.generate(request)

        adapter = TechnicalLeadAdapter()
        gateway = ProviderGateway(
            ProviderConfig(
                "offline", "planning-recovery-fixture", free_tier_only=False,
                max_requests_per_run=5, max_input_chars=20_000,
                max_output_chars=8_000, max_total_chars_per_run=60_000,
            ),
            adapter, usage_ledger=PostgreSQLDailyUsageLedger(self.connect),
            telemetry_ledger=PostgreSQLProviderUsageLedger(self.connect),
        )

        result = resume_claimed_task(
            task_id, "planning-recovery-worker", gateway,
            queue, store, approval_ledger=approvals, lease_claim=recovered_claim,
            lease_seconds=120, now=self.now + timedelta(seconds=122),
        )

        self.assertEqual(result.run.workflow.phase, Phase.PLANNING)
        self.assertEqual(result.completed_roles, (Role.TECHNICAL_LEAD.value,))
        self.assertEqual(result.skipped_roles, ())
        self.assertEqual(adapter.calls, 1)
        self.assertEqual(len(result.run.artifacts), 4)
        persisted = store.load(task_id)
        self.assertEqual(persisted.workflow.history, (
            Phase.INTAKE.value, Phase.PLANNING.value,
        ))
        self.assertEqual(
            next(item.content for item in persisted.artifacts
                 if item.kind == "task_record"),
            "Original intake scope",
        )
        self.assertEqual(
            next(item.content for item in persisted.artifacts
                 if item.kind == "technical_plan"),
            "Resume from the durable planning checkpoint",
        )
        queued = queue.get(task_id)
        self.assertEqual(queued.status.value, "claimed")
        self.assertEqual(queued.lease_generation, recovered_claim.lease_generation)

    def test_controller_rejects_reclaimed_postgresql_claim_before_provider_call(self):
        """A stale same-worker generation cannot enter controller/provider execution."""
        task_id = "controller-stale-" + uuid.uuid4().hex[:12]
        spec = TaskSpec(
            "Do not execute stale work", "Controller Fencing",
            ("src/guard.py",),
        )
        queue = PostgreSQLTaskQueue(self.connect)
        approvals = PostgreSQLApprovalLedger(self.connect)
        store = PostgreSQLFencedRunStore(self.connect)
        run = create_run(spec, task_id)
        queue.enqueue(task_id, {
            "task": spec.task,
            "project": spec.project,
            "allowed_paths": list(spec.allowed_paths),
        }, now=self.now)
        stale_claim = queue.claim_next_fenced(
            "same-worker", lease_seconds=120, now=self.now,
        )
        self.assertIsNotNone(stale_claim)
        store.save_if_claim_owned(run, stale_claim, now=self.now)
        approvals.record_decision(
            task_id, ApprovalStage.INTAKE, "integration-reviewer",
            scope_fingerprint(spec), True, now=self.now,
        )
        current_claim = queue.claim_next_fenced(
            "same-worker", lease_seconds=120,
            now=self.now + timedelta(seconds=121),
        )
        self.assertIsNotNone(current_claim)
        self.assertEqual(current_claim.lease_generation, stale_claim.lease_generation + 1)

        class NeverCallAdapter:
            provider_id = "offline"
            model_id = "stale-claim-guard"

            def __init__(self):
                self.calls = 0

            def generate(self, request):
                self.calls += 1
                raise AssertionError("Provider must not be called for a stale claim.")

        adapter = NeverCallAdapter()
        gateway = ProviderGateway(
            ProviderConfig(
                "offline", "stale-claim-guard", free_tier_only=False,
                max_requests_per_run=2, max_input_chars=20_000,
                max_output_chars=8_000, max_total_chars_per_run=60_000,
            ),
            adapter,
        )
        with self.assertRaises(ControllerError):
            resume_claimed_task(
                task_id, "same-worker", gateway, queue, store,
                approval_ledger=approvals, lease_claim=stale_claim,
                lease_seconds=120, now=self.now + timedelta(seconds=122),
            )
        self.assertEqual(adapter.calls, 0)
        self.assertEqual(store.load(task_id), run)
        latest = queue.get(task_id)
        self.assertEqual(latest.lease_generation, current_claim.lease_generation)
        self.assertEqual(latest.worker_id, "same-worker")

    def test_all_migrations_create_all_persistence_domains(self):
        with self.connect() as conn:
            rows = conn.execute(
                """SELECT table_name FROM information_schema.tables
                   WHERE table_schema=%s""",
                (self.schema,),
            ).fetchall()
            ledger = conn.execute(
                "SELECT version,migration_name,checksum_sha256 FROM schema_migrations ORDER BY version"
            ).fetchall()
        tables = {row[0] for row in rows}
        self.assertEqual([row[0] for row in ledger], [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18])
        self.assertTrue(all(len(row[2].strip()) == 64 for row in ledger))
        self.assertTrue({
            "schema_migrations", "queued_tasks", "queue_events",
            "task_runs", "artifacts", "approval_events",
            "provider_daily_usage", "provider_token_budget_guard",
            "provider_daily_token_events", "provider_token_reservations",
            "provider_request_events", "provider_request_reconciliations",
            "provider_usage_events", "free_tier_verifications", "github_issue_intake", "agent_handoff_events",
        }.issubset(tables))

    def test_migration_runner_upgrades_every_valid_applied_prefix(self):
        migration_files = sorted(self.migration_dir.glob("*.sql"))
        expected_names = [path.stem for path in migration_files]
        self.assertEqual(len(migration_files), 18)

        for prefix_length in range(1, len(migration_files)):
            with self.subTest(applied_prefix=prefix_length):
                schema = "fp_upgrade_" + uuid.uuid4().hex

                self.admin.execute(
                    sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(schema))
                )
                self.admin.commit()

                def connect_isolated():
                    connection = psycopg.connect(DSN)
                    connection.execute(
                        sql.SQL("SET search_path TO {}").format(sql.Identifier(schema))
                    )
                    connection.commit()
                    return connection

                try:
                    with tempfile.TemporaryDirectory() as directory:
                        prefix_dir = Path(directory)
                        for migration in migration_files[:prefix_length]:
                            shutil.copyfile(migration, prefix_dir / migration.name)
                        prefix_runner = PostgreSQLMigrationRunner(
                            connect_isolated, prefix_dir,
                        )
                        prefix_applied = prefix_runner.apply_all()

                    self.assertEqual(
                        tuple(record.version for record in prefix_applied),
                        tuple(range(1, prefix_length + 1)),
                    )
                    upgrade_runner = PostgreSQLMigrationRunner(
                        connect_isolated, self.migration_dir,
                    )
                    upgraded = upgrade_runner.apply_all()
                    self.assertEqual(
                        tuple(record.version for record in upgraded),
                        tuple(range(prefix_length + 1, len(migration_files) + 1)),
                    )

                    with connect_isolated() as connection:
                        rows = connection.execute(
                            """SELECT version,migration_name,checksum_sha256
                               FROM schema_migrations ORDER BY version"""
                        ).fetchall()
                        self.assertEqual(
                            [row[0] for row in rows],
                            list(range(1, len(migration_files) + 1)),
                        )
                        self.assertEqual(
                            [row[1] for row in rows], expected_names,
                        )
                        self.assertTrue(
                            all(len(row[2].strip()) == 64 for row in rows)
                        )
                        exact_metering_constraint = connection.execute(
                            """SELECT EXISTS (
                                   SELECT 1 FROM information_schema.check_constraints
                                   WHERE constraint_schema=%s
                                     AND constraint_name=
                                         'provider_daily_token_metering_shape_chk'
                               )""",
                            (schema,),
                        ).fetchone()[0]
                        self.assertTrue(exact_metering_constraint)
                finally:
                    self.admin.execute(
                        sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(schema))
                    )
                    self.admin.commit()

    def test_exact_token_migration_rejects_legacy_invalid_rows_without_partial_upgrade(self):
        schema = "fp_bad_metered_legacy_" + uuid.uuid4().hex
        self.admin.execute(
            sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(schema))
        )
        self.admin.commit()

        def connect_isolated():
            connection = psycopg.connect(DSN)
            connection.execute(
                sql.SQL("SET search_path TO {}").format(sql.Identifier(schema))
            )
            connection.commit()
            return connection

        source_dir = Path(__file__).resolve().parents[1] / "migrations" / "postgresql"
        try:
            # Build the exact historical schema before migration 0005.
            with tempfile.TemporaryDirectory() as directory:
                prefix_dir = Path(directory)
                for migration_name in (
                    "0001_core_persistence.sql",
                    "0002_approval_quota_provider_ledgers.sql",
                    "0003_github_issue_intake.sql",
                    "0004_immutable_schema_migration_ledger.sql",
                ):
                    shutil.copyfile(
                        source_dir / migration_name,
                        prefix_dir / migration_name,
                    )
                applied = PostgreSQLMigrationRunner(
                    connect_isolated, prefix_dir,
                ).apply_all()
            self.assertEqual(
                tuple(record.version for record in applied), (1, 2, 3, 4),
            )

            # The original migration-0002 CHECK accepts UNKNOWN when metered
            # is true and one token column is NULL. Preserve this legacy row
            # while proving that migration 0005 refuses the unsafe upgrade.
            with connect_isolated() as connection:
                connection.execute(
                    """INSERT INTO provider_daily_token_events(
                           provider_id,model_id,utc_date,input_tokens,
                           output_tokens,metered,recorded_at
                       ) VALUES (%s,%s,CURRENT_DATE,NULL,7,true,now())""",
                    ("legacy-null-metered-input", "legacy-model"),
                )

            with self.assertRaises(MigrationError) as migration_failure:
                PostgreSQLMigrationRunner(
                    connect_isolated, self.migration_dir,
                ).apply_all()
            self.assertEqual(
                getattr(migration_failure.exception.__cause__, "sqlstate", None),
                "P0001",
                "Migration must fail in the explicit legacy-row preflight, not midway through constraint creation.",
            )

            with connect_isolated() as connection:
                ledger_versions = connection.execute(
                    "SELECT version FROM schema_migrations ORDER BY version"
                ).fetchall()
                legacy_row = connection.execute(
                    """SELECT input_tokens,output_tokens,metered
                       FROM provider_daily_token_events
                       WHERE provider_id=%s AND model_id=%s""",
                    ("legacy-null-metered-input", "legacy-model"),
                ).fetchone()
                exact_constraint = connection.execute(
                    """SELECT EXISTS (
                           SELECT 1 FROM information_schema.check_constraints
                           WHERE constraint_schema=%s
                             AND constraint_name=
                                 'provider_daily_token_metering_shape_chk'
                       )""",
                    (schema,),
                ).fetchone()[0]

            self.assertEqual(ledger_versions, [(1,), (2,), (3,), (4,)])
            self.assertEqual(legacy_row, (None, 7, True))
            self.assertFalse(exact_constraint)
        finally:
            self.admin.execute(
                sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(schema))
            )
            self.admin.commit()

    def test_reservation_lifecycle_migration_rejects_orphaned_active_rows(self):
        schema = "fp_bad_reservation_" + uuid.uuid4().hex
        self.admin.execute(
            sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(schema))
        )
        self.admin.commit()

        def connect_isolated():
            connection = psycopg.connect(DSN)
            connection.execute(
                sql.SQL("SET search_path TO {}").format(sql.Identifier(schema))
            )
            connection.commit()
            return connection

        source_dir = Path(__file__).resolve().parents[1] / "migrations" / "postgresql"
        try:
            with tempfile.TemporaryDirectory() as directory:
                prefix_dir = Path(directory)
                for migration_path in sorted(source_dir.glob("*.sql"))[:6]:
                    shutil.copyfile(
                        migration_path,
                        prefix_dir / migration_path.name,
                    )
                applied = PostgreSQLMigrationRunner(
                    connect_isolated, prefix_dir,
                ).apply_all()
            self.assertEqual(
                tuple(record.version for record in applied),
                (1, 2, 3, 4, 5, 6),
            )

            with connect_isolated() as connection:
                connection.execute(
                    """INSERT INTO provider_token_reservations(
                           reservation_id,provider_id,model_id,utc_date,
                           reserved_tokens,created_at
                       ) VALUES (%s,%s,%s,%s,%s,%s)""",
                    (
                        "orphan-reservation", "legacy-provider", "legacy-model",
                        self.now.date(), 25, self.now,
                    ),
                )

            with self.assertRaises(MigrationError) as migration_failure:
                PostgreSQLMigrationRunner(
                    connect_isolated, self.migration_dir,
                ).apply_all()
            self.assertEqual(
                getattr(migration_failure.exception.__cause__, "sqlstate", None),
                "P0001",
                "Migration 0007 must fail in its explicit lifecycle preflight.",
            )

            with connect_isolated() as connection:
                versions = connection.execute(
                    "SELECT version FROM schema_migrations ORDER BY version"
                ).fetchall()
                reservation_count = connection.execute(
                    "SELECT COUNT(*) FROM provider_token_reservations"
                ).fetchone()[0]
                lifecycle_triggers = connection.execute(
                    """SELECT COUNT(*) FROM pg_trigger
                       WHERE tgrelid = 'provider_token_reservations'::regclass
                         AND tgname IN (
                             'provider_token_reservations_no_update',
                             'provider_token_reservations_delete_requires_terminal_event',
                             'provider_token_reservations_no_truncate'
                         )"""
                ).fetchone()[0]
            self.assertEqual([row[0] for row in versions], [1, 2, 3, 4, 5, 6])
            self.assertEqual(reservation_count, 1)
            self.assertEqual(lifecycle_triggers, 0)
        finally:
            self.admin.execute(
                sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(schema))
            )
            self.admin.commit()

    def test_reservation_usage_migration_rejects_active_rows_without_start_evidence(self):
        schema = "fp_bad_usage_link_" + uuid.uuid4().hex
        self.admin.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(schema)))
        self.admin.commit()

        def connect_isolated():
            connection = psycopg.connect(DSN)
            connection.execute(
                sql.SQL("SET search_path TO {}").format(sql.Identifier(schema))
            )
            connection.commit()
            return connection

        source_dir = Path(__file__).resolve().parents[1] / "migrations" / "postgresql"
        try:
            with tempfile.TemporaryDirectory() as directory:
                prefix_dir = Path(directory)
                for migration_path in sorted(source_dir.glob("*.sql"))[:7]:
                    shutil.copyfile(migration_path, prefix_dir / migration_path.name)
                applied = PostgreSQLMigrationRunner(connect_isolated, prefix_dir).apply_all()
            self.assertEqual(
                tuple(record.version for record in applied),
                (1, 2, 3, 4, 5, 6, 7),
            )

            with connect_isolated() as connection:
                connection.execute(
                    """INSERT INTO provider_token_reservations(
                           reservation_id,provider_id,model_id,utc_date,
                           reserved_tokens,created_at
                       ) VALUES (%s,%s,%s,%s,%s,%s)""",
                    ("legacy-unlinked-reservation", "legacy-provider",
                     "legacy-model", self.now.date(), 25, self.now),
                )

            with self.assertRaises(MigrationError) as migration_failure:
                PostgreSQLMigrationRunner(connect_isolated, self.migration_dir).apply_all()
            self.assertEqual(
                getattr(migration_failure.exception.__cause__, "sqlstate", None),
                "P0001",
            )
            with connect_isolated() as connection:
                versions = connection.execute(
                    "SELECT version FROM schema_migrations ORDER BY version"
                ).fetchall()
                reservation_count = connection.execute(
                    "SELECT COUNT(*) FROM provider_token_reservations"
                ).fetchone()[0]
                columns = {
                    row[0] for row in connection.execute(
                        """SELECT column_name FROM information_schema.columns
                           WHERE table_schema=current_schema()
                             AND table_name='provider_token_reservation_events'"""
                    ).fetchall()
                }
                trigger_count = connection.execute(
                    """SELECT COUNT(*) FROM pg_trigger
                       WHERE tgrelid = 'provider_token_reservations'::regclass
                         AND tgname = 'provider_token_reservations_require_start_event'"""
                ).fetchone()[0]
            self.assertEqual([row[0] for row in versions], [1, 2, 3, 4, 5, 6, 7])
            self.assertEqual(reservation_count, 1)
            self.assertNotIn("usage_event_id", columns)
            self.assertEqual(trigger_count, 0)
        finally:
            self.admin.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(schema)))
            self.admin.commit()

    def test_concurrent_migration_runners_apply_each_version_once(self):
        schema = "fp_mig_race_" + uuid.uuid4().hex
        with psycopg.connect(DSN) as admin:
            admin.execute(
                sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(schema))
            )

        def connect_isolated():
            connection = psycopg.connect(DSN)
            connection.execute(
                sql.SQL("SET search_path TO {}").format(sql.Identifier(schema))
            )
            connection.commit()
            return connection

        migration_dir = Path(__file__).resolve().parents[1] / "migrations" / "postgresql"
        runner = PostgreSQLMigrationRunner(connect_isolated, migration_dir)
        barrier = Barrier(2)

        def apply():
            barrier.wait(timeout=10)
            return runner.apply_all()

        try:
            with ThreadPoolExecutor(max_workers=2) as pool:
                results = list(pool.map(lambda _: apply(), range(2)))
            applied_versions = sorted(
                record.version for batch in results for record in batch
            )
            self.assertEqual(applied_versions, [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18])
            with connect_isolated() as connection:
                rows = connection.execute(
                    "SELECT version FROM schema_migrations ORDER BY version"
                ).fetchall()
            self.assertEqual([row[0] for row in rows], [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18])
        finally:
            with psycopg.connect(DSN) as admin:
                admin.execute(
                    sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(schema))
                )

    @unittest.skipUnless(
        POSTGRES_VERSION,
        "TEST_POSTGRES_VERSION is set by the PostgreSQL CI matrix for pg_dump/pg_restore rehearsal.",
    )
    def test_database_backup_restore_rehearsal_preserves_schema_and_data(self):
        """Dump a disposable migrated database and restore it into a second database."""
        suffix = uuid.uuid4().hex[:12]
        source_db = f"fp_backup_src_{suffix}"
        restored_db = f"fp_backup_dst_{suffix}"
        schema = "fp_backup_probe"
        archive = f"/tmp/{source_db}.dump"
        source_dsn = make_conninfo(DSN, dbname=source_db)
        restored_dsn = make_conninfo(DSN, dbname=restored_db)

        # GitHub Actions exposes the service container to the runner's Docker daemon.
        lookup = subprocess.run(
            ["docker", "ps", "--filter", f"ancestor=postgres:{POSTGRES_VERSION}", "--format", "{{.ID}}"],
            check=True, capture_output=True, text=True, timeout=15,
        )
        containers = [line.strip() for line in lookup.stdout.splitlines() if line.strip()]
        self.assertEqual(len(containers), 1, "Expected exactly one PostgreSQL service container.")
        container_id = containers[0]

        with psycopg.connect(DSN, autocommit=True) as admin:
            admin.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(source_db)))
            admin.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(restored_db)))

        def connect_source():
            connection = psycopg.connect(source_dsn)
            connection.execute(
                sql.SQL("SET search_path TO {}").format(sql.Identifier(schema))
            )
            connection.commit()
            return connection

        try:
            with psycopg.connect(source_dsn) as connection:
                connection.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(schema)))
            migration_dir = Path(__file__).resolve().parents[1] / "migrations" / "postgresql"
            applied = PostgreSQLMigrationRunner(connect_source, migration_dir).apply_all()
            self.assertEqual(tuple(item.version for item in applied), (1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18))

            with connect_source() as connection:
                connection.execute(
                    """INSERT INTO queued_tasks(
                           task_id,spec_json,status,created_at,updated_at,attempts,lease_generation
                       ) VALUES (%s,%s,%s,now(),now(),%s,%s)""",
                    ("backup-restore-task", '{"task":"backup probe"}', "completed", 1, 1),
                )
                connection.execute(
                    """INSERT INTO queue_events(
                           task_id,event_type,actor_id,occurred_at,previous_status,
                           new_status,attempt,lease_generation
                       ) VALUES (%s,%s,%s,now(),%s,%s,%s,%s)""",
                    ("backup-restore-task", "completed", "backup-test", "claimed", "completed", 1, 1),
                )
                connection.execute(
                    """INSERT INTO provider_daily_usage(provider_id,utc_date,requests)
                       VALUES (%s,current_date,%s)""",
                    ("backup-provider", 1),
                )
                connection.execute(
                    """INSERT INTO provider_daily_token_events(
                           provider_id,model_id,utc_date,input_tokens,output_tokens,metered,recorded_at
                       ) VALUES (%s,%s,current_date,%s,%s,%s,now())""",
                    ("backup-provider", "backup-model", 7, 5, True),
                )
                connection.execute(
                    """INSERT INTO provider_token_budget_guard(provider_id,model_id)
                       VALUES (%s,%s)""",
                    ("backup-provider", "backup-model"),
                )
                connection.execute(
                    """INSERT INTO provider_token_budget_limits(
                           provider_id,model_id,daily_limit,configured_at
                       ) VALUES (%s,%s,%s,now())""",
                    ("backup-provider", "backup-model", 1000),
                )
                connection.execute(
                    """INSERT INTO provider_token_reservations(
                           reservation_id,provider_id,model_id,utc_date,reserved_tokens,created_at
                       ) VALUES (%s,%s,%s,current_date,%s,now())""",
                    ("backup-reservation", "backup-provider", "backup-model", 20),
                )
                connection.execute(
                    """INSERT INTO provider_token_reservation_events(
                           reservation_id,provider_id,model_id,utc_date,event_type,token_count,recorded_at
                       ) VALUES (%s,%s,%s,current_date,%s,%s,now())""",
                    ("backup-reservation", "backup-provider", "backup-model", "reserved", 20),
                )
                connection.execute(
                    """INSERT INTO provider_request_events(
                           attempt_id,occurred_at,provider_id,model_id,role,task_id,phase,event_type
                       ) VALUES (%s,now(),%s,%s,%s,%s,%s,%s),(%s,now(),%s,%s,%s,%s,%s,%s)""",
                    (
                        "backup-attempt", "backup-provider", "backup-model", "reviewer",
                        "backup-restore-task", "final_acceptance", "started",
                        "backup-attempt", "backup-provider", "backup-model", "reviewer",
                        "backup-restore-task", "final_acceptance", "response_received",
                    ),
                )
                connection.execute(
                    """INSERT INTO provider_request_reconciliations(
                           attempt_id,reconciled_at,actor_id,resolution,evidence_ref
                       ) VALUES (%s,now(),%s,%s,%s)""",
                    ("backup-reconciled-attempt", "backup-operator", "indeterminate", "backup-ticket"),
                )
                connection.execute(
                    """INSERT INTO provider_usage_events(
                           occurred_at,provider_id,model_id,role,input_chars,output_chars,
                           outcome,input_tokens,output_tokens
                       ) VALUES (now(),%s,%s,%s,%s,%s,%s,%s,%s)""",
                    ("backup-provider", "backup-model", "reviewer", 120, 80, "success", 7, 5),
                )
                connection.execute(
                    """INSERT INTO free_tier_verifications(
                           provider_id,model_id,status,verified_at,recheck_after,source_name,source_url
                       ) VALUES (%s,%s,%s,now(),now()+interval '1 day',%s,%s)""",
                    ("backup-provider", "backup-model", "free", "backup test", "https://provider.example/pricing"),
                )
                connection.execute(
                    """INSERT INTO task_runs(task_id,spec_json,workflow_json,assignments_json)
                       VALUES (%s,%s,%s,%s)""",
                    ("backup-restore-task", '{"task":"backup probe"}', '{"phase":"complete"}', '{"lead":"test"}'),
                )
                connection.execute(
                    """INSERT INTO artifacts(artifact_id,task_id,role,kind,content,phase)
                       VALUES (%s,%s,%s,%s,%s,%s)""",
                    ("backup-restore-artifact", "backup-restore-task", "reviewer", "report", "durable evidence", "complete"),
                )
                connection.execute(
                    """INSERT INTO approval_events(task_id,stage,actor_id,scope_digest,approved,decided_at)
                       VALUES (%s,%s,%s,%s,%s,now())""",
                    ("backup-restore-task", "final_acceptance", "backup-test", "a" * 64, True),
                )

            subprocess.run(
                ["docker", "exec", container_id, "pg_dump", "-U", "postgres", "-d", source_db,
                 "-Fc", "-f", archive],
                check=True, capture_output=True, text=True, timeout=60,
            )
            subprocess.run(
                ["docker", "exec", container_id, "pg_restore", "-U", "postgres", "-d", restored_db,
                 "--exit-on-error", archive],
                check=True, capture_output=True, text=True, timeout=60,
            )

            with psycopg.connect(restored_dsn) as restored:
                ledger = restored.execute(
                    sql.SQL("SELECT version,migration_name,checksum_sha256 FROM {}.schema_migrations ORDER BY version").format(sql.Identifier(schema))
                ).fetchall()
                run = restored.execute(
                    sql.SQL("SELECT spec_json,workflow_json,assignments_json FROM {}.task_runs WHERE task_id=%s").format(sql.Identifier(schema)),
                    ("backup-restore-task",),
                ).fetchone()
                artifact = restored.execute(
                    sql.SQL("SELECT content FROM {}.artifacts WHERE artifact_id=%s").format(sql.Identifier(schema)),
                    ("backup-restore-artifact",),
                ).fetchone()
                approvals = restored.execute(
                    sql.SQL("SELECT COUNT(*) FROM {}.approval_events WHERE task_id=%s").format(sql.Identifier(schema)),
                    ("backup-restore-task",),
                ).fetchone()[0]
                expected_table_rows = {
                    "schema_migrations": 18,
                    "agent_handoff_events": 0,
                    "queued_tasks": 1,
                    "queue_events": 1,
                    "task_runs": 1,
                    "artifacts": 1,
                    "approval_events": 1,
                    "provider_daily_usage": 1,
                    "provider_daily_token_events": 1,
                    "provider_token_budget_guard": 1,
                    "provider_token_budget_limits": 1,
                    "provider_token_reservations": 1,
                    "provider_token_reservation_events": 1,
                    "provider_request_events": 2,
                    "provider_request_reconciliations": 1,
                    "provider_usage_events": 1,
                    "free_tier_verifications": 1,
                    "github_issue_intake": 0,
                }
                restored_table_rows = {}
                for table_name in expected_table_rows:
                    count = restored.execute(
                        sql.SQL("SELECT COUNT(*) FROM {}.{}").format(
                            sql.Identifier(schema), sql.Identifier(table_name),
                        )
                    ).fetchone()[0]
                    restored_table_rows[table_name] = count
            self.assertEqual(restored_table_rows, expected_table_rows)
            self.assertEqual([row[0] for row in ledger], [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18])
            self.assertTrue(all(len(row[2].strip()) == 64 for row in ledger))
            self.assertEqual(run, ('{"task":"backup probe"}', '{"phase":"complete"}', '{"lead":"test"}'))
            self.assertEqual(artifact, ("durable evidence",))
            self.assertEqual(approvals, 1)
        finally:
            with psycopg.connect(DSN, autocommit=True) as admin:
                admin.execute(
                    "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname IN (%s,%s) AND pid <> pg_backend_pid()",
                    (source_db, restored_db),
                )
                admin.execute(sql.SQL("DROP DATABASE IF EXISTS {}").format(sql.Identifier(source_db)))
                admin.execute(sql.SQL("DROP DATABASE IF EXISTS {}").format(sql.Identifier(restored_db)))
            subprocess.run(
                ["docker", "exec", container_id, "rm", "-f", archive],
                check=False, capture_output=True, text=True, timeout=15,
            )

    def test_schema_migration_ledger_rejects_update_delete_and_truncate(self):
        for statement in (
            "UPDATE schema_migrations SET checksum_sha256=checksum_sha256 WHERE version=1",
            "DELETE FROM schema_migrations WHERE version=1",
            "TRUNCATE schema_migrations",
        ):
            with self.subTest(statement=statement):
                with self.assertRaises(psycopg.Error):
                    with self.connect() as conn:
                        conn.execute(statement)

    def test_append_only_ledgers_reject_truncate(self):
        protected_tables = (
            "queue_events",
            "artifacts",
            "approval_events",
            "provider_daily_token_events",
            "provider_token_budget_limits",
            "provider_token_reservation_events",
            "provider_request_events",
            "provider_request_reconciliations",
            "provider_usage_events",
            "free_tier_verifications",
            "github_issue_intake",
        )
        for table_name in protected_tables:
            with self.subTest(table=table_name):
                with self.assertRaises(psycopg.Error):
                    with self.connect() as conn:
                        conn.execute(f"TRUNCATE TABLE {table_name}")

    def test_migration_runner_is_idempotent_and_rejects_checksum_drift(self):
        self.assertEqual(self.migration_runner.apply_all(), ())
        with self.connect() as conn:
            original = conn.execute(
                "SELECT checksum_sha256 FROM schema_migrations WHERE version=1"
            ).fetchone()[0].strip()
            conn.execute(
                "ALTER TABLE schema_migrations DISABLE TRIGGER schema_migrations_no_update_or_delete"
            )
            conn.execute(
                "UPDATE schema_migrations SET checksum_sha256=%s WHERE version=1",
                ("f" * 64,),
            )
            conn.commit()
        try:
            with self.assertRaises(MigrationError):
                self.migration_runner.apply_all()
        finally:
            with self.connect() as conn:
                conn.execute(
                    "UPDATE schema_migrations SET checksum_sha256=%s WHERE version=1",
                    (original,),
                )
                conn.execute(
                    "ALTER TABLE schema_migrations ENABLE TRIGGER schema_migrations_no_update_or_delete"
                )
                conn.commit()

    def test_migration_runner_rejects_a_gap_in_the_applied_ledger(self):
        with self.connect() as conn:
            original = conn.execute(
                "SELECT migration_name,checksum_sha256 FROM schema_migrations WHERE version=1"
            ).fetchone()
            conn.execute(
                "ALTER TABLE schema_migrations DISABLE TRIGGER schema_migrations_no_update_or_delete"
            )
            conn.execute("DELETE FROM schema_migrations WHERE version=1")
            conn.commit()
        try:
            with self.assertRaises(MigrationError):
                self.migration_runner.apply_all()
        finally:
            with self.connect() as conn:
                conn.execute(
                    """INSERT INTO schema_migrations(version,migration_name,checksum_sha256)
                       VALUES (1,%s,%s)""",
                    (original[0], original[1].strip()),
                )
                conn.execute(
                    "ALTER TABLE schema_migrations ENABLE TRIGGER schema_migrations_no_update_or_delete"
                )
                conn.commit()

    def test_failed_migration_rolls_back_schema_and_ledger_atomically(self):
        source_dir = Path(__file__).resolve().parents[1] / "migrations" / "postgresql"
        with tempfile.TemporaryDirectory() as temporary:
            target = Path(temporary)
            shutil.copyfile(source_dir / "0001_core_persistence.sql", target / "0001_core_persistence.sql")
            shutil.copyfile(
                source_dir / "0002_approval_quota_provider_ledgers.sql",
                target / "0002_approval_quota_provider_ledgers.sql",
            )
            (target / "0003_failure_probe.sql").write_text(
                "BEGIN;\nCREATE TABLE migration_failure_probe(id integer);\n"
                "THIS IS NOT VALID SQL;\nCOMMIT;\n",
                encoding="utf-8",
            )
            # Run this probe in its own empty schema so versions 1 and 2
            # can commit before version 3 deliberately fails.
            failure_schema = "fp_failure_" + uuid.uuid4().hex
            self.admin.execute(
                sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(failure_schema))
            )
            self.admin.commit()

            def connect_failure():
                conn = psycopg.connect(DSN)
                conn.execute(
                    sql.SQL("SET search_path TO {}").format(
                        sql.Identifier(failure_schema)
                    )
                )
                conn.commit()
                return conn

            try:
                runner = PostgreSQLMigrationRunner(connect_failure, target)
                with self.assertRaises(MigrationError):
                    runner.apply_all()
                with connect_failure() as conn:
                    table = conn.execute(
                        """SELECT 1 FROM information_schema.tables
                           WHERE table_schema=%s AND table_name='migration_failure_probe'""",
                        (failure_schema,),
                    ).fetchone()
                    ledger = conn.execute(
                        "SELECT 1 FROM schema_migrations WHERE version=3"
                    ).fetchone()
                self.assertIsNone(table)
                self.assertIsNone(ledger)
            finally:
                self.admin.execute(
                    sql.SQL("DROP SCHEMA {} CASCADE").format(
                        sql.Identifier(failure_schema)
                    )
                )
                self.admin.commit()

    def test_skip_locked_claims_a_different_task_while_oldest_row_is_locked(self):
        queue = PostgreSQLTaskQueue(self.connect)
        task = {
            "task": "Implement integration fixture",
            "project": "PostgreSQL Integration",
            "allowed_paths": ["src/fixture.py"],
        }
        queue.enqueue("a-task", task, now=self.now)
        queue.enqueue("b-task", task, now=self.now)

        locker = self.connect()
        locker.execute("BEGIN")
        locker.execute(
            "SELECT task_id FROM queued_tasks WHERE task_id=%s FOR UPDATE",
            ("a-task",),
        ).fetchone()
        claim = queue.claim_next_fenced(
            "worker-b", lease_seconds=120, now=self.now,
        )
        self.assertIsNotNone(claim)
        self.assertEqual(claim.task_id, "b-task")
        queue.complete_claim(claim, now=self.now + timedelta(seconds=1))
        locker.rollback()
        locker.close()

    def test_reclaim_cannot_overtake_a_fenced_writer_holding_the_queue_row(self):
        queue = PostgreSQLTaskQueue(self.connect)
        # Shared integration schema: make this the only eligible queue row.
        with self.connect() as conn:
            conn.execute(
                """UPDATE queued_tasks
                   SET status='completed',worker_id=NULL,lease_until=NULL,
                       next_attempt_at=NULL
                   WHERE status IN ('pending','claimed')"""
            )
            conn.commit()
        run = make_run("writer-reclaim-race")
        task = {
            "task": run.spec.task,
            "project": run.spec.project,
            "allowed_paths": list(run.spec.allowed_paths),
        }
        queue.enqueue(run.task_id, task, now=self.now)
        claim = queue.claim_next_fenced(
            "writer-worker", lease_seconds=300, now=self.now,
        )
        self.assertIsNotNone(claim)

        # Pause the real persistence transaction immediately after it locks
        # the authoritative queue row. A simulated later-time reclaimer must
        # skip that row rather than supersede the writer's generation.
        row_locked = Event()
        release_writer = Event()

        class BlockingCursor:
            def __init__(self, inner):
                self.inner = inner

            def execute(self, statement, params=()):
                result = self.inner.execute(statement, params)
                normalized = " ".join(statement.lower().split())
                if normalized.startswith(
                    "select status,worker_id,lease_until,lease_generation"
                ) and "for update" in normalized:
                    row_locked.set()
                    if not release_writer.wait(timeout=15):
                        raise AssertionError("Timed out waiting to release fenced writer.")
                return result

            def __getattr__(self, name):
                return getattr(self.inner, name)

        class BlockingConnection:
            def __init__(self, inner):
                self.inner = inner

            def cursor(self):
                return BlockingCursor(self.inner.cursor())

            def __getattr__(self, name):
                return getattr(self.inner, name)

        def blocking_connect():
            return BlockingConnection(self.connect())

        store = PostgreSQLFencedRunStore(blocking_connect)
        outcomes = []

        def persist():
            try:
                store.save_if_claim_owned(run, claim, now=self.now)
                outcomes.append("saved")
            except Exception as exc:
                outcomes.append(exc)

        writer = ThreadPoolExecutor(max_workers=1)
        future = writer.submit(persist)
        try:
            self.assertTrue(
                row_locked.wait(timeout=10),
                "Writer did not acquire the queue-row lock.",
            )
            skipped = queue.claim_next_fenced(
                "reclaimer-worker", lease_seconds=300,
                now=self.now + timedelta(seconds=400),
            )
            self.assertIsNone(skipped)
        finally:
            release_writer.set()
        try:
            future.result(timeout=15)
        finally:
            writer.shutdown(wait=True)

        self.assertEqual(outcomes, ["saved"])
        self.assertEqual(store.load(run.task_id), run)

        # Once the writer commits and releases its row lock, the expired
        # generation can be reclaimed and receives a strictly higher fence.
        reclaimed = queue.claim_next_fenced(
            "reclaimer-worker", lease_seconds=300,
            now=self.now + timedelta(seconds=400),
        )
        self.assertIsNotNone(reclaimed)
        self.assertGreater(reclaimed.lease_generation, claim.lease_generation)
        with self.assertRaises(RunStoreError):
            store.save_if_claim_owned(
                run, claim, now=self.now + timedelta(seconds=401),
            )
        self.assertEqual(store.load(run.task_id), run)

    def test_two_workers_racing_for_one_task_produce_exactly_one_claim(self):
        queue = PostgreSQLTaskQueue(self.connect)
        # The integration class shares a schema across tests. Retire any
        # eligible leftovers so both workers can only compete for this task.
        with self.connect() as conn:
            conn.execute(
                """UPDATE queued_tasks
                   SET status='completed',worker_id=NULL,lease_until=NULL,
                       next_attempt_at=NULL
                   WHERE status IN ('pending','claimed')"""
            )
            conn.commit()
        task_id = "concurrent-single-claim"
        task = {
            "task": "Race two workers for one task",
            "project": "PostgreSQL Integration",
            "allowed_paths": ["src/race.py"],
        }
        queue.enqueue(task_id, task, now=self.now)

        def claim(worker_id):
            return queue.claim_next_fenced(
                worker_id, lease_seconds=300, now=self.now,
            )

        with ThreadPoolExecutor(max_workers=2) as pool:
            futures = [
                pool.submit(claim, "race-worker-a"),
                pool.submit(claim, "race-worker-b"),
            ]
            claims = [future.result(timeout=15) for future in futures]

        winners = [item for item in claims if item is not None]
        self.assertEqual(len(winners), 1)
        winner = winners[0]
        self.assertEqual(winner.task_id, task_id)
        row = queue.get(task_id)
        self.assertEqual(row.status.value, "claimed")
        self.assertEqual(row.worker_id, winner.worker_id)
        self.assertEqual(row.lease_generation, winner.lease_generation)
        events = queue.events_for(task_id)
        self.assertEqual(
            [event.event_type for event in events],
            ["enqueued", "claimed"],
        )

    def test_fenced_run_save_rejects_reclaimed_generation_then_accepts_current(self):
        queue = PostgreSQLTaskQueue(self.connect)
        store = PostgreSQLFencedRunStore(self.connect)
        run = make_run()
        task = {
            "task": run.spec.task,
            "project": run.spec.project,
            "allowed_paths": list(run.spec.allowed_paths),
        }
        queue.enqueue(run.task_id, task, now=self.now)
        stale = queue.claim_next_fenced(
            "same-worker", lease_seconds=30, now=self.now,
        )
        with self.connect() as conn:
            conn.execute(
                "UPDATE queued_tasks SET lease_until=%s WHERE task_id=%s",
                (self.now - timedelta(seconds=1), run.task_id),
            )
            conn.commit()
        current = queue.claim_next_fenced(
            "same-worker", lease_seconds=300, now=self.now + timedelta(seconds=2),
        )
        self.assertGreater(current.lease_generation, stale.lease_generation)
        with self.assertRaises(RunStoreError):
            store.save_if_claim_owned(
                run, stale, now=self.now + timedelta(seconds=3),
            )
        store.save_if_claim_owned(
            run, current, now=self.now + timedelta(seconds=3),
        )
        self.assertEqual(store.load(run.task_id), run)
        self.assertIsNone(store.load("missing-postgresql-run"))
        with self.connect() as conn:
            row = conn.execute(
                "SELECT COUNT(*) FROM artifacts WHERE task_id=%s",
                (run.task_id,),
            ).fetchone()
        self.assertEqual(row[0], len(run.artifacts))

    def test_load_reads_run_and_artifacts_from_one_repeatable_read_snapshot(self):
        queue = PostgreSQLTaskQueue(self.connect)
        store = PostgreSQLFencedRunStore(self.connect)
        run = make_run("snapshot-consistency")
        task = {
            "task": run.spec.task,
            "project": run.spec.project,
            "allowed_paths": list(run.spec.allowed_paths),
        }
        queue.enqueue(run.task_id, task, now=self.now)
        claim = queue.claim_next_fenced(
            "snapshot-worker", lease_seconds=300, now=self.now,
        )
        store.save_if_claim_owned(run, claim, now=self.now)

        artifact_inserted = Event()
        artifact_select_reached = Event()

        class PausingCursor:
            def __init__(self, inner):
                self.inner = inner

            def execute(self, statement, params=()):
                if statement.lstrip().upper().startswith(
                    "SELECT ARTIFACT_ID,TASK_ID,ROLE,KIND,CONTENT,PHASE"
                ):
                    artifact_select_reached.set()
                    if not artifact_inserted.wait(timeout=15):
                        raise AssertionError("Concurrent artifact writer did not finish.")
                return self.inner.execute(statement, params)

            def __getattr__(self, name):
                return getattr(self.inner, name)

        class PausingConnection:
            def __init__(self, inner):
                self.inner = inner

            def cursor(self):
                return PausingCursor(self.inner.cursor())

            def __getattr__(self, name):
                return getattr(self.inner, name)

        def paused_connect():
            return PausingConnection(self.connect())

        def concurrent_writer():
            if not artifact_select_reached.wait(timeout=15):
                raise AssertionError("Reader did not reach its artifact query.")
            try:
                advanced = advance_run(
                    run, Phase.SPECIALIST_WORK, human_approval=True,
                )
                workflow = advanced.workflow
                workflow_json = json.dumps({
                    "phase": workflow.phase.value,
                    "human_plan_approved": workflow.human_plan_approved,
                    "human_implementation_approved": workflow.human_implementation_approved,
                    "qa_passed": workflow.qa_passed,
                    "independent_review_passed": workflow.independent_review_passed,
                    "human_final_accepted": workflow.human_final_accepted,
                    "history": list(workflow.history),
                }, sort_keys=True, separators=(",", ":"))
                with self.connect() as conn:
                    conn.execute(
                        "UPDATE task_runs SET workflow_json=%s WHERE task_id=%s",
                        (workflow_json, run.task_id),
                    )
                    conn.execute(
                        """INSERT INTO artifacts(
                               artifact_id,task_id,role,kind,content,phase
                           ) VALUES(%s,%s,%s,%s,%s,%s)""",
                        (
                            f"{run.task_id}:specialist_engineer:implementation_proposal",
                            run.task_id, "specialist_engineer", "implementation_proposal",
                            "Concurrent implementation proposal",
                            Phase.SPECIALIST_WORK.value,
                        ),
                    )
                    conn.commit()
            finally:
                artifact_inserted.set()

        with ThreadPoolExecutor(max_workers=2) as pool:
            writer = pool.submit(concurrent_writer)
            reader = pool.submit(
                PostgreSQLFencedRunStore(paused_connect).load, run.task_id,
            )
            loaded = reader.result(timeout=25)
            writer.result(timeout=25)

        self.assertEqual(loaded, run)
        with self.connect() as conn:
            row = conn.execute(
                "SELECT workflow_json FROM task_runs WHERE task_id=%s",
                (run.task_id,),
            ).fetchone()
        self.assertIn(Phase.SPECIALIST_WORK.value, json.loads(row[0])["history"])

    def test_separate_process_stale_worker_cannot_persist_after_lease_reclaim(self):
        queue = PostgreSQLTaskQueue(self.connect)
        task_id = "process-fenced-save"
        run = make_run(task_id)
        task = {
            "task": run.spec.task,
            "project": run.spec.project,
            "allowed_paths": list(run.spec.allowed_paths),
        }
        queue.enqueue(task_id, task, now=self.now)
        stale = queue.claim_next_fenced(
            "old-process-worker", lease_seconds=30, now=self.now,
        )
        with self.connect() as conn:
            conn.execute(
                "UPDATE queued_tasks SET lease_until=%s WHERE task_id=%s",
                (self.now - timedelta(seconds=1), task_id),
            )
            conn.commit()
        current = queue.claim_next_fenced(
            "new-process-worker", lease_seconds=300,
            now=self.now + timedelta(seconds=2),
        )
        self.assertGreater(current.lease_generation, stale.lease_generation)

        def save_in_process(claim, at):
            values = (
                claim.task_id, claim.worker_id, claim.lease_generation,
                claim.lease_until,
            )
            with ProcessPoolExecutor(
                max_workers=1, mp_context=multiprocessing.get_context("spawn")
            ) as pool:
                return pool.submit(
                    _save_run_in_process, DSN, self.schema, task_id,
                    values, at.isoformat(),
                ).result(timeout=30)

        stale_result = save_in_process(stale, self.now + timedelta(seconds=3))
        self.assertEqual(stale_result, "rejected")
        with self.connect() as conn:
            self.assertEqual(conn.execute(
                "SELECT COUNT(*) FROM task_runs WHERE task_id=%s", (task_id,),
            ).fetchone()[0], 0)
            self.assertEqual(conn.execute(
                "SELECT COUNT(*) FROM artifacts WHERE task_id=%s", (task_id,),
            ).fetchone()[0], 0)
            owner = conn.execute(
                "SELECT worker_id,lease_generation FROM queued_tasks WHERE task_id=%s",
                (task_id,),
            ).fetchone()
        self.assertEqual(owner, ("new-process-worker", current.lease_generation))

        current_result = save_in_process(current, self.now + timedelta(seconds=4))
        self.assertEqual(current_result, "saved")
        with self.connect() as conn:
            self.assertEqual(conn.execute(
                "SELECT COUNT(*) FROM task_runs WHERE task_id=%s", (task_id,),
            ).fetchone()[0], 1)
            self.assertEqual(conn.execute(
                "SELECT COUNT(*) FROM artifacts WHERE task_id=%s", (task_id,),
            ).fetchone()[0], len(run.artifacts))

    def test_concurrent_duplicate_persistence_is_serialized_and_idempotent(self):
        queue = PostgreSQLTaskQueue(self.connect)
        store = PostgreSQLFencedRunStore(self.connect)
        # Keep the shared integration schema deterministic: this test must
        # claim only its own task, not a pending fixture left by another test.
        with self.connect() as conn:
            conn.execute(
                """UPDATE queued_tasks
                   SET status='completed',worker_id=NULL,lease_until=NULL,
                       next_attempt_at=NULL
                   WHERE status IN ('pending','claimed')"""
            )
            conn.commit()

        task_id = "concurrent-idempotent-save"
        run = make_run(task_id)
        queue.enqueue(task_id, {
            "task": run.spec.task,
            "project": run.spec.project,
            "allowed_paths": list(run.spec.allowed_paths),
        }, now=self.now)
        claim = queue.claim_next_fenced(
            "duplicate-writer", lease_seconds=300, now=self.now,
        )
        self.assertIsNotNone(claim)
        barrier = Barrier(2)

        def persist_same_snapshot(_):
            barrier.wait(timeout=10)
            store.save_if_claim_owned(
                run, claim, now=self.now + timedelta(seconds=1),
            )
            return "saved"

        with ThreadPoolExecutor(max_workers=2) as pool:
            outcomes = list(pool.map(persist_same_snapshot, range(2)))

        self.assertEqual(outcomes, ["saved", "saved"])
        self.assertEqual(store.load(task_id), run)
        with self.connect() as conn:
            run_count = conn.execute(
                "SELECT COUNT(*) FROM task_runs WHERE task_id=%s", (task_id,),
            ).fetchone()[0]
            artifact_count = conn.execute(
                "SELECT COUNT(*) FROM artifacts WHERE task_id=%s", (task_id,),
            ).fetchone()[0]
            duplicate_groups = conn.execute(
                """SELECT role,kind,COUNT(*) FROM artifacts
                   WHERE task_id=%s GROUP BY role,kind HAVING COUNT(*) > 1""",
                (task_id,),
            ).fetchall()
        self.assertEqual(run_count, 1)
        self.assertEqual(artifact_count, len(run.artifacts))
        self.assertEqual(duplicate_groups, [])

    def test_existing_run_update_and_artifact_append_roll_back_together(self):
        queue = PostgreSQLTaskQueue(self.connect)
        store = PostgreSQLFencedRunStore(self.connect)
        task_id = "atomic-existing-run-rollback"
        original = make_run(task_id)
        task = {
            "task": original.spec.task,
            "project": original.spec.project,
            "allowed_paths": list(original.spec.allowed_paths),
        }
        queue.enqueue(task_id, task, now=self.now)
        claim = queue.claim_next_fenced(
            "atomic-update-worker", lease_seconds=300, now=self.now,
        )
        store.save_if_claim_owned(original, claim, now=self.now + timedelta(seconds=1))

        evolved = advance_run(
            original, Phase.SPECIALIST_WORK, human_approval=True,
        )
        evolved = record_role_outputs(evolved, Role.SPECIALIST_ENGINEER, {
            "implementation_proposal": "Implement the durable storage change.",
            "changed_file_list": "orchestrator/storage.py",
        })
        with self.connect() as conn:
            conn.execute(
                """CREATE FUNCTION reject_existing_run_artifact_insert()
                   RETURNS trigger LANGUAGE plpgsql AS $trigger$
                   BEGIN
                       RAISE EXCEPTION 'injected append failure after workflow update';
                   END
                   $trigger$"""
            )
            conn.execute(
                """CREATE TRIGGER reject_existing_run_artifact_insert
                   BEFORE INSERT ON artifacts FOR EACH ROW
                   EXECUTE FUNCTION reject_existing_run_artifact_insert()"""
            )
            conn.commit()
        try:
            with self.assertRaises(RunStoreError):
                store.save_if_claim_owned(
                    evolved, claim, now=self.now + timedelta(seconds=2),
                )
        finally:
            with self.connect() as conn:
                conn.execute(
                    "DROP TRIGGER IF EXISTS reject_existing_run_artifact_insert ON artifacts"
                )
                conn.execute("DROP FUNCTION IF EXISTS reject_existing_run_artifact_insert()")
                conn.commit()

        self.assertEqual(store.load(task_id), original)
        with self.connect() as conn:
            workflow_json = conn.execute(
                "SELECT workflow_json FROM task_runs WHERE task_id=%s", (task_id,),
            ).fetchone()[0]
            artifact_count = conn.execute(
                "SELECT COUNT(*) FROM artifacts WHERE task_id=%s", (task_id,),
            ).fetchone()[0]
        self.assertEqual(json.loads(workflow_json)["phase"], Phase.PLANNING.value)
        self.assertEqual(artifact_count, len(original.artifacts))
        self.assertEqual(queue.get(task_id).status.value, "claimed")

    def test_queue_event_history_is_complete_and_append_only(self):
        queue = PostgreSQLTaskQueue(self.connect)
        task_id = "append-only-queue-history"
        task = {
            "task": "Verify queue event history",
            "project": "PostgreSQL Integration",
            "allowed_paths": ["tests/test_queue_history.py"],
        }
        queue.enqueue(task_id, task, now=self.now)
        claim = queue.claim_next_fenced(
            "history-worker", lease_seconds=300, now=self.now + timedelta(seconds=1),
        )
        renewed = queue.renew_claim(
            claim, lease_seconds=300, now=self.now + timedelta(seconds=2),
        )
        queue.complete_claim(renewed, now=self.now + timedelta(seconds=3))

        events = queue.events_for(task_id)
        self.assertEqual(
            [event.event_type for event in events],
            ["enqueued", "claimed", "lease_renewed", "completed"],
        )
        self.assertEqual(
            [(event.previous_status, event.new_status) for event in events],
            [(None, "pending"), ("pending", "claimed"),
             ("claimed", "claimed"), ("claimed", "completed")],
        )
        self.assertEqual(
            [event.lease_generation for event in events],
            [0, claim.lease_generation, claim.lease_generation, claim.lease_generation],
        )
        self.assertEqual(
            [event.attempt for event in events],
            [0, 1, 1, 1],
        )
        with self.assertRaises(Exception):
            with self.connect() as conn:
                conn.execute(
                    "UPDATE queue_events SET reason='tampered' WHERE task_id=%s",
                    (task_id,),
                )
                conn.commit()
        with self.assertRaises(Exception):
            with self.connect() as conn:
                conn.execute(
                    "DELETE FROM queue_events WHERE task_id=%s", (task_id,),
                )
                conn.commit()
        self.assertEqual(queue.events_for(task_id), events)

    def test_blocked_claim_records_terminal_reason_and_generation(self):
        queue = PostgreSQLTaskQueue(self.connect)
        task_id = "blocked-queue-history"
        task = {
            "task": "Verify blocked queue event",
            "project": "PostgreSQL Integration",
            "allowed_paths": ["tests/test_blocked_queue.py"],
        }
        queue.enqueue(task_id, task, now=self.now)
        claim = queue.claim_next_fenced(
            "blocked-worker", lease_seconds=300, now=self.now + timedelta(seconds=1),
        )
        blocked = queue.block_claim(
            claim, reason="Human approval required",
            now=self.now + timedelta(seconds=2),
        )

        self.assertEqual(blocked.status.value, "blocked")
        self.assertIsNone(blocked.worker_id)
        self.assertIsNone(blocked.lease_until)
        events = queue.events_for(task_id)
        self.assertEqual(
            [event.event_type for event in events],
            ["enqueued", "claimed", "blocked"],
        )
        terminal = events[-1]
        self.assertEqual(
            (terminal.previous_status, terminal.new_status),
            ("claimed", "blocked"),
        )
        self.assertEqual(terminal.reason, "Human approval required")
        self.assertEqual(terminal.actor_id, claim.worker_id)
        self.assertEqual(terminal.lease_generation, claim.lease_generation)
        self.assertEqual(terminal.attempt, 1)
        with self.assertRaises(QueueError):
            queue.complete_claim(claim, now=self.now + timedelta(seconds=3))

    def test_retry_schedule_is_fenced_audited_and_not_claimable_early(self):
        queue = PostgreSQLTaskQueue(self.connect)
        task_id = "postgres-retry-schedule"
        task = {"task": "Verify retry scheduling", "project": "PostgreSQL Integration", "allowed_paths": ["tests/test_retry.py"]}
        queue.enqueue(task_id, task, now=self.now)
        claim = queue.claim_next_fenced("retry-worker", lease_seconds=300, now=self.now)
        decision = queue.schedule_retry(claim, failure_class="transient_provider", now=self.now + timedelta(seconds=1))
        self.assertEqual(decision.action, "retry_recommended")
        pending = queue.get(task_id)
        self.assertEqual(pending.status.value, "pending")
        self.assertEqual(pending.worker_id, None)
        self.assertEqual(pending.lease_generation, claim.lease_generation)
        self.assertEqual(pending.next_attempt_at, decision.next_attempt_at)
        self.assertIsNone(queue.claim_next_fenced("early-worker", now=self.now + timedelta(seconds=2)))
        events = queue.events_for(task_id)
        self.assertEqual([event.event_type for event in events], ["enqueued", "claimed", "retry_scheduled"])
        self.assertEqual((events[-1].previous_status, events[-1].new_status), ("claimed", "pending"))
        self.assertEqual(events[-1].lease_generation, claim.lease_generation)
        self.assertIn("transient_provider", events[-1].reason)
        with self.assertRaises(QueueError):
            queue.complete_claim(claim, now=self.now + timedelta(seconds=3))

    def test_provider_retry_requires_confirmed_rate_limit_rejection(self):
        from orchestrator.providers import ProviderFailure
        queue = PostgreSQLTaskQueue(self.connect)
        task_id = "postgres-provider-retry-safety"
        task = {"task": "Verify provider retry safety", "project": "PostgreSQL Integration", "allowed_paths": ["tests/test_provider_retry.py"]}
        queue.enqueue(task_id, task, now=self.now)
        claim = queue.claim_next_fenced("provider-retry-worker", lease_seconds=300, now=self.now)
        ambiguous = ProviderFailure("connection lost", failure_class="transient_provider", request_outcome="ambiguous")
        decision = queue.schedule_provider_failure(claim, ambiguous, now=self.now + timedelta(seconds=1))
        self.assertEqual(decision.action, "manual_review")
        self.assertEqual(queue.get(task_id).status.value, "blocked")
        events = queue.events_for(task_id)
        self.assertEqual(events[-1].event_type, "blocked")
        self.assertIn("retry_policy:unknown", events[-1].reason)

    def test_blocked_task_can_be_requeued_with_audited_actor(self):
        queue = PostgreSQLTaskQueue(self.connect)
        task_id = "postgres-explicit-requeue"
        task = {"task": "Verify explicit requeue", "project": "PostgreSQL Integration", "allowed_paths": ["tests/test_requeue.py"]}
        queue.enqueue(task_id, task, now=self.now)
        claim = queue.claim_next_fenced("requeue-worker", lease_seconds=300, now=self.now)
        queue.block_claim(claim, reason="Needs human review", now=self.now + timedelta(seconds=1))
        pending = queue.requeue(task_id, "human-operator", reason="Review completed", now=self.now + timedelta(seconds=2))
        self.assertEqual(pending.status.value, "pending")
        self.assertEqual(pending.lease_generation, claim.lease_generation)
        events = queue.events_for(task_id)
        self.assertEqual([event.event_type for event in events], ["enqueued", "claimed", "blocked", "requeued"])
        self.assertEqual(events[-1].actor_id, "human-operator")
        self.assertEqual(events[-1].reason, "Review completed")
        self.assertEqual((events[-1].previous_status, events[-1].new_status), ("blocked", "pending"))
    def test_artifact_insert_failure_rolls_back_run_and_all_artifacts(self):
        queue = PostgreSQLTaskQueue(self.connect)
        store = PostgreSQLFencedRunStore(self.connect)
        task_id = "atomic-run-rollback"
        run = make_run(task_id)
        task = {
            "task": run.spec.task,
            "project": run.spec.project,
            "allowed_paths": list(run.spec.allowed_paths),
        }
        queue.enqueue(task_id, task, now=self.now)
        claim = queue.claim_next_fenced(
            "atomic-worker", lease_seconds=300, now=self.now,
        )
        with self.connect() as conn:
            conn.execute(
                """CREATE FUNCTION reject_test_artifact_insert()
                   RETURNS trigger LANGUAGE plpgsql AS $$
                   BEGIN
                       RAISE EXCEPTION 'injected artifact persistence failure';
                   END
                   $$"""
            )
            conn.execute(
                """CREATE TRIGGER reject_test_artifact_insert
                   BEFORE INSERT ON artifacts FOR EACH ROW
                   EXECUTE FUNCTION reject_test_artifact_insert()"""
            )
            conn.commit()
        try:
            with self.assertRaises(RunStoreError):
                store.save_if_claim_owned(
                    run, claim, now=self.now + timedelta(seconds=1),
                )
        finally:
            with self.connect() as conn:
                conn.execute("DROP TRIGGER IF EXISTS reject_test_artifact_insert ON artifacts")
                conn.execute("DROP FUNCTION IF EXISTS reject_test_artifact_insert()")
                conn.commit()
        with self.connect() as conn:
            run_count = conn.execute(
                "SELECT COUNT(*) FROM task_runs WHERE task_id=%s", (task_id,),
            ).fetchone()[0]
            artifact_count = conn.execute(
                "SELECT COUNT(*) FROM artifacts WHERE task_id=%s", (task_id,),
            ).fetchone()[0]
            queue_row = conn.execute(
                "SELECT status,worker_id,lease_generation FROM queued_tasks WHERE task_id=%s",
                (task_id,),
            ).fetchone()
        self.assertEqual(run_count, 0)
        self.assertEqual(artifact_count, 0)
        self.assertEqual(
            queue_row, ("claimed", claim.worker_id, claim.lease_generation),
        )

    def test_migration_process_crash_rolls_back_ddl_and_allows_retry(self):
        """A dead migration process must roll back DDL and its ledger row."""
        context = multiprocessing.get_context("spawn")
        ready = context.Event()
        crash_schema = "fp_migration_crash_" + uuid.uuid4().hex
        self.admin.execute(
            sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(crash_schema))
        )
        self.admin.commit()

        def connect_crash():
            conn = psycopg.connect(DSN)
            conn.execute(
                sql.SQL("SET search_path TO {}").format(
                    sql.Identifier(crash_schema)
                )
            )
            conn.commit()
            return conn

        source_dir = Path(__file__).resolve().parents[1] / "migrations" / "postgresql"
        try:
            # Establish only the committed migration prefix. Version 3 must
            # genuinely be pending before the child simulates its transaction.
            with tempfile.TemporaryDirectory() as baseline_dir:
                baseline = Path(baseline_dir)
                shutil.copyfile(
                    source_dir / "0001_core_persistence.sql",
                    baseline / "0001_core_persistence.sql",
                )
                shutil.copyfile(
                    source_dir / "0002_approval_quota_provider_ledgers.sql",
                    baseline / "0002_approval_quota_provider_ledgers.sql",
                )
                applied = PostgreSQLMigrationRunner(connect_crash, baseline).apply_all()
            self.assertEqual(tuple(item.version for item in applied), (1, 2))

            process = context.Process(
                target=_create_migration_objects_then_crash,
                args=(DSN, crash_schema, ready),
            )
            process.start()
            try:
                self.assertTrue(
                    ready.wait(timeout=20),
                    "Child did not reach transactional DDL and ledger insertion.",
                )
                process.join(timeout=20)
                if process.is_alive():
                    process.terminate()
                    process.join(timeout=10)
                    self.fail("Migration crash simulation process did not terminate.")
                self.assertEqual(process.exitcode, 76)

                with connect_crash() as conn:
                    table = conn.execute(
                        """SELECT 1 FROM information_schema.tables
                           WHERE table_schema=%s AND table_name='migration_crash_probe'""",
                        (crash_schema,),
                    ).fetchone()
                    ledger = conn.execute(
                        "SELECT 1 FROM schema_migrations WHERE version=3"
                    ).fetchone()
                self.assertIsNone(table, "Uncommitted migration DDL survived process death.")
                self.assertIsNone(
                    ledger, "Uncommitted migration ledger row survived process death."
                )

                with tempfile.TemporaryDirectory() as retry_dir:
                    target = Path(retry_dir)
                    for migration_name in (
                        "0001_core_persistence.sql",
                        "0002_approval_quota_provider_ledgers.sql",
                    ):
                        shutil.copyfile(
                            source_dir / migration_name, target / migration_name,
                        )
                    (target / "0003_crash_retry_probe.sql").write_text(
                        """BEGIN;
CREATE TABLE migration_crash_probe(id INTEGER PRIMARY KEY);
INSERT INTO migration_crash_probe(id) VALUES (1);
COMMIT;
""",
                        encoding="utf-8",
                    )
                    applied = PostgreSQLMigrationRunner(connect_crash, target).apply_all()
                self.assertEqual(tuple(item.version for item in applied), (3,))
                with connect_crash() as conn:
                    self.assertEqual(
                        conn.execute("SELECT id FROM migration_crash_probe").fetchall(),
                        [(1,)],
                    )
                    self.assertEqual(
                        conn.execute(
                            "SELECT version FROM schema_migrations ORDER BY version"
                        ).fetchall(),
                        [(1,), (2,), (3,)],
                    )
            finally:
                if process.is_alive():
                    process.terminate()
                    process.join(timeout=10)
        finally:
            self.admin.execute(
                sql.SQL("DROP SCHEMA {} CASCADE").format(
                    sql.Identifier(crash_schema)
                )
            )
            self.admin.commit()

    def test_database_connection_crash_rolls_back_uncommitted_transaction(self):
        """A dead worker connection must not leave a partially committed write."""
        marker = "crash-" + uuid.uuid4().hex
        with self.connect() as conn:
            conn.execute("CREATE TABLE crash_atomicity_probe (marker TEXT PRIMARY KEY)")
            conn.commit()

        ready = multiprocessing.get_context("spawn").Event()
        process = multiprocessing.get_context("spawn").Process(
            target=_insert_then_crash_before_commit,
            args=(DSN, self.schema, marker, ready),
        )
        try:
            process.start()
            self.assertTrue(ready.wait(timeout=20), "Child did not reach the uncommitted write.")
            process.join(timeout=20)
            if process.is_alive():
                process.terminate()
                process.join(timeout=10)
                self.fail("Crash simulation process did not terminate.")
            self.assertEqual(process.exitcode, 75)

            # The server detects the closed client socket and aborts its transaction.
            with self.connect() as conn:
                self.assertEqual(conn.execute(
                    "SELECT COUNT(*) FROM crash_atomicity_probe WHERE marker=%s",
                    (marker,),
                ).fetchone()[0], 0)
                conn.execute(
                    "INSERT INTO crash_atomicity_probe(marker) VALUES (%s)",
                    (marker + "-recovery",),
                )
                conn.commit()
                self.assertEqual(conn.execute(
                    "SELECT COUNT(*) FROM crash_atomicity_probe WHERE marker=%s",
                    (marker + "-recovery",),
                ).fetchone()[0], 1)
        finally:
            if process.is_alive():
                process.terminate()
                process.join(timeout=10)
            with self.connect() as conn:
                conn.execute("DROP TABLE IF EXISTS crash_atomicity_probe")
                conn.commit()

    def test_worker_crash_mid_artifact_persistence_rolls_back_and_recovers(self):
        """Killing a worker inside artifact INSERT must roll back the entire snapshot."""
        import time

        queue = PostgreSQLTaskQueue(self.connect)
        store = PostgreSQLFencedRunStore(self.connect)
        with self.connect() as conn:
            conn.execute(
                """UPDATE queued_tasks
                   SET status='completed',worker_id=NULL,lease_until=NULL,
                       next_attempt_at=NULL
                   WHERE status IN ('pending','claimed')"""
            )
            conn.commit()

        task_id = "crash-during-artifact-" + uuid.uuid4().hex
        run = make_run(task_id)
        queue.enqueue(task_id, {
            "task": run.spec.task,
            "project": run.spec.project,
            "allowed_paths": list(run.spec.allowed_paths),
        }, now=self.now)
        first = queue.claim_next_fenced(
            "artifact-crash-worker", lease_seconds=120, now=self.now,
        )
        self.assertIsNotNone(first)
        claim_values = (
            first.task_id, first.worker_id, first.lease_generation, first.lease_until,
        )

        suffix = uuid.uuid4().hex[:12]
        function_name = "pause_artifact_insert_" + suffix
        trigger_name = "pause_artifact_trigger_" + suffix
        application_name = "fp-artifact-crash-" + suffix
        with self.connect() as conn:
            conn.execute(
                sql.SQL(
                    "CREATE FUNCTION {}() RETURNS trigger LANGUAGE plpgsql AS {}"
                ).format(
                    sql.Identifier(function_name),
                    sql.Literal("BEGIN PERFORM pg_sleep(30); RETURN NEW; END"),
                )
            )
            conn.execute(
                sql.SQL(
                    "CREATE TRIGGER {} BEFORE INSERT ON artifacts FOR EACH ROW "
                    "EXECUTE FUNCTION {}()"
                ).format(sql.Identifier(trigger_name), sql.Identifier(function_name))
            )
            conn.commit()

        process = multiprocessing.get_context("spawn").Process(
            target=_save_run_during_artifact_insert_in_process,
            args=(
                DSN, self.schema, task_id, claim_values,
                (self.now + timedelta(seconds=1)).isoformat(), application_name,
            ),
        )
        try:
            process.start()
            deadline = time.monotonic() + 25
            entered_insert = False
            while time.monotonic() < deadline:
                with self.connect() as conn:
                    entered_insert = conn.execute(
                        """SELECT EXISTS (
                               SELECT 1 FROM pg_stat_activity
                               WHERE application_name=%s AND state='active'
                                 AND position('INSERT INTO ARTIFACTS' in upper(query)) > 0
                           )""",
                        (application_name,),
                    ).fetchone()[0]
                if entered_insert:
                    break
                if not process.is_alive():
                    break
                time.sleep(0.05)
            self.assertTrue(
                entered_insert,
                "Worker never reached the deliberately paused artifact INSERT.",
            )
            process.terminate()
            process.join(timeout=20)
            if process.is_alive():
                process.kill()
                process.join(timeout=10)
                self.fail("Worker did not terminate while artifact persistence was paused.")
            self.assertIsNotNone(process.exitcode)

            # Killing the client process closes its socket, but PostgreSQL may
            # not observe that disconnect until the deliberately sleeping
            # trigger returns. Terminate the exact named backend so its open
            # transaction is rolled back before touching the queue row again.
            with self.connect() as conn:
                backend_terminated = conn.execute(
                    """SELECT pg_terminate_backend(pid)
                       FROM pg_stat_activity
                       WHERE application_name=%s AND pid <> pg_backend_pid()""",
                    (application_name,),
                ).fetchone()
            self.assertIsNotNone(
                backend_terminated,
                "The artifact worker PostgreSQL backend disappeared before cleanup.",
            )
            self.assertTrue(
                backend_terminated[0],
                "PostgreSQL did not terminate the worker backend holding the transaction.",
            )
            deadline = time.monotonic() + 10
            while time.monotonic() < deadline:
                with self.connect() as conn:
                    backend_exists = conn.execute(
                        "SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE application_name=%s)",
                        (application_name,),
                    ).fetchone()[0]
                if not backend_exists:
                    break
                time.sleep(0.05)
            self.assertFalse(
                backend_exists,
                "The terminated worker backend still holds its transaction.",
            )

            # The run row and any earlier artifact inserts shared one transaction.
            with self.connect() as conn:
                self.assertEqual(conn.execute(
                    "SELECT COUNT(*) FROM task_runs WHERE task_id=%s", (task_id,),
                ).fetchone()[0], 0)
                self.assertEqual(conn.execute(
                    "SELECT COUNT(*) FROM artifacts WHERE task_id=%s", (task_id,),
                ).fetchone()[0], 0)
                conn.execute(
                    "UPDATE queued_tasks SET lease_until=%s WHERE task_id=%s",
                    (self.now - timedelta(seconds=1), task_id),
                )
                conn.commit()

            recovered = queue.claim_next_fenced(
                "artifact-recovery-worker", lease_seconds=300,
                now=self.now + timedelta(seconds=2),
            )
            self.assertIsNotNone(recovered)
            self.assertEqual(recovered.task_id, task_id)
            self.assertGreater(recovered.lease_generation, first.lease_generation)

            # A worker that died mid-transaction must remain fenced out after
            # another worker has reclaimed the task, even if it later retries.
            with self.assertRaises(RunStoreError):
                store.save_if_claim_owned(
                    run, first, now=self.now + timedelta(seconds=3),
                )
            with self.connect() as conn:
                self.assertEqual(conn.execute(
                    "SELECT COUNT(*) FROM task_runs WHERE task_id=%s", (task_id,),
                ).fetchone()[0], 0)
                self.assertEqual(conn.execute(
                    "SELECT COUNT(*) FROM artifacts WHERE task_id=%s", (task_id,),
                ).fetchone()[0], 0)

            store.save_if_claim_owned(
                run, recovered, now=self.now + timedelta(seconds=4),
            )
            completed = queue.complete_claim(
                recovered, now=self.now + timedelta(seconds=4),
            )
            self.assertEqual(completed.status.value, "completed")

            with self.connect() as conn:
                self.assertEqual(conn.execute(
                    "SELECT COUNT(*) FROM task_runs WHERE task_id=%s", (task_id,),
                ).fetchone()[0], 1)
                self.assertEqual(conn.execute(
                    "SELECT COUNT(*) FROM artifacts WHERE task_id=%s", (task_id,),
                ).fetchone()[0], len(run.artifacts))
            self.assertEqual(
                [event.event_type for event in queue.events_for(task_id)],
                ["enqueued", "claimed", "reclaimed", "completed"],
            )
        finally:
            if process.is_alive():
                process.terminate()
                process.join(timeout=10)
            with self.connect() as conn:
                conn.execute(
                    sql.SQL("DROP TRIGGER IF EXISTS {} ON artifacts").format(
                        sql.Identifier(trigger_name),
                    )
                )
                conn.execute(
                    sql.SQL("DROP FUNCTION IF EXISTS {}()").format(
                        sql.Identifier(function_name),
                    )
                )
                conn.commit()

    def test_worker_crash_after_durable_save_is_recoverable_without_duplicate_artifacts(self):
        queue = PostgreSQLTaskQueue(self.connect)
        # This test shares the class-level schema with earlier integration tests.
        # Retire their leftover eligible rows so the claim is deterministic and
        # cannot accidentally lease a different test's task.
        with self.connect() as conn:
            conn.execute(
                """UPDATE queued_tasks
                   SET status='completed',worker_id=NULL,lease_until=NULL,
                       next_attempt_at=NULL
                   WHERE status IN ('pending','claimed')"""
            )
            conn.commit()
        task_id = "crash-recovery-run"
        run = make_run(task_id)
        task = {
            "task": run.spec.task,
            "project": run.spec.project,
            "allowed_paths": list(run.spec.allowed_paths),
        }
        queue.enqueue(task_id, task, now=self.now)
        first = queue.claim_next_fenced(
            "crashed-worker", lease_seconds=120, now=self.now,
        )
        self.assertIsNotNone(first)
        self.assertEqual(first.task_id, task_id)
        claim_values = (
            first.task_id, first.worker_id, first.lease_generation,
            first.lease_until,
        )
        process = multiprocessing.get_context("spawn").Process(
            target=_save_run_then_crash_in_process,
            args=(DSN, self.schema, task_id, claim_values,
                  (self.now + timedelta(seconds=1)).isoformat()),
        )
        process.start()
        process.join(timeout=30)
        if process.is_alive():
            process.terminate()
            process.join(timeout=10)
            self.fail("Crash simulation process did not terminate within 30 seconds.")
        self.assertEqual(process.exitcode, 73)

        # The worker died after commit but before completing the queue item.
        # Expire the lease and let a fresh process generation recover it.
        with self.connect() as conn:
            persisted = conn.execute(
                "SELECT COUNT(*) FROM task_runs WHERE task_id=%s", (task_id,),
            ).fetchone()[0]
            artifact_count = conn.execute(
                "SELECT COUNT(*) FROM artifacts WHERE task_id=%s", (task_id,),
            ).fetchone()[0]
            conn.execute(
                "UPDATE queued_tasks SET lease_until=%s WHERE task_id=%s",
                (self.now - timedelta(seconds=1), task_id),
            )
            conn.commit()
        self.assertEqual(persisted, 1)
        self.assertEqual(artifact_count, len(run.artifacts))

        recovered = queue.claim_next_fenced(
            "recovery-worker", lease_seconds=300,
            now=self.now + timedelta(seconds=2),
        )
        self.assertGreater(recovered.lease_generation, first.lease_generation)

        # A process that wakes up after the crash must not write with its
        # pre-crash generation, even though its durable run already exists.
        stale_result = _save_run_in_process(
            DSN, self.schema, task_id,
            (first.task_id, first.worker_id, first.lease_generation, first.lease_until),
            (self.now + timedelta(seconds=3)).isoformat(),
        )
        self.assertEqual(stale_result, "rejected")
        with self.connect() as conn:
            self.assertEqual(conn.execute(
                "SELECT COUNT(*) FROM task_runs WHERE task_id=%s", (task_id,),
            ).fetchone()[0], 1)
            self.assertEqual(conn.execute(
                "SELECT COUNT(*) FROM artifacts WHERE task_id=%s", (task_id,),
            ).fetchone()[0], len(run.artifacts))

        result = _save_run_in_process(
            DSN, self.schema, task_id,
            (recovered.task_id, recovered.worker_id,
             recovered.lease_generation, recovered.lease_until),
            (self.now + timedelta(seconds=3)).isoformat(),
        )
        self.assertEqual(result, "saved")
        completed = queue.complete_claim(
            recovered, now=self.now + timedelta(seconds=4),
        )
        self.assertEqual(completed.status.value, "completed")

        with self.connect() as conn:
            self.assertEqual(conn.execute(
                "SELECT COUNT(*) FROM task_runs WHERE task_id=%s", (task_id,),
            ).fetchone()[0], 1)
            self.assertEqual(conn.execute(
                "SELECT COUNT(*) FROM artifacts WHERE task_id=%s", (task_id,),
            ).fetchone()[0], len(run.artifacts))
        events = queue.events_for(task_id)
        self.assertEqual(
            [event.event_type for event in events],
            ["enqueued", "claimed", "reclaimed", "completed"],
        )
        self.assertEqual(
            [event.lease_generation for event in events],
            [0, first.lease_generation, recovered.lease_generation,
             recovered.lease_generation],
        )

    def test_worker_crash_after_claim_releases_task_for_fenced_recovery(self):
        """A process dying after claim commit leaves no run and can be safely reclaimed."""
        from orchestrator.task_queue import LeaseClaim
        queue = PostgreSQLTaskQueue(self.connect)
        with self.connect() as conn:
            conn.execute(
                """UPDATE queued_tasks
                   SET status='completed',worker_id=NULL,lease_until=NULL,
                       next_attempt_at=NULL
                   WHERE status IN ('pending','claimed')"""
            )
            conn.commit()

        task_id = "crash-before-work-recovery"
        run = make_run(task_id)
        queue.enqueue(task_id, {
            "task": run.spec.task,
            "project": run.spec.project,
            "allowed_paths": list(run.spec.allowed_paths),
        }, now=self.now)

        context = multiprocessing.get_context("spawn")
        receive_conn, send_conn = context.Pipe(duplex=False)
        process = context.Process(
            target=_claim_then_crash_in_process,
            args=(DSN, self.schema, "crashed-before-work",
                  self.now.isoformat(), send_conn),
        )
        try:
            process.start()
            send_conn.close()
            self.assertTrue(
                receive_conn.poll(20),
                "Crashed worker did not report its committed lease.",
            )
            first_values = receive_conn.recv()
            process.join(timeout=20)
            if process.is_alive():
                process.terminate()
                process.join(timeout=10)
                self.fail("Claiming worker did not terminate after simulated crash.")
            self.assertEqual(process.exitcode, 77)
            self.assertIsNotNone(first_values)
            first = LeaseClaim(*first_values)

            with self.connect() as conn:
                self.assertEqual(conn.execute(
                    "SELECT COUNT(*) FROM task_runs WHERE task_id=%s", (task_id,),
                ).fetchone()[0], 0)
                conn.execute(
                    "UPDATE queued_tasks SET lease_until=%s WHERE task_id=%s",
                    (self.now - timedelta(seconds=1), task_id),
                )
                conn.commit()

            recovered = queue.claim_next_fenced(
                "recovery-after-claim-crash", lease_seconds=300,
                now=self.now + timedelta(seconds=2),
            )
            self.assertIsNotNone(recovered)
            self.assertEqual(recovered.task_id, task_id)
            self.assertGreater(recovered.lease_generation, first.lease_generation)

            with self.assertRaises(RunStoreError):
                PostgreSQLFencedRunStore(self.connect).save_if_claim_owned(
                    run, first, now=self.now + timedelta(seconds=3),
                )
            store = PostgreSQLFencedRunStore(self.connect)
            store.save_if_claim_owned(run, recovered, now=self.now + timedelta(seconds=3))
            completed = queue.complete_claim(
                recovered, now=self.now + timedelta(seconds=4),
            )
            self.assertEqual(completed.status.value, "completed")

            with self.connect() as conn:
                self.assertEqual(conn.execute(
                    "SELECT COUNT(*) FROM task_runs WHERE task_id=%s", (task_id,),
                ).fetchone()[0], 1)
                self.assertEqual(conn.execute(
                    "SELECT COUNT(*) FROM artifacts WHERE task_id=%s", (task_id,),
                ).fetchone()[0], len(run.artifacts))
            events = queue.events_for(task_id)
            self.assertEqual(
                [event.event_type for event in events],
                ["enqueued", "claimed", "reclaimed", "completed"],
            )
            self.assertEqual(
                [event.lease_generation for event in events],
                [0, first.lease_generation, recovered.lease_generation,
                 recovered.lease_generation],
            )
        finally:
            receive_conn.close()
            if process.is_alive():
                process.terminate()
                process.join(timeout=10)
            try:
                send_conn.close()
            except Exception:
                pass

    def test_sqlite_and_postgresql_run_artifact_round_trip_conform(self):
        queue = PostgreSQLTaskQueue(self.connect)
        postgres_store = PostgreSQLFencedRunStore(self.connect)
        # The integration class shares a schema; retire leftover eligible
        # fixtures so this test leases only its own task.
        with self.connect() as conn:
            conn.execute(
                """UPDATE queued_tasks
                   SET status='completed',worker_id=NULL,lease_until=NULL,
                       next_attempt_at=NULL
                   WHERE status IN ('pending','claimed')"""
            )
            conn.commit()
        task_id = "cross-adapter-artifact-parity"
        run = make_run(task_id)
        task = {
            "task": run.spec.task,
            "project": run.spec.project,
            "allowed_paths": list(run.spec.allowed_paths),
        }
        queue.enqueue(task_id, task, now=self.now)
        claim = queue.claim_next_fenced(
            "artifact-parity-worker", lease_seconds=300, now=self.now,
        )
        self.assertIsNotNone(claim)

        with tempfile.TemporaryDirectory() as directory:
            sqlite_path = Path(directory) / "runs.sqlite3"
            with SQLiteRunStore(sqlite_path) as sqlite_store:
                sqlite_store.save(run)
                sqlite_restored = sqlite_store.load(task_id)

            postgres_store.save_if_claim_owned(
                run, claim, now=self.now + timedelta(seconds=1),
            )
            postgres_restored = postgres_store.load(task_id)

        self.assertEqual(sqlite_restored, run)
        self.assertEqual(postgres_restored, run)
        self.assertEqual(
            tuple((item.artifact_id, item.task_id, item.role, item.kind,
                   item.content, item.phase) for item in sqlite_restored.artifacts),
            tuple((item.artifact_id, item.task_id, item.role, item.kind,
                   item.content, item.phase) for item in postgres_restored.artifacts),
        )

    def test_multiprocess_expired_save_races_reclaim_without_stale_commit(self):
        """A simultaneous expired save/reclaim has one safe outcome: stale save rejects."""
        schema = "fp_race_" + uuid.uuid4().hex[:16]
        with psycopg.connect(DSN) as admin:
            admin.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(schema)))

        def connect():
            conn = psycopg.connect(DSN)
            conn.execute(
                sql.SQL("SET search_path TO {}").format(sql.Identifier(schema))
            )
            conn.commit()
            return conn

        try:
            migration_dir = Path(__file__).resolve().parents[1] / "migrations" / "postgresql"
            applied = PostgreSQLMigrationRunner(connect, migration_dir).apply_all()
            self.assertEqual(tuple(item.version for item in applied), (1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18))

            task_id = "postgres-process-race-" + uuid.uuid4().hex[:12]
            run = make_run(task_id)
            queue = PostgreSQLTaskQueue(connect)
            store = PostgreSQLFencedRunStore(connect)
            queue.enqueue(task_id, {
                "task": run.spec.task,
                "project": run.spec.project,
                "allowed_paths": list(run.spec.allowed_paths),
            }, now=self.now)
            stale = queue.claim_next_fenced(
                "race-old-worker", lease_seconds=30, now=self.now,
            )
            self.assertIsNotNone(stale)
            self.assertEqual(stale.task_id, task_id)

            context = multiprocessing.get_context("spawn")
            barrier = context.Barrier(2)
            save_result = context.Queue()
            claim_result = context.Queue()
            race_at = self.now + timedelta(seconds=31)
            claim_values = (
                stale.task_id, stale.worker_id, stale.lease_generation, stale.lease_until,
            )
            save_process = context.Process(
                target=_race_expired_save_in_process,
                args=(DSN, schema, task_id, claim_values,
                      (race_at + timedelta(seconds=1)).isoformat(), barrier, save_result),
            )
            reclaim_process = context.Process(
                target=_race_reclaim_in_process,
                args=(DSN, schema, "race-new-worker", race_at.isoformat(),
                      barrier, claim_result),
            )
            save_process.start()
            reclaim_process.start()
            save_process.join(timeout=45)
            reclaim_process.join(timeout=45)
            for process in (save_process, reclaim_process):
                if process.is_alive():
                    process.terminate()
                    process.join(timeout=10)
                    self.fail("Concurrent lease race process did not terminate within 45 seconds.")
                self.assertEqual(process.exitcode, 0)

            self.assertEqual(save_result.get(timeout=5), "rejected")
            reclaimed_values = claim_result.get(timeout=5)
            self.assertIsNotNone(reclaimed_values)
            self.assertEqual(reclaimed_values[0], task_id)
            self.assertEqual(reclaimed_values[1], "race-new-worker")
            self.assertEqual(reclaimed_values[2], stale.lease_generation + 1)
            self.assertIsNone(store.load(task_id))

            current = queue.get(task_id)
            self.assertEqual(current.worker_id, "race-new-worker")
            self.assertEqual(current.lease_generation, stale.lease_generation + 1)
            accepted = _save_run_in_process(
                DSN, schema, task_id, reclaimed_values,
                (race_at + timedelta(seconds=2)).isoformat(),
            )
            self.assertEqual(accepted, "saved")
            self.assertEqual(store.load(task_id), run)
        finally:
            with psycopg.connect(DSN) as admin:
                admin.execute(
                    sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(schema))
                )

    def test_reclaimed_generation_rejects_old_worker_persistence_in_real_postgres(self):
        task_id = "postgres-stale-writer-fence"
        run = make_run(task_id)
        queue = PostgreSQLTaskQueue(self.connect)
        store = PostgreSQLFencedRunStore(self.connect)
        task = {
            "task": run.spec.task,
            "project": run.spec.project,
            "allowed_paths": list(run.spec.allowed_paths),
        }
        queue.enqueue(task_id, task, now=self.now)
        stale = queue.claim_next_fenced(
            "old-worker", lease_seconds=30, now=self.now,
        )
        self.assertIsNotNone(stale)

        # Expire the original claim and let another worker acquire a higher
        # generation before the old worker attempts to persist its response.
        with self.connect() as conn:
            conn.execute(
                "UPDATE queued_tasks SET lease_until=%s WHERE task_id=%s",
                (self.now - timedelta(seconds=1), task_id),
            )
            conn.commit()
        current = queue.claim_next_fenced(
            "new-worker", lease_seconds=300,
            now=self.now + timedelta(seconds=2),
        )
        self.assertGreater(current.lease_generation, stale.lease_generation)

        rejected = _save_run_in_process(
            DSN, self.schema, task_id,
            (stale.task_id, stale.worker_id, stale.lease_generation,
             stale.lease_until),
            (self.now + timedelta(seconds=3)).isoformat(),
        )
        self.assertEqual(rejected, "rejected")
        self.assertIsNone(store.load(task_id))

        accepted = _save_run_in_process(
            DSN, self.schema, task_id,
            (current.task_id, current.worker_id, current.lease_generation,
             current.lease_until),
            (self.now + timedelta(seconds=4)).isoformat(),
        )
        self.assertEqual(accepted, "saved")
        self.assertEqual(store.load(task_id), run)
        self.assertEqual(queue.get(task_id).worker_id, "new-worker")

    def test_claimed_resume_uses_postgresql_queue_run_store_and_approval_contracts(self):
        task_id = "postgres-generic-resume"
        run = create_run(
            TaskSpec("Resume without SQLite assumptions", "PostgreSQL Integration",
                     ("src/resume.py",)),
            task_id,
        )
        run = record_role_outputs(run, Role.COORDINATOR, {
            "task_record": "Scope accepted",
            "status_report": "Ready for planning",
        })
        queue = PostgreSQLTaskQueue(self.connect)
        # Keep this claim deterministic: other integration tests may leave
        # eligible queue rows in the shared per-class schema.
        with self.connect() as conn:
            conn.execute(
                """UPDATE queued_tasks
                   SET status='completed',worker_id=NULL,lease_until=NULL,
                       next_attempt_at=NULL
                   WHERE status IN ('pending','claimed')"""
            )
            conn.commit()
        store = PostgreSQLFencedRunStore(self.connect)
        approvals = PostgreSQLApprovalLedger(self.connect)
        task = {
            "task": run.spec.task,
            "project": run.spec.project,
            "allowed_paths": list(run.spec.allowed_paths),
        }
        queue.enqueue(task_id, task, now=self.now)
        claim = queue.claim_next_fenced(
            "postgres-resume-worker", lease_seconds=300, now=self.now,
        )
        store.save_if_claim_owned(
            run, claim, now=self.now + timedelta(seconds=1),
        )
        approvals.record_decision(
            task_id, ApprovalStage.INTAKE, "human-reviewer",
            scope_fingerprint(run.spec), True,
            now=self.now + timedelta(seconds=1),
        )

        result = resume_claimed_task(
            task_id, "postgres-resume-worker", None, queue, store,
            approval_ledger=approvals, lease_claim=claim,
            lease_seconds=300, now=self.now + timedelta(seconds=2),
        )

        self.assertEqual(result.run, run)
        self.assertEqual(result.completed_roles, ())
        self.assertEqual(result.skipped_roles, (Role.COORDINATOR.value,))
        self.assertEqual(queue.get(task_id).status.value, "claimed")
        self.assertEqual(store.load(task_id), run)

    def test_shared_approval_ledger_behavior_contract(self):
        from storage_contracts import assert_approval_ledger_contract
        ledger = PostgreSQLApprovalLedger(self.connect)
        assert_approval_ledger_contract(self, ledger, now=self.now)

    def test_approval_latest_deny_overrides_prior_approval(self):
        ledger = PostgreSQLApprovalLedger(self.connect)
        digest = "a" * 64
        ledger.record_decision(
            "approval-task", ApprovalStage.PLAN, "human-1", digest, True,
            now=self.now,
        )
        self.assertTrue(ledger.require_approved(
            "approval-task", ApprovalStage.PLAN, digest,
        ).approved)
        ledger.record_decision(
            "approval-task", ApprovalStage.PLAN, "human-1", digest, False,
            now=self.now + timedelta(seconds=1),
        )
        with self.assertRaises(ApprovalError):
            ledger.require_approved("approval-task", ApprovalStage.PLAN, digest)

    def test_shared_fenced_queue_behavior_contract(self):
        queue = PostgreSQLTaskQueue(self.connect)
        assert_fenced_queue_contract(self, queue, now=self.now)

    def test_separate_processes_claim_distinct_tasks(self):
        queue = PostgreSQLTaskQueue(self.connect)
        task = {
            "task": "Cross-process queue claim",
            "project": "PostgreSQL Integration",
            "allowed_paths": ["src/process_claim.py"],
        }
        queue.enqueue("process-task-a", task, now=self.now)
        queue.enqueue("process-task-b", task, now=self.now)
        with ProcessPoolExecutor(
            max_workers=2, mp_context=multiprocessing.get_context("spawn")
        ) as pool:
            futures = [
                pool.submit(
                    _claim_task_in_process, DSN, self.schema,
                    f"process-worker-{index}", self.now.isoformat(),
                )
                for index in range(2)
            ]
            claimed = [future.result(timeout=30) for future in futures]
        self.assertEqual(set(claimed), {"process-task-a", "process-task-b"})

    def test_separate_processes_cannot_oversubscribe_request_quota(self):
        with ProcessPoolExecutor(
            max_workers=2, mp_context=multiprocessing.get_context("spawn")
        ) as pool:
            futures = [
                pool.submit(
                    _reserve_quota_in_process, DSN, self.schema,
                    "process-quota-provider", self.now.isoformat(),
                )
                for _ in range(2)
            ]
            outcomes = [future.result(timeout=30) for future in futures]
        self.assertEqual(sum(value == "exhausted" for value in outcomes), 1)
        self.assertEqual(sum(isinstance(value, int) for value in outcomes), 1)

    def test_request_quota_race_never_exceeds_limit(self):
        ledger = PostgreSQLDailyUsageLedger(self.connect)

        def reserve(_):
            try:
                return ledger.reserve("quota-provider", 1, now=self.now)
            except DailyQuotaExceeded:
                return "exhausted"

        with ThreadPoolExecutor(max_workers=2) as pool:
            outcomes = list(pool.map(reserve, range(2)))
        self.assertEqual(sum(value == "exhausted" for value in outcomes), 1)
        self.assertEqual(sum(isinstance(value, int) for value in outcomes), 1)
    def test_shared_request_quota_behavior_contract(self):
        ledger = PostgreSQLDailyUsageLedger(self.connect)
        assert_request_quota_contract(self, ledger, now=self.now)

    def test_shared_token_budget_behavior_contract(self):
        ledger = PostgreSQLDailyTokenUsageLedger(self.connect)
        assert_token_budget_contract(self, ledger, now=self.now)

    def test_default_quota_and_free_tier_checks_use_postgresql_clock(self):
        request_provider = "server-clock-request-" + uuid.uuid4().hex[:8]
        token_provider = "server-clock-token-" + uuid.uuid4().hex[:8]
        token_model = "server-clock-model"

        with self.connect() as conn:
            request_day_before = conn.execute(
                "SELECT (clock_timestamp() AT TIME ZONE 'UTC')::date"
            ).fetchone()[0]
        request_ledger = PostgreSQLDailyUsageLedger(self.connect)
        self.assertEqual(request_ledger.reserve(request_provider, 5), 1)
        with self.connect() as conn:
            request_day_after = conn.execute(
                "SELECT (clock_timestamp() AT TIME ZONE 'UTC')::date"
            ).fetchone()[0]
            request_day = conn.execute(
                "SELECT utc_date FROM provider_daily_usage WHERE provider_id=%s",
                (request_provider,),
            ).fetchone()[0]
        self.assertIn(request_day, {request_day_before, request_day_after})

        token_ledger = PostgreSQLDailyTokenUsageLedger(self.connect)
        token_ledger.reserve(token_provider, token_model, 1000, 100)
        with self.connect() as conn:
            token_day, created_at = conn.execute(
                """SELECT utc_date,created_at FROM provider_token_reservations
                   WHERE provider_id=%s AND model_id=%s""",
                (token_provider, token_model),
            ).fetchone()
        self.assertEqual(token_day, created_at.astimezone(timezone.utc).date())

        free_provider = "server-clock-free-tier-" + uuid.uuid4().hex[:8]
        with self.connect() as conn:
            server_now = conn.execute("SELECT clock_timestamp()").fetchone()[0]
        registry = PostgreSQLFreeTierRegistry(self.connect)
        registry.record_verification(
            provider_id=free_provider, model_id="model-a", status="free",
            verified_at=server_now - timedelta(days=1),
            recheck_after=server_now - timedelta(seconds=1),
            source_name="Integration fixture",
            source_url="https://provider.example/pricing",
        )
        with self.assertRaises(FreeTierVerificationError):
            registry.require_current_free(free_provider, "model-a")

    def test_metered_token_events_require_both_exact_token_counts(self):
        invalid_shapes = (
            ("missing-input", None, 5),
            ("missing-output", 5, None),
        )
        for suffix, input_tokens, output_tokens in invalid_shapes:
            with self.subTest(suffix=suffix):
                with self.assertRaises(psycopg.errors.CheckViolation):
                    with self.connect() as conn:
                        conn.execute(
                            """INSERT INTO provider_daily_token_events(
                                   provider_id,model_id,utc_date,input_tokens,
                                   output_tokens,metered,recorded_at
                               ) VALUES (%s,%s,%s,%s,%s,true,now())""",
                            ("strict-token-metering-" + suffix, "model-a",
                             self.now.date(), input_tokens, output_tokens),
                        )

        # Unknown usage remains valid only when explicitly marked unmetered.
        with self.connect() as conn:
            conn.execute(
                """INSERT INTO provider_daily_token_events(
                       provider_id,model_id,utc_date,input_tokens,
                       output_tokens,metered,recorded_at
                   ) VALUES (%s,%s,%s,NULL,NULL,false,now())""",
                ("strict-token-metering-unmetered", "model-a", self.now.date()),
            )
            row = conn.execute(
                """SELECT input_tokens,output_tokens,metered
                   FROM provider_daily_token_events
                   WHERE provider_id=%s AND model_id=%s""",
                ("strict-token-metering-unmetered", "model-a"),
            ).fetchone()
        self.assertEqual(row, (None, None, False))

    def test_shared_fenced_run_store_behavior_contract(self):
        queue = PostgreSQLTaskQueue(self.connect)
        store = PostgreSQLFencedRunStore(self.connect)
        assert_fenced_run_store_contract(self, queue, store, now=self.now)

    def test_quota_state_and_token_reservation_lifecycle_are_guarded(self):
        request_provider = "quota-reset-" + uuid.uuid4().hex[:8]
        token_provider = "token-lifecycle-" + uuid.uuid4().hex[:8]
        token_model = "reservation-model"
        request_ledger = PostgreSQLDailyUsageLedger(self.connect)
        token_ledger = PostgreSQLDailyTokenUsageLedger(self.connect)

        self.assertEqual(request_ledger.reserve(
            request_provider, 5, now=self.now,
        ), 1)
        self.assertEqual(request_ledger.reserve(
            request_provider, 5, now=self.now + timedelta(seconds=1),
        ), 2)
        reservation_id = token_ledger.reserve(
            token_provider, token_model, 100, 60, now=self.now,
        )

        forbidden_statements = (
            (
                "UPDATE provider_daily_usage SET requests=0 "
                "WHERE provider_id=%s AND utc_date=%s",
                (request_provider, self.now.date()),
            ),
            (
                "DELETE FROM provider_daily_usage WHERE provider_id=%s AND utc_date=%s",
                (request_provider, self.now.date()),
            ),
            ("TRUNCATE TABLE provider_daily_usage", ()),
            (
                "UPDATE provider_token_budget_guard SET touched_at=touched_at "
                "WHERE provider_id=%s AND model_id=%s",
                (token_provider, token_model),
            ),
            (
                "DELETE FROM provider_token_budget_guard "
                "WHERE provider_id=%s AND model_id=%s",
                (token_provider, token_model),
            ),
            ("TRUNCATE TABLE provider_token_budget_guard", ()),
            (
                "UPDATE provider_token_reservations SET reserved_tokens=1 "
                "WHERE reservation_id=%s",
                (reservation_id,),
            ),
            (
                "DELETE FROM provider_token_reservations WHERE reservation_id=%s",
                (reservation_id,),
            ),
            ("TRUNCATE TABLE provider_token_reservations", ()),
            (
                """INSERT INTO provider_token_reservation_events(
                       reservation_id,provider_id,model_id,utc_date,event_type,
                       token_count,recorded_at
                   ) VALUES (%s,%s,%s,%s,'unknown',%s,now())""",
                (
                    reservation_id, token_provider, token_model,
                    self.now.date(), 1,
                ),
            ),
        )
        for statement, parameters in forbidden_statements:
            with self.subTest(statement=statement.split()[0:3]):
                with self.assertRaises(psycopg.Error) as failure:
                    with self.connect() as connection:
                        connection.execute(statement, parameters)
                self.assertEqual(failure.exception.sqlstate, "55000")

        with self.connect() as connection:
            request_count = connection.execute(
                """SELECT requests FROM provider_daily_usage
                   WHERE provider_id=%s AND utc_date=%s""",
                (request_provider, self.now.date()),
            ).fetchone()[0]
            active = connection.execute(
                """SELECT reserved_tokens FROM provider_token_reservations
                   WHERE reservation_id=%s""",
                (reservation_id,),
            ).fetchone()
            reservation_events = connection.execute(
                """SELECT event_type,token_count FROM provider_token_reservation_events
                   WHERE reservation_id=%s ORDER BY event_id""",
                (reservation_id,),
            ).fetchall()
        self.assertEqual(request_count, 2)
        self.assertEqual(active, (60,))
        self.assertEqual(reservation_events, [("reserved", 60)])

        usage = token_ledger.settle(
            reservation_id, 30, 20, now=self.now + timedelta(seconds=2),
        )
        self.assertEqual(usage["total_tokens"], 50)
        available = token_ledger.check_available(
            token_provider, token_model, 100, now=self.now + timedelta(seconds=2),
        )
        self.assertEqual(available["reserved_tokens"], 0)
        self.assertEqual(available["remaining_tokens"], 50)
        with self.connect() as connection:
            released = connection.execute(
                """SELECT COUNT(*) FROM provider_token_reservations
                   WHERE reservation_id=%s""",
                (reservation_id,),
            ).fetchone()[0]
            terminal_history = connection.execute(
                """SELECT event_type,token_count FROM provider_token_reservation_events
                   WHERE reservation_id=%s ORDER BY event_id""",
                (reservation_id,),
            ).fetchall()
        self.assertEqual(released, 0)
        self.assertEqual(terminal_history, [("reserved", 60), ("settled", 50)])

    def test_active_token_reservation_cannot_commit_without_reserved_event(self):
        reservation_id = "missing-start-" + uuid.uuid4().hex[:12]
        with self.assertRaises(psycopg.Error) as failure:
            with self.connect() as connection:
                connection.execute(
                    """INSERT INTO provider_token_reservations(
                           reservation_id,provider_id,model_id,utc_date,
                           reserved_tokens,created_at
                       ) VALUES (%s,%s,%s,%s,%s,%s)""",
                    (reservation_id, "missing-start-provider",
                     "missing-start-model", self.now.date(), 25, self.now),
                )
        self.assertEqual(failure.exception.sqlstate, "55000")
        with self.connect() as connection:
            count = connection.execute(
                "SELECT COUNT(*) FROM provider_token_reservations WHERE reservation_id=%s",
                (reservation_id,),
            ).fetchone()[0]
        self.assertEqual(count, 0)

    def test_terminal_reservation_event_must_match_exact_usage_event(self):
        provider = "terminal-link-" + uuid.uuid4().hex[:8]
        model = "terminal-link-model"
        ledger = PostgreSQLDailyTokenUsageLedger(self.connect)
        reservation_id = ledger.reserve(provider, model, 100, 60, now=self.now)
        with self.connect() as connection:
            usage_event_id = connection.execute(
                """INSERT INTO provider_daily_token_events(
                       provider_id,model_id,utc_date,input_tokens,output_tokens,
                       metered,recorded_at
                   ) VALUES (%s,%s,%s,%s,%s,true,%s)
                   RETURNING event_id""",
                (provider, model, self.now.date(), 10, 20, self.now),
            ).fetchone()[0]

        with self.assertRaises(psycopg.Error) as failure:
            with self.connect() as connection:
                connection.execute(
                    """INSERT INTO provider_token_reservation_events(
                           reservation_id,provider_id,model_id,utc_date,
                           event_type,token_count,recorded_at,usage_event_id
                       ) VALUES (%s,%s,%s,%s,'settled',1,%s,%s)""",
                    (reservation_id, provider, model, self.now.date(),
                     self.now, usage_event_id),
                )
        self.assertEqual(failure.exception.sqlstate, "55000")
        with self.connect() as connection:
            active = connection.execute(
                "SELECT reserved_tokens FROM provider_token_reservations WHERE reservation_id=%s",
                (reservation_id,),
            ).fetchone()
            terminal_count = connection.execute(
                """SELECT COUNT(*) FROM provider_token_reservation_events
                   WHERE reservation_id=%s AND event_type IN ('settled','unknown')""",
                (reservation_id,),
            ).fetchone()[0]
            usage_count = connection.execute(
                "SELECT COUNT(*) FROM provider_daily_token_events WHERE event_id=%s",
                (usage_event_id,),
            ).fetchone()[0]
        self.assertEqual(active, (60,))
        self.assertEqual(terminal_count, 0)
        self.assertEqual(usage_count, 1)

    def test_concurrent_settlement_records_one_usage_and_one_terminal_event(self):
        provider = "settle-race-" + uuid.uuid4().hex[:8]
        model = "settle-race-model"
        ledger = PostgreSQLDailyTokenUsageLedger(self.connect)
        reservation_id = ledger.reserve(provider, model, 100, 60, now=self.now)
        barrier = Barrier(2)

        def settle(_):
            barrier.wait(timeout=10)
            try:
                ledger.settle(
                    reservation_id, 15, 10, now=self.now + timedelta(seconds=1),
                )
                return "settled"
            except ValueError:
                return "rejected"

        with ThreadPoolExecutor(max_workers=2) as pool:
            outcomes = list(pool.map(settle, range(2)))

        self.assertEqual(outcomes.count("settled"), 1)
        self.assertEqual(outcomes.count("rejected"), 1)
        with self.connect() as connection:
            active_count = connection.execute(
                "SELECT COUNT(*) FROM provider_token_reservations WHERE reservation_id=%s",
                (reservation_id,),
            ).fetchone()[0]
            usage_count = connection.execute(
                """SELECT COUNT(*) FROM provider_daily_token_events
                   WHERE provider_id=%s AND model_id=%s AND utc_date=%s""",
                (provider, model, self.now.date()),
            ).fetchone()[0]
            terminal_events = connection.execute(
                """SELECT event_type,token_count,usage_event_id
                   FROM provider_token_reservation_events
                   WHERE reservation_id=%s AND event_type IN ('settled','unknown')""",
                (reservation_id,),
            ).fetchall()
        self.assertEqual(active_count, 0)
        self.assertEqual(usage_count, 1)
        self.assertEqual(len(terminal_events), 1)
        self.assertEqual(terminal_events[0][0:2], ("settled", 25))
        self.assertIsInstance(terminal_events[0][2], int)

    def test_token_reservation_race_serializes_active_capacity(self):
        ledger = PostgreSQLDailyTokenUsageLedger(self.connect)

        def reserve(_):
            try:
                return ledger.reserve(
                    "token-provider", "token-model", 100, 60, now=self.now,
                )
            except DailyTokenBudgetExceeded:
                return "exhausted"

        with ThreadPoolExecutor(max_workers=2) as pool:
            outcomes = list(pool.map(reserve, range(2)))
        self.assertEqual(sum(value == "exhausted" for value in outcomes), 1)
        reservation_id = next(value for value in outcomes if value != "exhausted")
        usage = ledger.settle(reservation_id, None, None, now=self.now)
        self.assertEqual(usage["unmetered_attempts"], 1)
        with self.assertRaises(TokenUsageUnavailable):
            ledger.reserve("token-provider", "token-model", 100, 10, now=self.now)

    def test_token_dispatch_marker_blocks_recovery_and_pre_dispatch_reservation_is_released(self):
        ledger = PostgreSQLDailyTokenUsageLedger(self.connect)
        provider = "dispatch-recovery-" + uuid.uuid4().hex[:8]
        model = "dispatch-recovery-model"
        dispatched = ledger.reserve(
            provider, model, 200, 30, now=self.now, attempt_id="attempt-dispatched",
        )
        safe = ledger.reserve(
            provider, model, 200, 30, now=self.now, attempt_id="attempt-not-sent",
        )
        ledger.mark_dispatch_intent(dispatched, now=self.now)

        self.assertFalse(ledger.release_not_dispatched(dispatched, now=self.now))
        released = ledger.recover_not_dispatched(self.now + timedelta(minutes=1))
        self.assertEqual(released, (safe,))
        self.assertEqual(ledger.recover_not_dispatched(self.now + timedelta(minutes=1)), ())

        with self.connect() as connection:
            active = connection.execute(
                """SELECT reservation_id FROM provider_token_reservations
                   WHERE provider_id=%s ORDER BY reservation_id""",
                (provider,),
            ).fetchall()
            history = connection.execute(
                """SELECT reservation_id,event_type,attempt_id
                   FROM provider_token_reservation_events
                   WHERE reservation_id IN (%s,%s) ORDER BY event_id""",
                (dispatched,safe),
            ).fetchall()
        self.assertEqual(active, [(dispatched,)])
        self.assertEqual(
            history,
            [
                (dispatched,"reserved","attempt-dispatched"),
                (safe,"reserved","attempt-not-sent"),
                (dispatched,"dispatch_intent","attempt-dispatched"),
                (safe,"not_sent","attempt-not-sent"),
            ],
        )

    def test_recovery_keeps_legacy_unlinked_postgresql_reservations_fail_closed(self):
        ledger = PostgreSQLDailyTokenUsageLedger(self.connect)
        provider = "legacy-dispatch-" + uuid.uuid4().hex[:8]
        reservation = ledger.reserve(provider, "model-a", 100, 30, now=self.now)

        self.assertEqual(ledger.recover_not_dispatched(self.now + timedelta(minutes=5)), ())
        self.assertFalse(ledger.release_not_dispatched(reservation, now=self.now))
        with self.connect() as connection:
            active = connection.execute(
                "SELECT COUNT(*) FROM provider_token_reservations WHERE reservation_id=%s",
                (reservation,),
            ).fetchone()[0]
            terminal = connection.execute(
                """SELECT COUNT(*) FROM provider_token_reservation_events
                   WHERE reservation_id=%s AND event_type='not_sent'""",
                (reservation,),
            ).fetchone()[0]
        self.assertEqual((active,terminal),(1,0))

    def test_dispatch_marker_and_safe_release_serialize_on_reservation_row(self):
        ledger = PostgreSQLDailyTokenUsageLedger(self.connect)
        reservation = ledger.reserve(
            "dispatch-race-" + uuid.uuid4().hex[:8], "model-a", 100, 40,
            now=self.now, attempt_id="attempt-dispatch-race",
        )
        barrier = Barrier(2)

        def mark(_):
            barrier.wait(timeout=10)
            try:
                ledger.mark_dispatch_intent(reservation, now=self.now)
                return "marked"
            except ValueError:
                return "reservation-finalized"

        def release(_):
            barrier.wait(timeout=10)
            try:
                return "released" if ledger.release_not_dispatched(reservation, now=self.now) else "retained"
            except ValueError:
                return "reservation-finalized"

        with ThreadPoolExecutor(max_workers=2) as pool:
            outcomes = list(pool.map(lambda fn: fn(0), (mark, release)))
        self.assertIn(outcomes, (["marked","retained"], ["reservation-finalized","released"]))
        with self.connect() as connection:
            active = connection.execute(
                "SELECT COUNT(*) FROM provider_token_reservations WHERE reservation_id=%s",
                (reservation,),
            ).fetchone()[0]
            markers = connection.execute(
                """SELECT COUNT(*) FROM provider_token_reservation_events
                   WHERE reservation_id=%s AND event_type='dispatch_intent'""",
                (reservation,),
            ).fetchone()[0]
            terminal = connection.execute(
                """SELECT COUNT(*) FROM provider_token_reservation_events
                   WHERE reservation_id=%s AND event_type='not_sent'""",
                (reservation,),
            ).fetchone()[0]
        self.assertEqual((active,markers,terminal) in ((1,1,0),(0,0,1)), True)

    def test_shared_provider_request_journal_behavior_contract(self):
        ledger = PostgreSQLProviderUsageLedger(self.connect)
        assert_provider_request_journal_contract(self, ledger, now=self.now)

    def test_concurrent_provider_terminals_allow_exactly_one_winner(self):
        ledger = PostgreSQLProviderUsageLedger(self.connect)
        attempt = ledger.begin_request(
            provider_id="journal-race-provider", model_id="journal-race-model",
            role="specialist", task_id="journal-race-task",
            phase="implementation", now=self.now,
        )
        barrier = Barrier(2)

        def finish(event_type):
            barrier.wait(timeout=10)
            try:
                ledger.finish_request(attempt, event_type, now=self.now)
                return ("committed", event_type)
            except ValueError:
                return ("rejected", event_type)

        with ThreadPoolExecutor(max_workers=2) as pool:
            outcomes = list(pool.map(
                finish, ("response_received", "transport_error_unknown"),
            ))

        self.assertEqual(sum(state == "committed" for state, _ in outcomes), 1)
        self.assertEqual(sum(state == "rejected" for state, _ in outcomes), 1)
        history = ledger.request_attempt(attempt)
        self.assertEqual(len(history), 2)
        self.assertEqual(history[0]["event_type"], "started")
        self.assertIn(
            history[1]["event_type"],
            ("response_received", "transport_error_unknown"),
        )
        self.assertEqual(
            len([row for row in history if row["event_type"] != "started"]), 1,
        )

    def test_concurrent_provider_reconciliation_allows_exactly_one_attestation(self):
        ledger = PostgreSQLProviderUsageLedger(self.connect)
        attempt = ledger.begin_request(
            provider_id="journal-reconcile-provider",
            model_id="journal-reconcile-model", role="specialist",
            task_id="journal-reconcile-task", phase="implementation",
            now=self.now,
        )
        ledger.finish_request(
            attempt, "transport_error_unknown", now=self.now,
        )
        barrier = Barrier(2)

        def reconcile(index):
            barrier.wait(timeout=10)
            try:
                ledger.reconcile_request(
                    attempt, actor_id=f"operator-{index}",
                    resolution="confirmed_not_received",
                    evidence_ref=f"ticket-{index}", now=self.now,
                )
                return "committed"
            except ValueError:
                return "rejected"

        with ThreadPoolExecutor(max_workers=2) as pool:
            outcomes = list(pool.map(reconcile, (1, 2)))

        self.assertEqual(outcomes.count("committed"), 1)
        self.assertEqual(outcomes.count("rejected"), 1)
        rows = ledger.unresolved_requests()
        self.assertFalse(any(row["attempt_id"] == attempt for row in rows))
        connection = self.connect()
        try:
            count = connection.execute(
                "SELECT COUNT(*) FROM provider_request_reconciliations WHERE attempt_id=%s",
                (attempt,),
            ).fetchone()[0]
        finally:
            connection.close()
        self.assertEqual(count, 1)

    def test_concurrent_provider_terminal_and_reconciliation_have_one_winner(self):
        ledger = PostgreSQLProviderUsageLedger(self.connect)
        attempt = ledger.begin_request(
            provider_id="journal-race-provider",
            model_id="journal-race-model",
            role="specialist",
            task_id="journal-race-task",
            phase="implementation",
            now=self.now,
        )
        barrier = Barrier(2)

        def finish():
            barrier.wait(timeout=10)
            try:
                ledger.finish_request(attempt, "response_received", now=self.now)
                return "committed"
            except ValueError:
                return "rejected"

        def reconcile():
            barrier.wait(timeout=10)
            try:
                ledger.reconcile_request(
                    attempt,
                    actor_id="operator-race",
                    resolution="confirmed_received",
                    evidence_ref="ticket-race",
                    now=self.now,
                )
                return "committed"
            except ValueError:
                return "rejected"

        with ThreadPoolExecutor(max_workers=2) as pool:
            outcomes = list(pool.map(lambda fn: fn(), (finish, reconcile)))

        self.assertEqual(outcomes.count("committed"), 1)
        self.assertEqual(outcomes.count("rejected"), 1)
        history = ledger.request_attempt(attempt)
        terminal_events = [
            row for row in history
            if row["event_type"] != "started"
        ]
        connection = self.connect()
        try:
            reconciliations = connection.execute(
                "SELECT COUNT(*) FROM provider_request_reconciliations WHERE attempt_id=%s",
                (attempt,),
            ).fetchone()[0]
        finally:
            connection.close()
        self.assertEqual(len(terminal_events) + reconciliations, 1)

    def test_provider_request_terminal_and_reconciliation_are_serialized(self):
        ledger = PostgreSQLProviderUsageLedger(self.connect)
        attempt = ledger.begin_request(
            provider_id="journal-provider", model_id="journal-model",
            role="specialist", task_id="journal-task",
            phase="implementation", now=self.now,
        )
        ledger.finish_request(attempt, "transport_error_unknown", now=self.now)
        with self.assertRaises(ValueError):
            ledger.finish_request(attempt, "response_received", now=self.now)
        unresolved = ledger.unresolved_requests()
        self.assertTrue(any(row["attempt_id"] == attempt for row in unresolved))
        ledger.reconcile_request(
            attempt, actor_id="operator-1",
            resolution="confirmed_not_received",
            evidence_ref="ticket-42", now=self.now,
        )
        self.assertFalse(any(
            row["attempt_id"] == attempt for row in ledger.unresolved_requests()
        ))
        ledger.record_attempt(
            provider_id="journal-provider", model_id="journal-model",
            role="specialist", input_chars=100, output_chars=50,
            outcome="success", input_tokens=20, output_tokens=10,
            now=self.now,
        )

    def test_shared_free_tier_registry_behavior_contract(self):
        registry = PostgreSQLFreeTierRegistry(self.connect)
        assert_free_tier_registry_contract(self, registry, now=self.now)

    def test_free_tier_registry_uses_latest_unexpired_operator_evidence(self):
        registry = PostgreSQLFreeTierRegistry(self.connect)
        registry.record_verification(
            provider_id="free-provider", model_id="free-model", status="free",
            verified_at=self.now, recheck_after=self.now + timedelta(days=7),
            source_name="Official pricing",
            source_url="https://provider.example/pricing",
        )
        self.assertEqual(
            registry.require_current_free("free-provider", "free-model", now=self.now)["status"],
            "free",
        )
        registry.record_verification(
            provider_id="free-provider", model_id="free-model", status="unknown",
            verified_at=self.now + timedelta(seconds=1),
            recheck_after=self.now + timedelta(days=8),
            source_name="Recheck",
            source_url="https://provider.example/pricing",
        )
        with self.assertRaises(FreeTierVerificationError):
            registry.require_current_free(
                "free-provider", "free-model", now=self.now + timedelta(seconds=2),
            )


    def test_confirmed_not_sent_journal_releases_dispatch_marked_reservation(self):
        token_ledger = PostgreSQLDailyTokenUsageLedger(self.connect)
        journal = PostgreSQLProviderUsageLedger(self.connect)
        provider = "confirmed-not-sent-" + uuid.uuid4().hex[:8]
        model = "model-confirmed-not-sent"
        attempt_id = journal.begin_request(
            provider_id=provider, model_id=model, role="qa", now=self.now,
        )
        reservation = token_ledger.reserve(
            provider, model, 100, 40, now=self.now, attempt_id=attempt_id,
        )
        token_ledger.mark_dispatch_intent(reservation, now=self.now)
        journal.finish_request(
            attempt_id, "not_sent", now=self.now + timedelta(seconds=1),
        )

        self.assertTrue(token_ledger.release_confirmed_not_sent(
            reservation, now=self.now + timedelta(seconds=2),
        ))
        # A retry after a lost acknowledgement is idempotent.
        self.assertTrue(token_ledger.release_confirmed_not_sent(
            reservation, now=self.now + timedelta(seconds=3),
        ))
        with self.connect() as connection:
            active = connection.execute(
                "SELECT COUNT(*) FROM provider_token_reservations WHERE reservation_id=%s",
                (reservation,),
            ).fetchone()[0]
            history = connection.execute(
                """SELECT event_type,attempt_id FROM provider_token_reservation_events
                   WHERE reservation_id=%s ORDER BY event_id""",
                (reservation,),
            ).fetchall()
        self.assertEqual(active, 0)
        self.assertEqual(history, [
            ("reserved", attempt_id),
            ("dispatch_intent", attempt_id),
            ("not_sent", attempt_id),
        ])

    def test_confirmed_not_sent_journal_must_match_provider_and_model(self):
        token_ledger = PostgreSQLDailyTokenUsageLedger(self.connect)
        journal = PostgreSQLProviderUsageLedger(self.connect)
        provider = "confirmed-not-sent-mismatch-" + uuid.uuid4().hex[:8]
        attempt_id = journal.begin_request(
            provider_id=provider + "-other", model_id="other-model",
            role="qa", now=self.now,
        )
        reservation = token_ledger.reserve(
            provider, "model-a", 100, 40, now=self.now, attempt_id=attempt_id,
        )
        token_ledger.mark_dispatch_intent(reservation, now=self.now)
        journal.finish_request(
            attempt_id, "not_sent", now=self.now + timedelta(seconds=1),
        )

        self.assertFalse(token_ledger.release_confirmed_not_sent(
            reservation, now=self.now + timedelta(seconds=2),
        ))
        with self.connect() as connection:
            active = connection.execute(
                "SELECT COUNT(*) FROM provider_token_reservations WHERE reservation_id=%s",
                (reservation,),
            ).fetchone()[0]
        self.assertEqual(active, 1)

    def test_linked_token_reservation_cannot_settle_before_dispatch_intent(self):
        ledger = PostgreSQLDailyTokenUsageLedger(self.connect)
        provider = "dispatch-settlement-" + uuid.uuid4().hex[:8]
        reservation = ledger.reserve(
            provider, "model-a", 100, 60, now=self.now,
            attempt_id="attempt-" + uuid.uuid4().hex[:12],
        )

        with self.assertRaisesRegex(RuntimeError, "Could not settle daily token reservation"):
            ledger.settle(reservation, 20, 10, now=self.now + timedelta(seconds=1))

        with self.connect() as connection:
            active = connection.execute(
                "SELECT reserved_tokens FROM provider_token_reservations WHERE reservation_id=%s",
                (reservation,),
            ).fetchone()
            events = connection.execute(
                "SELECT event_type FROM provider_token_reservation_events "
                "WHERE reservation_id=%s ORDER BY event_id",
                (reservation,),
            ).fetchall()
            usage_count = connection.execute(
                "SELECT COUNT(*) FROM provider_daily_token_events "
                "WHERE provider_id=%s AND model_id=%s",
                (provider, "model-a"),
            ).fetchone()[0]
        self.assertEqual(active, (60,))
        self.assertEqual(events, [("reserved",)])
        self.assertEqual(usage_count, 0)

        ledger.mark_dispatch_intent(reservation, now=self.now + timedelta(seconds=2))
        usage = ledger.settle(
            reservation, 20, 10, now=self.now + timedelta(seconds=3),
        )
        self.assertEqual(usage["total_tokens"], 30)


    def _create_postgresql_sandbox_request(self):
        task_id = "pg-sandbox-" + uuid.uuid4().hex[:12]
        request_id = "sandbox-" + uuid.uuid4().hex[:12]
        PostgreSQLTaskQueue(self.connect).enqueue(task_id, {
            "task": "Run an isolated, bounded validation",
            "project": "PostgreSQL sandbox integration",
            "allowed_paths": ["reports"],
        }, now=self.now)
        scope_digest = "a" * 64
        request_json = {
            "task_spec_digest": scope_digest,
            "plan": {"steps": ["validate", "report"]},
            "source_revision": "git:" + "b" * 40,
            "image_digest": "sha256:" + "c" * 64,
            "command": ["python", "-m", "pytest"],
            "resource_limits": {"cpu": 1, "memory_mb": 512},
            "writable_paths": ["reports/"],
        }
        store = PostgreSQLSandboxExecutionRequestStore(self.connect)
        request = store.create_revision(
            request_id, 1, task_id, scope_digest, request_json,
            "operator", now_epoch=int(self.now.timestamp()),
        )
        return store, request, scope_digest

    def test_postgresql_sandbox_execution_request_lifecycle_requires_latest_human_approval(self):
        store, request, scope_digest = self._create_postgresql_sandbox_request()
        self.assertEqual(request.state, "proposed")
        store.transition(
            request.request_id, 1, "proposed", "awaiting_human_approval",
            "operator", now_epoch=int(self.now.timestamp()) + 1,
        )
        approvals = PostgreSQLApprovalLedger(self.connect)
        approval = approvals.record_decision(
            request.task_id, ApprovalStage.SANDBOX_EXECUTION,
            "reviewer", scope_digest, True, now=self.now + timedelta(seconds=2),
        )
        linked = store.link_human_approval(
            request.request_id, 1, approval.approval_id,
            "reviewer", scope_digest, now_epoch=int(self.now.timestamp()) + 3,
        )
        self.assertEqual(linked.state, "approved")
        self.assertEqual(linked.approval_event_id, approval.approval_id)
        executing = store.transition(
            request.request_id, 1, "approved", "executing",
            "orchestrator", now_epoch=int(self.now.timestamp()) + 4,
        )
        self.assertEqual(executing.state, "executing")
        completed = store.transition(
            request.request_id, 1, "executing", "completed",
            "orchestrator", now_epoch=int(self.now.timestamp()) + 5,
        )
        self.assertEqual(completed.state, "completed")
        event_types = [event.event_type for event in store.events(request.request_id, 1)]
        self.assertEqual(
            event_types,
            ["request_created", "state_changed", "approval_linked", "state_changed", "state_changed"],
        )

    def test_postgresql_sandbox_execution_request_rejects_revoked_approval(self):
        store, request, scope_digest = self._create_postgresql_sandbox_request()
        store.transition(
            request.request_id, 1, "proposed", "awaiting_human_approval",
            "operator", now_epoch=int(self.now.timestamp()) + 1,
        )
        approvals = PostgreSQLApprovalLedger(self.connect)
        approval = approvals.record_decision(
            request.task_id, ApprovalStage.SANDBOX_EXECUTION,
            "reviewer", scope_digest, True, now=self.now + timedelta(seconds=2),
        )
        store.link_human_approval(
            request.request_id, 1, approval.approval_id,
            "reviewer", scope_digest, now_epoch=int(self.now.timestamp()) + 3,
        )
        approvals.record_decision(
            request.task_id, ApprovalStage.SANDBOX_EXECUTION,
            "reviewer", scope_digest, False, now=self.now + timedelta(seconds=4),
        )
        with self.assertRaises(SandboxRequestError):
            store.transition(
                request.request_id, 1, "approved", "executing",
                "orchestrator", now_epoch=int(self.now.timestamp()) + 5,
            )
        self.assertEqual(store.get(request.request_id, 1).state, "approved")

    def test_postgresql_sandbox_execution_request_history_is_append_only(self):
        store, request, _ = self._create_postgresql_sandbox_request()
        with self.assertRaises(psycopg.Error):
            with self.connect() as connection:
                connection.execute(
                    "UPDATE sandbox_execution_requests SET request_digest=%s "
                    "WHERE request_id=%s AND revision=1",
                    ("f" * 64, request.request_id),
                )
        with self.assertRaises(psycopg.Error):
            with self.connect() as connection:
                connection.execute(
                    "DELETE FROM sandbox_execution_requests WHERE request_id=%s",
                    (request.request_id,),
                )
        with self.assertRaises(psycopg.Error):
            with self.connect() as connection:
                connection.execute(
                    "UPDATE sandbox_execution_request_events SET actor_id='tampered' "
                    "WHERE request_id=%s",
                    (request.request_id,),
                )
        self.assertEqual(store.get(request.request_id, 1).state, "proposed")
        self.assertEqual(
            [event.event_type for event in store.events(request.request_id, 1)],
            ["request_created"],
        )


    def test_parent_owned_postgresql_iteration_executes_phase_under_parent_lease(self):
        task_id = "parent-owned-iteration-" + uuid.uuid4().hex[:12]
        worker_id = "parent-owned-worker-" + uuid.uuid4().hex[:8]
        queue = PostgreSQLTaskQueue(self.connect)
        store = PostgreSQLFencedRunStore(self.connect)
        approvals = PostgreSQLApprovalLedger(self.connect)
        run = create_run(
            TaskSpec(
                "Execute one parent-owned PostgreSQL phase.",
                "FurniturePro-AI-Developer",
                ("orchestrator/postgresql_worker.py",),
            ),
            task_id,
        )
        queue.enqueue(task_id, {
            "task": run.spec.task,
            "project": run.spec.project,
            "allowed_paths": list(run.spec.allowed_paths),
        })

        # Seed the durable run under a real fenced claim, then return the task
        # to pending so the function under test must claim it from the parent.
        seed_claim = queue.claim_next_fenced(
            "parent-owned-fixture", lease_seconds=120,
        )
        self.assertIsNotNone(seed_claim)
        store.save_if_claim_owned(run, seed_claim)
        queue.block_claim(seed_claim, reason="Integration fixture reseed.")
        queue.requeue(task_id, "parent-owned-fixture")
        approvals.record_decision(
            task_id, ApprovalStage.INTAKE, "integration-fixture",
            scope_fingerprint(run.spec), True,
        )
        PostgreSQLFreeTierRegistry(self.connect).record_verification(
            provider_id="openrouter",
            model_id="openai/gpt-oss-120b:free",
            status="free",
            verified_at=datetime.now(timezone.utc),
            recheck_after=datetime.now(timezone.utc) + timedelta(days=1),
            source_name="Parent-owned worker integration fixture",
            source_url="https://openrouter.ai/models",
        )

        launches = []

        def fake_launcher(request, api_key, **kwargs):
            launches.append((request, api_key, kwargs))
            result = ProviderInvocationResult(
                task_id=request.task_id,
                worker_id=request.worker_id,
                lease_generation=request.lease_generation,
                attempt_id=request.attempt_id,
                phase=request.phase,
                request_revision=request.request_revision,
                execution_id=request.execution_id,
                request_digest=request.request_digest,
                outcome="success",
                text='{"task_record":"parent-owned-postgresql-phase-ok","status_report":"Parent-owned phase completed with durable provider evidence."}',
                input_tokens=13,
                output_tokens=7,
            )
            return SimpleNamespace(result=result)

        service = ParentOwnedProviderInvocationService(
            PostgreSQLProviderAttemptCoordinator(self.connect),
            launcher=fake_launcher,
        )
        gateway = ParentOwnedProviderGateway(
            ProviderConfig(
                provider_id="openrouter",
                model_id="openai/gpt-oss-120b:free",
                max_requests_per_day=20,
                max_tokens_per_day=1000,
                max_tokens_per_request=200,
                require_verified_free_tier=True,
            ),
            service,
            api_key="integration-only-secret",
            cwd=str(Path(__file__).resolve().parents[1]),
        )

        result = run_one_parent_owned_postgresql_iteration(
            worker_id,
            gateway,
            queue,
            store,
            approvals,
            connection_factory=self.connect,
            lease_seconds=120,
        )

        self.assertEqual(
            result.outcome, "PHASE_EXECUTED",
            "parent-owned iteration blocked: " + str(result.reason_code),
        )
        self.assertEqual(result.task_id, task_id)
        self.assertIsNotNone(result.phase_execution)
        self.assertEqual(len(launches), 1)
        request, supplied_key, launch_kwargs = launches[0]
        self.assertEqual(supplied_key, "integration-only-secret")
        self.assertEqual(request.task_id, task_id)
        self.assertTrue(callable(launch_kwargs["cancel_check"]))
        self.assertEqual(set(launch_kwargs), {"cwd", "cancel_check"})
        self.assertEqual(queue.get(task_id).status.value, "claimed")
        saved = store.load(task_id)
        self.assertTrue(saved.artifacts)
        self.assertIn(
            "parent-owned-postgresql-phase-ok",
            "\n".join(item.content for item in saved.artifacts),
        )

        with self.connect() as connection:
            attempt = connection.execute(
                """SELECT state,worker_id,lease_generation,input_tokens,output_tokens
                   FROM provider_attempt_states WHERE task_id=%s""",
                (task_id,),
            ).fetchone()
            self.assertEqual(attempt[0], "success")
            self.assertEqual(attempt[1], worker_id)
            self.assertEqual(attempt[3:5], (13, 7))
            self.assertEqual(
                connection.execute(
                    "SELECT COUNT(*) FROM provider_request_events WHERE task_id=%s AND event_type='response_received'",
                    (task_id,),
                ).fetchone()[0],
                1,
            )


if __name__ == "__main__":
    unittest.main()
