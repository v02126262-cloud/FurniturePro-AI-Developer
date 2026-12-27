"""Linux parent-crash recovery for real PostgreSQL process-slot leases.

The test uses the PostgreSQL CI service and a real grandchild process. It proves
that parent death stops the child, leaves the slot fenced until expiry, and
allows a new generation only after the old process is no longer alive.
"""
from __future__ import annotations

import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import tempfile
import time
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

from orchestrator.postgresql_migrations import PostgreSQLMigrationRunner
from orchestrator.postgresql_worker_process_slots import PostgreSQLWorkerProcessSlotRegistry


_DSN = os.environ.get("TEST_POSTGRES_DSN")
if _DSN and make_conninfo is not None:
    _DSN = make_conninfo(_DSN, connect_timeout=10)
_SKIP = "Requires Linux, TEST_POSTGRES_DSN, and psycopg[binary]."


@unittest.skipUnless(sys.platform.startswith("linux") and _DSN and psycopg is not None, _SKIP)
class PostgreSQLParentCrashSlotRecoveryTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.admin = psycopg.connect(_DSN, connect_timeout=10)
        cls.migration_dir = Path(__file__).resolve().parents[1] / "migrations" / "postgresql"

    @classmethod
    def tearDownClass(cls):
        cls.admin.close()

    def setUp(self):
        self.schema = "fp_parent_slot_" + uuid.uuid4().hex
        self.admin.execute(
            sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(self.schema))
        )
        self.admin.commit()
        self.migrations = PostgreSQLMigrationRunner(self.connect, self.migration_dir)
        applied = self.migrations.apply_all()
        self.assertEqual(tuple(item.version for item in applied), tuple(range(1, 19)))

    def tearDown(self):
        self.admin.execute(
            sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(self.schema))
        )
        self.admin.commit()

    def connect(self):
        connection = psycopg.connect(_DSN, connect_timeout=10)
        connection.execute(
            sql.SQL("SET search_path TO {}").format(sql.Identifier(self.schema))
        )
        connection.commit()
        return connection

    @staticmethod
    def process_state(pid: int) -> str | None:
        try:
            with open(f"/proc/{pid}/stat", encoding="ascii") as status:
                raw = status.read()
        except FileNotFoundError:
            return None
        return raw.rsplit(")", 1)[1].strip().split()[0]

    def test_parent_crash_stops_child_before_postgresql_slot_generation_reclaim(self):
        project_root = str(Path(__file__).resolve().parents[1])
        scope_id = "parent-crash-integration"
        worker_id = "parent-crash-worker"

        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            ready = root / "child-ready"
            pid_file = root / "child.pid"
            reservation_file = root / "reservation.json"

            child_code = (
                "import os,sys,time\n"
                "from orchestrator.worker_parent_death import install_linux_parent_death_signal\n"
                "install_linux_parent_death_signal(sys.argv[1],sys.argv[2],sys.argv[3])\n"
                "with open(sys.argv[4],'w',encoding='ascii') as marker:\n"
                " marker.write('READY'); marker.flush(); os.fsync(marker.fileno())\n"
                "time.sleep(60)\n"
            )
            helper_code = (
                "import json,os,subprocess,sys,time\n"
                "from orchestrator.postgresql_worker_process_slots import PostgreSQLWorkerProcessSlotRegistry\n"
                "from orchestrator.worker_parent_death import current_linux_parent_thread_identity\n"
                "root,schema,ready,pid_file,reservation_file,child_code,scope_id,worker_id=sys.argv[1:]\n"
                "import psycopg\n"
                "from psycopg import sql\n"
                "dsn=os.environ['TEST_POSTGRES_DSN']\n"
                "def connect():\n"
                " conn=psycopg.connect(dsn,connect_timeout=10)\n"
                " conn.execute(sql.SQL('SET search_path TO {}').format(sql.Identifier(schema)))\n"
                " conn.commit()\n"
                " return conn\n"
                "registry=PostgreSQLWorkerProcessSlotRegistry(connect)\nreservation=registry.reserve(scope_id,worker_id,capacity=1,lease_seconds=10)\n"
                "if reservation is None: os._exit(90)\n"
                "with open(reservation_file,'w',encoding='utf-8') as marker:\n"
                " json.dump({'reservation_id':str(reservation.reservation_id),'generation':reservation.generation},marker); marker.flush(); os.fsync(marker.fileno())\n"
                "tid,start=current_linux_parent_thread_identity()\n"
                "env=dict(os.environ); env['PYTHONPATH']=root\n"
                "child=subprocess.Popen((sys.executable,'-c',child_code,str(os.getpid()),str(tid),str(start),ready),cwd=root,env=env,close_fds=True,start_new_session=True)\n"
                "with open(pid_file,'w',encoding='ascii') as marker: marker.write(str(child.pid)); marker.flush(); os.fsync(marker.fileno())\n"
                "deadline=time.monotonic()+8\n"
                "while time.monotonic()<deadline and not os.path.exists(ready): time.sleep(0.01)\n"
                "if not os.path.exists(ready): os._exit(91)\n"
                "if not registry.renew(reservation.reservation_id,reservation.generation,lease_seconds=10): os._exit(92)\n"
                "os._exit(0)\n"
            )
            helper_env = dict(os.environ)
            helper_env["PYTHONPATH"] = project_root
            helper = subprocess.Popen(
                (
                    sys.executable, "-c", helper_code, project_root, self.schema,
                    str(ready), str(pid_file), str(reservation_file), child_code,
                    scope_id, worker_id,
                ),
                cwd=project_root,
                env=helper_env,
                close_fds=True,
            )
            child_pid = None
            try:
                self.assertEqual(helper.wait(timeout=15), 0, "reservation parent failed before readiness")
                self.assertTrue(ready.exists(), "child did not install parent-death protection")
                self.assertTrue(reservation_file.exists(), "parent did not persist its reservation identity")
                child_pid = int(pid_file.read_text(encoding="ascii"))
                old = json.loads(reservation_file.read_text(encoding="utf-8"))

                deadline = time.monotonic() + 5
                while time.monotonic() < deadline:
                    state = self.process_state(child_pid)
                    if state is None or state in {"Z", "X"}:
                        break
                    time.sleep(0.02)
                else:
                    self.fail("Child remained alive after its PostgreSQL-reserving parent crashed.")

                with self.connect() as connection:
                    row = connection.execute(
                        """SELECT status, expires_at > clock_timestamp()
                           FROM worker_process_slot_reservations
                           WHERE scope_id=%s AND worker_id=%s""",
                        (scope_id, worker_id),
                    ).fetchone()
                self.assertEqual(row, ("active", True), "parent crash must not release the slot prematurely")

                registry = PostgreSQLWorkerProcessSlotRegistry(self.connect)
                replacement = None
                deadline = time.monotonic() + 18
                while time.monotonic() < deadline and replacement is None:
                    replacement = registry.reserve(
                        scope_id, worker_id, capacity=1, lease_seconds=30,
                    )
                    if replacement is None:
                        time.sleep(0.1)
                self.assertIsNotNone(replacement, "expired process slot was not reclaimable")
                self.assertEqual(replacement.generation, old["generation"] + 1)
                self.assertNotEqual(str(replacement.reservation_id), old["reservation_id"])
                self.assertFalse(registry.release(
                    uuid.UUID(old["reservation_id"]), old["generation"],
                ), "stale parent must not release the replacement generation")
                with self.connect() as connection:
                    row = connection.execute(
                        """SELECT status, generation, expires_at > clock_timestamp()
                           FROM worker_process_slot_reservations
                           WHERE scope_id=%s AND worker_id=%s""",
                        (scope_id, worker_id),
                    ).fetchone()
                self.assertEqual(row, ("active", replacement.generation, True))
            finally:
                if helper.poll() is None:
                    helper.kill()
                    helper.wait(timeout=5)
                if child_pid is None and pid_file.exists():
                    try:
                        child_pid = int(pid_file.read_text(encoding="ascii"))
                    except (OSError, ValueError):
                        child_pid = None
                if child_pid is not None:
                    try:
                        os.killpg(child_pid, signal.SIGKILL)
                    except ProcessLookupError:
                        pass


if __name__ == "__main__":
    unittest.main()
