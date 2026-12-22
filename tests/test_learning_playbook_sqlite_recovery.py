"""SQLite concurrency, transaction rollback, crash recovery, and reopen tests."""
from datetime import datetime, timezone
import hashlib
import multiprocessing
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
import unittest

from orchestrator.learning import (
    EvidenceKind, LessonDecision, SQLiteLearningLedger,
)
from orchestrator.learning_playbook_versions import (
    PlaybookError, ReleaseDecision, SQLiteLearningPlaybookStore,
)


_NOW = datetime(2026, 12, 22, 6, 0, tzinfo=timezone.utc)


def _concurrent_publish(db_path, proposal, barrier, results, worker_id):
    """Run a publish attempt using a process-local SQLite connection."""
    ledger = SQLiteLearningLedger(db_path)
    try:
        store = SQLiteLearningPlaybookStore(ledger)
        barrier.wait(timeout=15)
        version = store.publish(
            proposal,
            expected_revision=0,
            actor_id=f"publisher-{worker_id}",
            idempotency_key=f"concurrent-publish-{worker_id}",
            now=_NOW,
        )
        results.put(("published", version.revision))
    except PlaybookError as exc:
        results.put(("rejected", str(exc)))
    except BaseException as exc:  # report child failures instead of hiding them
        results.put(("error", f"{type(exc).__name__}: {exc}"))
        raise
    finally:
        ledger.close()


class SQLitePlaybookRecoveryTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.db_path = str(Path(self.temp.name) / "learning.sqlite")
        self.ledger = SQLiteLearningLedger(self.db_path)
        self.store = SQLiteLearningPlaybookStore(self.ledger)

    def tearDown(self):
        self.ledger.close()
        self.temp.cleanup()

    def add_approved_lesson(self):
        lesson_id = "recovery-lesson"
        evidence_ids = ("recovery-test", "recovery-review")
        for index, (evidence_id, kind) in enumerate(zip(
            evidence_ids, (EvidenceKind.TEST_RESULT, EvidenceKind.HUMAN_REVIEW),
        )):
            source = f"recovery-source-{index}"
            digest = hashlib.sha256(source.encode("utf-8")).hexdigest()
            self.ledger.record_evidence(
                evidence_id, f"recovery-task-{index}", f"recovery-artifact-{index}",
                kind, source, digest, "recovery-evaluator-v1", observed_at=_NOW,
            )
        self.ledger.propose_lesson(
            lesson_id, "sqlite-recovery", "Use explicit transaction boundaries.",
            0.95, evidence_ids, created_at=_NOW,
        )
        self.ledger.decide_human(
            lesson_id, "human-reviewer", LessonDecision.ACCEPT,
            "Reviewed for recovery tests.", decided_at=_NOW,
        )
        proposal = self.store.prepare_release("sqlite-recovery")
        self.store.record_decision(
            proposal, "release-reviewer", ReleaseDecision.APPROVE,
            "Approve exact recovery-test snapshot.", decided_at=_NOW,
        )
        return proposal

    def _counts(self):
        connection = sqlite3.connect(self.db_path)
        try:
            return tuple(connection.execute(
                f"SELECT COUNT(*) FROM {table}"
            ).fetchone()[0] for table in (
                "learning_playbook_versions",
                "learning_playbook_events",
                "learning_playbook_heads",
            ))
        finally:
            connection.close()

    def test_two_processes_cannot_publish_the_same_head_revision(self):
        proposal = self.add_approved_lesson()
        context = multiprocessing.get_context("spawn")
        barrier = context.Barrier(2)
        results = context.Queue()
        workers = [
            context.Process(
                target=_concurrent_publish,
                args=(self.db_path, proposal, barrier, results, index),
            )
            for index in range(2)
        ]
        for worker in workers:
            worker.start()
        for worker in workers:
            worker.join(timeout=30)
        for worker in workers:
            if worker.is_alive():
                worker.terminate()
                worker.join(timeout=5)
                self.fail("Concurrent publisher did not finish within 30 seconds.")
            self.assertEqual(worker.exitcode, 0)

        outcomes = [results.get(timeout=5) for _ in workers]
        self.assertEqual(sum(item[0] == "published" for item in outcomes), 1, outcomes)
        self.assertEqual(sum(item[0] == "rejected" for item in outcomes), 1, outcomes)
        self.assertFalse(any(item[0] == "error" for item in outcomes), outcomes)

        reopened = SQLiteLearningLedger(self.db_path)
        try:
            store = SQLiteLearningPlaybookStore(reopened)
            active = store.active("sqlite-recovery")
            self.assertIsNotNone(active)
            self.assertEqual(active.revision, 1)
            self.assertEqual(len(store.events("sqlite-recovery")), 1)
            self.assertEqual(self._counts(), (1, 1, 1))
        finally:
            reopened.close()

    def test_head_write_failure_rolls_back_version_and_event(self):
        proposal = self.add_approved_lesson()
        self.ledger._connection.execute(
            """CREATE TRIGGER reject_test_head_insert
               BEFORE INSERT ON learning_playbook_heads
               BEGIN SELECT RAISE(ABORT, 'injected head write failure'); END"""
        )
        self.ledger._connection.commit()

        with self.assertRaises(PlaybookError):
            self.store.publish(
                proposal, expected_revision=0, actor_id="publisher",
                idempotency_key="injected-failure", now=_NOW,
            )
        self.assertEqual(self._counts(), (0, 0, 0))
        self.assertEqual(self.store.events("sqlite-recovery"), ())
        self.assertIsNone(self.store.active("sqlite-recovery"))

    def test_uncommitted_partial_release_is_discarded_after_process_crash(self):
        script = r'''\nimport hashlib
import os
import sqlite3
import sys

path = sys.argv[1]
connection = sqlite3.connect(path, timeout=10)
connection.execute("PRAGMA foreign_keys = ON")
entries = '[{"lesson_id":"crash-only"}]'
digest = hashlib.sha256(entries.encode("utf-8")).hexdigest()
connection.execute("BEGIN IMMEDIATE")
cursor = connection.execute(
    """INSERT INTO learning_playbook_versions
       (scope,revision,snapshot_digest,entries_json,actor_id,created_at,source_version_id)
       VALUES(?,?,?,?,?,?,NULL)""",
    ("sqlite-recovery", 1, digest, entries, "crash-simulator", "2026-12-22T06:00:00+00:00"),
)
version_id = cursor.lastrowid
connection.execute(
    """INSERT INTO learning_playbook_events
       (scope,event_type,from_version_id,to_version_id,actor_id,occurred_at,
        snapshot_digest,idempotency_key)
       VALUES(?,?,?,?,?,?,?,?)""",
    ("sqlite-recovery", "publish", None, version_id, "crash-simulator",
     "2026-12-22T06:00:00+00:00", digest, "crash-before-commit"),
)
os._exit(23)
'''\n        crashed = subprocess.run(
            [sys.executable, "-c", script, self.db_path],
            check=False, capture_output=True, text=True, timeout=20,
        )
        self.assertEqual(crashed.returncode, 23, crashed.stderr)

        reopened = SQLiteLearningLedger(self.db_path)
        try:
            store = SQLiteLearningPlaybookStore(reopened)
            self.assertEqual(self._counts(), (0, 0, 0))
            self.assertIsNone(store.active("sqlite-recovery"))
            self.assertEqual(store.events("sqlite-recovery"), ())
        finally:
            reopened.close()

    def test_committed_release_and_event_chain_survive_close_and_reopen(self):
        proposal = self.add_approved_lesson()
        version = self.store.publish(
            proposal, expected_revision=0, actor_id="publisher",
            idempotency_key="reopen-publish", now=_NOW,
        )
        expected_events = self.store.events("sqlite-recovery")
        self.ledger.close()

        reopened = SQLiteLearningLedger(self.db_path)
        try:
            store = SQLiteLearningPlaybookStore(reopened)
            active = store.active("sqlite-recovery")
            self.assertEqual(active, version)
            self.assertEqual(store.version(version.version_id), version)
            events = store.events("sqlite-recovery")
            self.assertEqual(events, expected_events)
            self.assertEqual(len(events), 1)
            self.assertEqual(events[0]["from_version_id"], None)
            self.assertEqual(events[0]["to_version_id"], version.version_id)
            self.assertEqual(events[0]["snapshot_digest"], version.snapshot_digest)
            self.assertEqual(self._counts(), (1, 1, 1))
        finally:
            reopened.close()


if __name__ == "__main__":
    unittest.main()
