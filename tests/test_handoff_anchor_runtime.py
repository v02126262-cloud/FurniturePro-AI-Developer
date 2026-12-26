import tempfile
import unittest
from pathlib import Path

from orchestrator.handoff_anchor import (
    AnchorError, AnchorSnapshot, SignedHandoffAnchor, VersionedAnchor,
)
from orchestrator.handoff_anchor_runtime import (
    initialize_handoff_anchor, verify_and_advance_handoff_anchor,
)
from orchestrator.handoff_journal import SQLiteHandoffJournal


class MemoryAnchorStore:
    def __init__(self):
        self.records = {}
        self.counter = 0

    def read(self, journal_id):
        return self.records.get(journal_id)

    def compare_and_swap(self, journal_id, expected_revision, payload):
        current = self.records.get(journal_id)
        actual = current.revision if current else None
        if actual != expected_revision:
            return None
        self.counter += 1
        revision = f'"rev-{self.counter}"'
        self.records[journal_id] = VersionedAnchor(revision, payload)
        return revision


class HandoffAnchorRuntimeTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.db_path = Path(self.temp.name) / "journal.sqlite"
        self.store = MemoryAnchorStore()
        self.anchor = SignedHandoffAnchor(self.store, b"k" * 32)
        self.journal_id = "production-global-journal"
        self.journal = SQLiteHandoffJournal(self.db_path)
        self.journal.record_handoff(
            task_id="task-1", from_agent="orchestrator", to_agent="coordinator",
            phase="intake", artifact_digests=("a" * 64,),
            idempotency_key="handoff-1", occurred_at=100,
        )

    def tearDown(self):
        self.journal.close()
        self.temp.cleanup()

    def append(self, key, digest):
        self.journal.record_handoff(
            task_id="task-1", from_agent="orchestrator", to_agent="specialist",
            phase="implementation", artifact_digests=(digest * 64,),
            idempotency_key=key, occurred_at=101,
        )

    def test_explicit_bootstrap_and_verification(self):
        snapshot = initialize_handoff_anchor(
            self.anchor, self.db_path, self.journal_id,
        )
        self.assertEqual(snapshot.sequence, 1)
        self.assertEqual(
            verify_and_advance_handoff_anchor(
                self.anchor, self.db_path, self.journal_id,
            ),
            snapshot,
        )

    def test_bootstrap_refuses_existing_anchor(self):
        initialize_handoff_anchor(self.anchor, self.db_path, self.journal_id)
        with self.assertRaisesRegex(AnchorError, "already exists"):
            initialize_handoff_anchor(self.anchor, self.db_path, self.journal_id)

    def test_controller_checkpoint_advances_after_new_handoffs(self):
        initial = initialize_handoff_anchor(
            self.anchor, self.db_path, self.journal_id,
        )
        self.append("handoff-2", "b")
        advanced = verify_and_advance_handoff_anchor(
            self.anchor, self.db_path, self.journal_id,
        )
        self.assertEqual(advanced.sequence, initial.sequence + 1)
        self.assertEqual(self.anchor.read_trusted(self.journal_id), advanced)

    def test_local_rollback_is_rejected(self):
        initialize_handoff_anchor(self.anchor, self.db_path, self.journal_id)
        self.journal._db.execute("DROP TRIGGER agent_handoff_events_no_delete")
        self.journal._db.execute("DELETE FROM agent_handoff_events")
        with self.assertRaises(AnchorError):
            verify_and_advance_handoff_anchor(
                self.anchor, self.db_path, self.journal_id,
            )

    def test_tampering_after_anchor_is_rejected(self):
        initialize_handoff_anchor(self.anchor, self.db_path, self.journal_id)
        self.journal._db.execute("DROP TRIGGER agent_handoff_events_no_update")
        self.journal._db.execute(
            "UPDATE agent_handoff_events SET event_hash=? WHERE sequence=1",
            ("f" * 64,),
        )
        with self.assertRaises(AnchorError):
            verify_and_advance_handoff_anchor(
                self.anchor, self.db_path, self.journal_id,
            )

    def test_unanchored_execution_fails_closed(self):
        with self.assertRaisesRegex(AnchorError, "bootstrap"):
            verify_and_advance_handoff_anchor(
                self.anchor, self.db_path, self.journal_id,
            )

    def test_concurrent_external_advance_fails_closed(self):
        initialize_handoff_anchor(self.anchor, self.db_path, self.journal_id)
        self.append("handoff-2", "c")
        original = self.store.compare_and_swap

        def race(journal_id, expected_revision, payload):
            self.store.records[journal_id] = VersionedAnchor('"raced"', b"invalid")
            return None

        self.store.compare_and_swap = race
        with self.assertRaises(AnchorError):
            verify_and_advance_handoff_anchor(
                self.anchor, self.db_path, self.journal_id,
            )
        self.store.compare_and_swap = original


if __name__ == "__main__":
    unittest.main()
