import unittest

from orchestrator.handoff_anchor import (
    AnchorError, AnchorSnapshot, SignedHandoffAnchor, VersionedAnchor,
)


class MemoryAnchorStore:
    """Test double for an independently hosted CAS store."""

    def __init__(self):
        self.records = {}
        self.counter = 0

    def read(self, journal_id):
        return self.records.get(journal_id)

    def compare_and_swap(self, journal_id, expected_revision, payload):
        current = self.records.get(journal_id)
        actual_revision = current.revision if current else None
        if actual_revision != expected_revision:
            return None
        self.counter += 1
        revision = f"revision-{self.counter}"
        self.records[journal_id] = VersionedAnchor(revision, payload)
        return revision


class SignedHandoffAnchorTests(unittest.TestCase):
    def setUp(self):
        self.store = MemoryAnchorStore()
        self.anchor = SignedHandoffAnchor(self.store, b"k" * 32)
        self.initial = AnchorSnapshot(4, "a" * 64, "production-run-journal")

    def test_first_checkpoint_is_created_and_verified(self):
        revision = self.anchor.advance(self.initial)
        self.assertEqual(revision, "revision-1")
        self.assertEqual(self.anchor.verify(self.initial), self.initial)

    def test_monotonic_checkpoint_advance(self):
        self.anchor.advance(self.initial)
        later = AnchorSnapshot(5, "b" * 64, self.initial.journal_id)
        self.assertEqual(self.anchor.verify(later, checkpoint_at_sequence=self.initial), self.initial)
        self.assertEqual(self.anchor.advance(later, checkpoint_at_sequence=self.initial), "revision-2")
        self.assertEqual(self.anchor.verify(later), later)

    def test_refuses_advance_without_proof_of_old_anchored_prefix(self):
        self.anchor.advance(self.initial)
        later = AnchorSnapshot(5, "b" * 64, self.initial.journal_id)
        with self.assertRaisesRegex(AnchorError, "does not prove"):
            self.anchor.verify(later)
        with self.assertRaisesRegex(AnchorError, "does not prove"):
            self.anchor.advance(later)

    def test_rejects_local_rollback(self):
        self.anchor.advance(self.initial)
        older = AnchorSnapshot(3, "c" * 64, self.initial.journal_id)
        with self.assertRaisesRegex(AnchorError, "rollback"):
            self.anchor.verify(older)
        with self.assertRaisesRegex(AnchorError, "backwards"):
            self.anchor.advance(older)

    def test_rejects_same_sequence_fork(self):
        self.anchor.advance(self.initial)
        fork = AnchorSnapshot(4, "d" * 64, self.initial.journal_id)
        with self.assertRaisesRegex(AnchorError, "fork"):
            self.anchor.verify(fork)
        with self.assertRaisesRegex(AnchorError, "same sequence"):
            self.anchor.advance(fork)

    def test_rejects_tampered_signature(self):
        self.anchor.advance(self.initial)
        stored = self.store.read(self.initial.journal_id)
        tampered = stored.payload.replace(b'"last_hash":"', b'"last_hash":"f', 1)
        self.store.records[self.initial.journal_id] = VersionedAnchor(
            stored.revision, tampered
        )
        with self.assertRaisesRegex(AnchorError, "authentication"):
            self.anchor.verify(self.initial)

    def test_rejects_wrong_key(self):
        self.anchor.advance(self.initial)
        other = SignedHandoffAnchor(self.store, b"x" * 32)
        with self.assertRaisesRegex(AnchorError, "authentication"):
            other.verify(self.initial)

    def test_compare_and_swap_race_fails_closed(self):
        class RacingStore(MemoryAnchorStore):
            def compare_and_swap(inner, journal_id, expected_revision, payload):
                inner.records[journal_id] = VersionedAnchor("raced", b"changed")
                return None

        racing = RacingStore()
        coordinator = SignedHandoffAnchor(racing, b"k" * 32)
        with self.assertRaisesRegex(AnchorError, "concurrently"):
            coordinator.advance(self.initial)

    def test_invalid_key_and_snapshot_are_rejected(self):
        with self.assertRaises(AnchorError):
            SignedHandoffAnchor(self.store, b"short")
        with self.assertRaises(AnchorError):
            self.anchor.advance(AnchorSnapshot(True, "a" * 64, "production-run-journal"))
        with self.assertRaises(AnchorError):
            self.anchor.advance(AnchorSnapshot(1, "A" * 64, "production-run-journal"))

    def test_missing_anchor_is_explicitly_unanchored(self):
        self.assertIsNone(self.anchor.verify(self.initial))


if __name__ == "__main__":
    unittest.main()
