import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

from orchestrator.free_tier_registry import (
    FreeTierVerificationError, SQLiteFreeTierRegistry,
)


class FreeTierRegistryTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.path = Path(self.temp.name) / "free.sqlite"
        self.now = datetime(2026, 12, 19, 12, tzinfo=timezone.utc)

    def tearDown(self):
        self.temp.cleanup()

    def record(self, registry, status="free", verified=None, recheck=None):
        return registry.record_verification(
            provider_id="provider", model_id="model", status=status,
            verified_at=verified or self.now,
            recheck_after=recheck or self.now + timedelta(days=7),
            source_name="official pricing page", source_url="https://provider.example/pricing",
        )

    def test_current_free_record_is_accepted(self):
        with SQLiteFreeTierRegistry(self.path) as registry:
            self.record(registry)
            self.assertEqual(registry.require_current_free("provider", "model", self.now)["status"], "free")

    def test_expired_unknown_or_not_free_records_fail_closed(self):
        with SQLiteFreeTierRegistry(self.path) as registry:
            self.record(registry, verified=self.now - timedelta(days=2), recheck=self.now - timedelta(days=1))
            with self.assertRaises(FreeTierVerificationError):
                registry.require_current_free("provider", "model", self.now)
            self.record(registry, status="not_free")
            with self.assertRaises(FreeTierVerificationError):
                registry.require_current_free("provider", "model", self.now)

    def test_newest_record_supersedes_old_record(self):
        with SQLiteFreeTierRegistry(self.path) as registry:
            self.record(registry)
            self.record(registry, status="unknown", verified=self.now + timedelta(hours=1))
            with self.assertRaises(FreeTierVerificationError):
                registry.require_current_free("provider", "model", self.now + timedelta(hours=2))

    def test_rejects_bad_source_and_dates(self):
        with SQLiteFreeTierRegistry(self.path) as registry:
            with self.assertRaises(ValueError):
                registry.record_verification(
                    provider_id="p", model_id="m", status="free",
                    verified_at=self.now, recheck_after=self.now,
                    source_name="x", source_url="http://example.com",
                )

    def test_verification_history_is_immutable(self):
        with SQLiteFreeTierRegistry(self.path) as registry:
            self.record(registry)
            import sqlite3
            db = sqlite3.connect(self.path)
            try:
                with self.assertRaises(sqlite3.IntegrityError):
                    db.execute("DELETE FROM free_tier_verifications")
            finally:
                db.close()


    def test_shared_free_tier_registry_behavior_contract(self):
        from storage_contracts import assert_free_tier_registry_contract
        with SQLiteFreeTierRegistry(self.path) as registry:
            assert_free_tier_registry_contract(self, registry, now=self.now)


if __name__ == "__main__":
    unittest.main()
