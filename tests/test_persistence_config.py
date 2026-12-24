import unittest

from orchestrator.persistence_config import (
    PersistenceConfigurationError,
    load_persistence_configuration,
)


class PersistenceConfigurationTests(unittest.TestCase):
    def test_defaults_to_single_host_sqlite_without_starting_worker(self):
        config = load_persistence_configuration({})
        self.assertEqual(config.backend, "sqlite")
        self.assertEqual(config.topology, "single_host")
        self.assertFalse(config.worker_enabled)
        self.assertTrue(config.adapter_implemented)
        self.assertTrue(config.runtime_ready)

    def test_rejects_sqlite_for_multi_host_workers(self):
        with self.assertRaisesRegex(PersistenceConfigurationError, "multi-host"):
            load_persistence_configuration({
                "AI_DEV_PERSISTENCE_BACKEND": "sqlite",
                "AI_DEV_WORKER_TOPOLOGY": "multi_host",
            })

    def test_rejects_ephemeral_actions_sqlite_workers(self):
        with self.assertRaisesRegex(PersistenceConfigurationError, "ephemeral"):
            load_persistence_configuration({
                "AI_DEV_PERSISTENCE_BACKEND": "sqlite",
                "AI_DEV_WORKER_ENABLED": "true",
                "GITHUB_ACTIONS": "true",
            })

    def test_rejects_in_memory_sqlite_for_workers(self):
        with self.assertRaisesRegex(PersistenceConfigurationError, "in-memory"):
            load_persistence_configuration({
                "AI_DEV_SQLITE_PATH": ":memory:",
                "AI_DEV_WORKER_ENABLED": "true",
            })

    def test_rejects_unknown_backend(self):
        with self.assertRaisesRegex(PersistenceConfigurationError, "must be sqlite"):
            load_persistence_configuration({"AI_DEV_PERSISTENCE_BACKEND": "mysql"})

    def test_rejects_unknown_topology(self):
        with self.assertRaisesRegex(PersistenceConfigurationError, "single_host"):
            load_persistence_configuration({"AI_DEV_WORKER_TOPOLOGY": "global"})

    def test_rejects_malformed_boolean(self):
        with self.assertRaisesRegex(PersistenceConfigurationError, "boolean"):
            load_persistence_configuration({"AI_DEV_WORKER_ENABLED": "sometimes"})

    def test_postgres_requires_database_url(self):
        with self.assertRaisesRegex(PersistenceConfigurationError, "DATABASE_URL is required"):
            load_persistence_configuration({"AI_DEV_PERSISTENCE_BACKEND": "postgresql"})

    def test_postgres_requires_tls(self):
        with self.assertRaisesRegex(PersistenceConfigurationError, "sslmode"):
            load_persistence_configuration({
                "AI_DEV_PERSISTENCE_BACKEND": "postgresql",
                "DATABASE_URL": "postgresql://user:secret@db.example.test/app",
            })

    def test_postgres_validates_scheme_and_host(self):
        with self.assertRaisesRegex(PersistenceConfigurationError, "must use postgres"):
            load_persistence_configuration({
                "AI_DEV_PERSISTENCE_BACKEND": "postgresql",
                "DATABASE_URL": "https://db.example.test/app?sslmode=require",
            })

    def test_postgres_adapters_exist_but_worker_runtime_is_not_ready(self):
        secret_uri = "postgresql://operator:do-not-print@db.example.test:5432/app?sslmode=verify-full"
        config = load_persistence_configuration({
            "AI_DEV_PERSISTENCE_BACKEND": "postgresql",
            "AI_DEV_WORKER_TOPOLOGY": "multi_host",
            "AI_DEV_WORKER_ENABLED": "true",
            "GITHUB_ACTIONS": "true",
            "DATABASE_URL": secret_uri,
        })
        self.assertEqual(config.database_host, "db.example.test")
        self.assertTrue(config.adapter_implemented)
        self.assertFalse(config.runtime_ready)
        rendered = repr(config) + str(config.public_summary())
        self.assertNotIn("do-not-print", rendered)
        self.assertNotIn(secret_uri, rendered)

    def test_postgres_requires_verify_full_and_rejects_weak_or_duplicate_modes(self):
        invalid_urls = (
            "postgres://db.example.test/app",
            "postgres://db.example.test/app?sslmode=disable",
            "postgres://db.example.test/app?sslmode=allow",
            "postgres://db.example.test/app?sslmode=prefer",
            "postgres://db.example.test/app?sslmode=require",
            "postgres://db.example.test/app?sslmode=verify-ca",
            "postgres://db.example.test/app?sslmode=verify-full&sslmode=disable",
            "postgres://db.example.test/app?%73slmode=verify-full&sslmode=verify-full",
        )
        for database_url in invalid_urls:
            with self.subTest(database_url=database_url):
                with self.assertRaisesRegex(PersistenceConfigurationError, "verify-full"):
                    load_persistence_configuration({
                        "AI_DEV_PERSISTENCE_BACKEND": "postgresql",
                        "DATABASE_URL": database_url,
                    })

    def test_postgres_accepts_only_verify_full(self):
        config = load_persistence_configuration({
            "AI_DEV_PERSISTENCE_BACKEND": "postgresql",
            "DATABASE_URL": "postgres://db.example.test/app?sslmode=verify-full",
        })
        self.assertEqual(config.database_host, "db.example.test")


if __name__ == "__main__":
    unittest.main()
