import io
import json
import unittest
from contextlib import redirect_stdout
from os import environ
from unittest.mock import patch

from orchestrator.persistence_config import (
    PersistenceConfigurationError,
    load_persistence_configuration,
    main as persistence_main,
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

    def test_postgres_lockbox_source_does_not_require_parent_database_url(self):
        config = load_persistence_configuration({
            "AI_DEV_PERSISTENCE_BACKEND": "postgresql",
            "AI_DEV_WORKER_TOPOLOGY": "multi_host",
            "AI_DEV_POSTGRES_SECRET_SOURCE": "yandex_lockbox",
            "FURNITUREPRO_YANDEX_LOCKBOX_SECRET_ID": "lockbox-secret-123",
            "FURNITUREPRO_YANDEX_LOCKBOX_VERSION_ID": "lockbox-version-456",
        })
        self.assertEqual(config.database_host, None)
        self.assertIsNone(config.database_url)
        self.assertEqual(config.database_secret_source, "yandex_lockbox")
        self.assertFalse(config.runtime_ready)
        summary = config.public_summary()
        self.assertEqual(summary["database_secret_source"], "yandex_lockbox")
        rendered = repr(config) + str(summary)
        self.assertNotIn("lockbox-secret-123", rendered)
        self.assertNotIn("lockbox-version-456", rendered)

    def test_postgres_lockbox_rejects_direct_credentials_and_fallback_values(self):
        for direct_values in (
            {"DATABASE_URL": "postgresql://worker:secret@db/app?sslmode=verify-full"},
            {"WORKER_DATABASE_URL": "postgresql://worker:secret@db/app?sslmode=verify-full"},
            {"OPENROUTER_API_KEY": "provider-secret"},
        ):
            with self.subTest(direct_values=tuple(direct_values)):
                with self.assertRaisesRegex(PersistenceConfigurationError, "must not be combined"):
                    load_persistence_configuration({
                        "AI_DEV_PERSISTENCE_BACKEND": "postgresql",
                        "AI_DEV_POSTGRES_SECRET_SOURCE": "yandex_lockbox",
                        "FURNITUREPRO_YANDEX_LOCKBOX_SECRET_ID": "lockbox-secret-123",
                        **direct_values,
                    })

    def test_postgres_lockbox_requires_a_valid_secret_id_and_valid_optional_version(self):
        invalid_configurations = (
            {
                "AI_DEV_POSTGRES_SECRET_SOURCE": "yandex_lockbox",
                "FURNITUREPRO_YANDEX_LOCKBOX_SECRET_ID": "../other-secret",
            },
            {
                "AI_DEV_POSTGRES_SECRET_SOURCE": "yandex_lockbox",
                "FURNITUREPRO_YANDEX_LOCKBOX_SECRET_ID": "lockbox-secret-123",
                "FURNITUREPRO_YANDEX_LOCKBOX_VERSION_ID": "../other-version",
            },
            {
                "AI_DEV_POSTGRES_SECRET_SOURCE": "yandex_lockbox",
                "FURNITUREPRO_YANDEX_LOCKBOX_VERSION_ID": "version-without-secret",
            },
        )
        for values in invalid_configurations:
            with self.subTest(values=tuple(values)):
                with self.assertRaises(PersistenceConfigurationError):
                    load_persistence_configuration({
                        "AI_DEV_PERSISTENCE_BACKEND": "postgresql",
                        **values,
                    })

    def test_postgres_lockbox_references_require_explicit_lockbox_source(self):
        with self.assertRaisesRegex(PersistenceConfigurationError, "require AI_DEV_POSTGRES_SECRET_SOURCE"):
            load_persistence_configuration({
                "AI_DEV_PERSISTENCE_BACKEND": "postgresql",
                "FURNITUREPRO_YANDEX_LOCKBOX_SECRET_ID": "lockbox-secret-123",
            })

    def test_postgres_preflight_returns_documented_blocked_exit_code_three(self):
        values = {
            "AI_DEV_PERSISTENCE_BACKEND": "postgresql",
            "AI_DEV_POSTGRES_SECRET_SOURCE": "yandex_lockbox",
            "FURNITUREPRO_YANDEX_LOCKBOX_SECRET_ID": "lockbox-secret-123",
            "FURNITUREPRO_YANDEX_LOCKBOX_VERSION_ID": "lockbox-version-456",
        }
        output = io.StringIO()
        with patch.dict(environ, values, clear=True), redirect_stdout(output):
            exit_code = persistence_main()
        self.assertEqual(exit_code, 3)
        report = json.loads(output.getvalue())
        self.assertFalse(report["ready"])
        self.assertEqual(report["database_secret_source"], "yandex_lockbox")
        self.assertIn("least-privilege", report["blocker"])
        self.assertNotIn("lockbox-secret-123", output.getvalue())
        self.assertNotIn("lockbox-version-456", output.getvalue())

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
