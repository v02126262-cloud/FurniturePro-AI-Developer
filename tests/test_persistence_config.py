import io
import json
import os
import unittest
from contextlib import redirect_stdout
from unittest.mock import patch

from orchestrator.persistence_config import (
    PersistenceConfigurationError,
    load_persistence_configuration,
    main,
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

    def test_postgres_cli_reports_specific_fail_closed_blocker_without_secrets(self):
        secret_uri = "postgresql://operator:do-not-print@db.example.test/app?sslmode=verify-full"
        output = io.StringIO()
        environment = {
            "AI_DEV_PERSISTENCE_BACKEND": "postgresql",
            "AI_DEV_WORKER_TOPOLOGY": "multi_host",
            "AI_DEV_WORKER_ENABLED": "true",
            "GITHUB_ACTIONS": "true",
            "DATABASE_URL": secret_uri,
        }
        with patch.dict(os.environ, environment, clear=True):
            with redirect_stdout(output):
                exit_code = main()

        self.assertEqual(exit_code, 3)
        report = json.loads(output.getvalue())
        self.assertFalse(report["ready"])
        self.assertIn("PostgreSQL", report["blocker"])
        self.assertIn("Keep worker startup disabled", report["blocker"])
        self.assertNotIn("selected SQLite", report["blocker"])
        self.assertNotIn("do-not-print", output.getvalue())
        self.assertNotIn(secret_uri, output.getvalue())
    def test_sqlite_readiness_cli_returns_zero(self):
        output = io.StringIO()
        with patch.dict(os.environ, {}, clear=True), redirect_stdout(output):
            self.assertEqual(main(), 0)
        self.assertTrue(json.loads(output.getvalue())["ready"])

    def test_postgres_accepts_certificate_verifying_tls_modes(self):
        for mode in ("verify-ca", "verify-full"):
            with self.subTest(mode=mode):
                config = load_persistence_configuration({
                    "AI_DEV_PERSISTENCE_BACKEND": "postgresql",
                    "DATABASE_URL": f"postgres://db.example.test/app?sslmode={mode}",
                })
                self.assertEqual(config.database_host, "db.example.test")

    def test_postgres_rejects_tls_without_certificate_verification(self):
        with self.assertRaisesRegex(PersistenceConfigurationError, "authenticate the server certificate"):
            load_persistence_configuration({
                "AI_DEV_PERSISTENCE_BACKEND": "postgresql",
                "DATABASE_URL": "postgres://db.example.test/app?sslmode=require",
            })


if __name__ == "__main__":
    unittest.main()
