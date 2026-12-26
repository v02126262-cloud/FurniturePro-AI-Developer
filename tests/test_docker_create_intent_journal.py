import sqlite3
import tempfile
import unittest
from pathlib import Path

from orchestrator.docker_create_intent_journal import (
    DockerCreateIntentError, SQLiteDockerCreateIntentJournal,
    read_docker_create_intents,
)


class SQLiteDockerCreateIntentJournalTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.path = Path(self.temp.name) / "create-intent.sqlite"

    def tearDown(self):
        self.temp.cleanup()

    def test_intent_is_durable_before_any_container_id_exists(self):
        with SQLiteDockerCreateIntentJournal(self.path) as journal:
            intent = journal.begin_create("exec-001", "daemon-A", 1, now_epoch=100)
            self.assertEqual(intent.state, "pending")
            self.assertIsNone(intent.container_id)
            self.assertEqual([e.event_type for e in journal.events("exec-001")], ["create_intent"])

    def test_existing_intent_blocks_every_new_create_attempt(self):
        with SQLiteDockerCreateIntentJournal(self.path) as journal:
            first = journal.begin_create("exec-001", "daemon-A", 1, now_epoch=100)
            self.assertEqual(first.state, "pending")
            for daemon_id, generation in (("daemon-A", 1), ("daemon-B", 1), ("daemon-A", 2)):
                with self.subTest(daemon_id=daemon_id, generation=generation):
                    with self.assertRaises(DockerCreateIntentError):
                        journal.begin_create(
                            "exec-001", daemon_id, generation, now_epoch=101,
                        )
            self.assertEqual(len(journal.events("exec-001")), 1)

    def test_ambiguous_create_survives_reopen_and_can_be_reconciled(self):
        with SQLiteDockerCreateIntentJournal(self.path) as journal:
            journal.begin_create("exec-001", "daemon-A", 3, now_epoch=100)
            journal.mark_ambiguous(
                "exec-001", "daemon-A", 3, now_epoch=101,
                reason="Docker response lost after request dispatch",
            )
        with SQLiteDockerCreateIntentJournal(self.path) as journal:
            intent = journal.get("exec-001")
            self.assertEqual(intent.state, "ambiguous")
            self.assertIsNone(intent.container_id)
            bound = journal.bind_container(
                "exec-001", "daemon-A", 3, "a" * 64, now_epoch=110,
                evidence="daemon_label_reconciliation",
            )
            self.assertEqual(bound.state, "bound")
            self.assertEqual(bound.container_id, "a" * 64)
            self.assertEqual(
                [e.event_type for e in journal.events("exec-001")],
                ["create_intent", "create_ambiguous", "container_bound"],
            )

    def test_create_response_can_bind_exact_id(self):
        with SQLiteDockerCreateIntentJournal(self.path) as journal:
            journal.begin_create("exec-001", "daemon-A", 1, now_epoch=100)
            result = journal.bind_container(
                "exec-001", "daemon-A", 1, "b" * 64, now_epoch=101,
                evidence="create_response",
            )
            self.assertEqual(result.container_id, "b" * 64)

    def test_binding_is_idempotent_but_rebinding_fails(self):
        with SQLiteDockerCreateIntentJournal(self.path) as journal:
            journal.begin_create("exec-001", "daemon-A", 1, now_epoch=100)
            first = journal.bind_container(
                "exec-001", "daemon-A", 1, "c" * 64, now_epoch=101,
                evidence="create_response",
            )
            again = journal.bind_container(
                "exec-001", "daemon-A", 1, "c" * 64, now_epoch=102,
                evidence="daemon_label_reconciliation",
            )
            self.assertEqual(first, again)
            with self.assertRaises(DockerCreateIntentError):
                journal.bind_container(
                    "exec-001", "daemon-A", 1, "d" * 64, now_epoch=103,
                    evidence="create_response",
                )

    def test_cannot_bind_without_intent_or_with_wrong_daemon(self):
        with SQLiteDockerCreateIntentJournal(self.path) as journal:
            with self.assertRaises(DockerCreateIntentError):
                journal.bind_container(
                    "exec-001", "daemon-A", 1, "a" * 64, now_epoch=100,
                    evidence="create_response",
                )
            journal.begin_create("exec-001", "daemon-A", 1, now_epoch=100)
            with self.assertRaises(DockerCreateIntentError):
                journal.bind_container(
                    "exec-001", "daemon-B", 1, "a" * 64, now_epoch=101,
                    evidence="create_response",
                )

    def test_malformed_identity_and_container_ids_are_rejected(self):
        with SQLiteDockerCreateIntentJournal(self.path) as journal:
            for args in (
                ("../bad", "daemon-A", 1, 100),
                ("exec-001", "", 1, 100),
                ("exec-001", "daemon-A", True, 100),
                ("exec-001", "daemon-A", 1, True),
            ):
                with self.subTest(args=args):
                    with self.assertRaises(DockerCreateIntentError):
                        journal.begin_create(args[0], args[1], args[2], now_epoch=args[3])
            journal.begin_create("exec-001", "daemon-A", 1, now_epoch=100)
            for bad_id in ("short", "z" * 64, "--help"):
                with self.subTest(container_id=bad_id):
                    with self.assertRaises(DockerCreateIntentError):
                        journal.bind_container(
                            "exec-001", "daemon-A", 1, bad_id, now_epoch=101,
                            evidence="create_response",
                        )

    def test_invalid_evidence_and_bound_intent_ambiguity_are_rejected(self):
        with SQLiteDockerCreateIntentJournal(self.path) as journal:
            journal.begin_create("exec-001", "daemon-A", 1, now_epoch=100)
            with self.assertRaises(DockerCreateIntentError):
                journal.bind_container(
                    "exec-001", "daemon-A", 1, "a" * 64, now_epoch=101,
                    evidence="label_only",
                )
            with self.assertRaises(DockerCreateIntentError):
                journal.bind_container(
                    "exec-001", "daemon-A", 1, "a" * 64, now_epoch=101,
                    evidence=[],
                )
            journal.bind_container(
                "exec-001", "daemon-A", 1, "a" * 64, now_epoch=101,
                evidence="create_response",
            )
            with self.assertRaises(DockerCreateIntentError):
                journal.mark_ambiguous(
                    "exec-001", "daemon-A", 1, now_epoch=102, reason="late error",
                )

    def test_list_intents_returns_complete_stable_bounded_snapshot(self):
        with SQLiteDockerCreateIntentJournal(self.path) as journal:
            journal.begin_create("exec-b", "daemon-A", 1, now_epoch=200)
            journal.begin_create("exec-a", "daemon-A", 1, now_epoch=100)
            journal.mark_ambiguous(
                "exec-a", "daemon-A", 1, now_epoch=150, reason="lost response",
            )
            rows = journal.list_intents(limit=2)
            self.assertEqual([row.execution_id for row in rows], ["exec-a", "exec-b"])
            self.assertEqual([row.state for row in rows], ["ambiguous", "pending"])
            self.assertIsNone(rows[0].container_id)
            self.assertFalse(journal._db.in_transaction)

    def test_list_intents_fails_closed_when_inventory_exceeds_limit(self):
        with SQLiteDockerCreateIntentJournal(self.path) as journal:
            journal.begin_create("exec-a", "daemon-A", 1, now_epoch=100)
            journal.begin_create("exec-b", "daemon-A", 1, now_epoch=200)
            with self.assertRaisesRegex(DockerCreateIntentError, "exceeded its bound"):
                journal.list_intents(limit=1)
            self.assertFalse(journal._db.in_transaction)
            self.assertEqual(journal.get("exec-a").state, "pending")

    def test_list_intents_rejects_invalid_limits(self):
        with SQLiteDockerCreateIntentJournal(self.path) as journal:
            for limit in (0, -1, 1001, True, 1.5):
                with self.subTest(limit=limit):
                    with self.assertRaises(DockerCreateIntentError):
                        journal.list_intents(limit=limit)

    def test_read_only_inventory_does_not_initialize_missing_schema(self):
        self.path.touch()
        with self.assertRaisesRegex(DockerCreateIntentError, "projection table is missing"):
            read_docker_create_intents(self.path)
        with sqlite3.connect(self.path) as connection:
            tables = connection.execute(
                "SELECT name FROM sqlite_master WHERE type='table'"
            ).fetchall()
        self.assertEqual(tables, [])

    def test_append_only_event_log(self):
        with SQLiteDockerCreateIntentJournal(self.path) as journal:
            journal.begin_create("exec-001", "daemon-A", 1, now_epoch=100)
        with sqlite3.connect(self.path) as db:
            with self.assertRaises(sqlite3.IntegrityError):
                db.execute("UPDATE docker_create_intent_events SET payload_json='{}'")
            with self.assertRaises(sqlite3.IntegrityError):
                db.execute("DELETE FROM docker_create_intent_events")


if __name__ == "__main__":
    unittest.main()
