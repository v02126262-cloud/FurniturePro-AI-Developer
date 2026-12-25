import hashlib
import hmac
import io
import json
import multiprocessing
import os
import shutil
import sqlite3
import tempfile
import unittest

from orchestrator.anchor_service import AnchorServiceApp, AnchorServiceConfig, AnchorServiceError



def _process_conditional_put(db_path, token, key, payload, start_event, result_queue):
    app = AnchorServiceApp(AnchorServiceConfig(
        database_path=db_path,
        bearer_tokens={token: frozenset({"journal-1"})},
        verification_keys={"journal-1": {"key-1": key}},
    ))
    start_event.wait(5)
    environ = {
        "REQUEST_METHOD": "PUT",
        "PATH_INFO": "/v1/anchors/journal-1",
        "HTTP_AUTHORIZATION": f"Bearer {token}",
        "CONTENT_LENGTH": str(len(payload)),
        "HTTP_IF_MATCH": '"rev-1"',
        "wsgi.input": io.BytesIO(payload),
    }
    captured = {}

    def start_response(status, headers):
        captured["status"] = status

    b"".join(app(environ, start_response))
    result_queue.put(captured.get("status", "missing status"))


class AnchorServiceTests(unittest.TestCase):
    def test_rejects_ephemeral_in_memory_database(self):
        with self.assertRaisesRegex(AnchorServiceError, "durable file"):
            AnchorServiceApp(AnchorServiceConfig(
                database_path=":memory:",
                bearer_tokens={"token": frozenset({"journal-1"})},
                verification_keys={"journal-1": {"key-1": b"k" * 32}},
            ))

    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.db_path = os.path.join(self.temp.name, "anchor.sqlite3")
        self.token = "runtime-service-token-0123456789"
        self.key = b"k" * 32
        self.app = AnchorServiceApp(AnchorServiceConfig(
            database_path=self.db_path,
            bearer_tokens={self.token: frozenset({"journal-1"})},
            verification_keys={"journal-1": {"key-1": self.key}},
        ))

    def tearDown(self):
        self.temp.cleanup()

    def test_rejects_short_bearer_tokens(self):
        with self.assertRaisesRegex(AnchorServiceError, "32..4096"):
            AnchorServiceApp(AnchorServiceConfig(
                database_path=self.db_path,
                bearer_tokens={"short-token": frozenset({"journal-1"})},
                verification_keys={"journal-1": {"key-1": self.key}},
            ))

    def checkpoint(self, sequence, last_hash):
        body = {
            "format": "furniturepro-handoff-anchor-v1",
            "journal_id": "journal-1",
            "sequence": sequence,
            "last_hash": last_hash,
        }
        signed = {"key_id": "key-1", "body": body}
        signature = hmac.new(
            self.key,
            json.dumps(signed, sort_keys=True, separators=(",", ":"), ensure_ascii=True).encode(),
            hashlib.sha256,
        ).hexdigest()
        return json.dumps(
            {"key_id": "key-1", "body": body, "hmac_sha256": signature},
            sort_keys=True, separators=(",", ":"), ensure_ascii=True,
        ).encode()

    def request(self, method, *, payload=b"", headers=None, path="/v1/anchors/journal-1"):
        headers = headers or {}
        environ = {
            "REQUEST_METHOD": method,
            "PATH_INFO": path,
            "HTTP_AUTHORIZATION": f"Bearer {self.token}",
            "CONTENT_LENGTH": str(len(payload)) if method == "PUT" else "",
            "wsgi.input": io.BytesIO(payload),
        }
        for name, value in headers.items():
            environ["HTTP_" + name.upper().replace("-", "_")] = value
        captured = {}

        def start_response(status, response_headers):
            captured["status"] = status
            captured["headers"] = dict(response_headers)

        body = b"".join(self.app(environ, start_response))
        return captured["status"], captured["headers"], body

    def test_missing_anchor_returns_404(self):
        status, _, body = self.request("GET")
        self.assertEqual(status, "404 Not Found")
        self.assertEqual(body, b"")

    def test_create_requires_if_none_match_and_returns_strong_etag(self):
        payload = self.checkpoint(0, "0" * 64)
        status, _, _ = self.request("PUT", payload=payload)
        self.assertEqual(status, "412 Precondition Failed")

        status, headers, _ = self.request(
            "PUT", payload=payload, headers={"If-None-Match": "*"},
        )
        self.assertEqual(status, "204 No Content")
        self.assertEqual(headers["ETag"], '"rev-1"')
        self.assertNotIn("Content-Length", headers)

        status, get_headers, body = self.request("GET")
        self.assertEqual(status, "200 OK")
        self.assertEqual(body, payload)
        self.assertEqual(get_headers["ETag"], '"rev-1"')

    def test_update_requires_current_etag_and_advances_revision(self):
        first = self.checkpoint(0, "0" * 64)
        self.request("PUT", payload=first, headers={"If-None-Match": "*"})
        second = self.checkpoint(1, "1" * 64)

        status, _, _ = self.request(
            "PUT", payload=second, headers={"If-Match": '"rev-99"'},
        )
        self.assertEqual(status, "412 Precondition Failed")

        status, headers, _ = self.request(
            "PUT", payload=second, headers={"If-Match": '"rev-1"'},
        )
        self.assertEqual(status, "204 No Content")
        self.assertEqual(headers["ETag"], '"rev-2"')

    def test_rejects_bad_signature(self):
        payload = self.checkpoint(0, "0" * 64)
        altered = payload.replace(b'"sequence":0', b'"sequence":1')
        status, _, _ = self.request(
            "PUT", payload=altered, headers={"If-None-Match": "*"},
        )
        self.assertEqual(status, "400 Bad Request")

    def test_rejects_unknown_key_id_and_duplicate_json_keys(self):
        payload = self.checkpoint(0, "0" * 64)
        unknown = payload.replace(b'"key-1"', b'"missing-key"')
        status, _, _ = self.request(
            "PUT", payload=unknown, headers={"If-None-Match": "*"},
        )
        self.assertEqual(status, "400 Bad Request")

        duplicate = payload.replace(
            b'"key_id":"key-1"',
            b'"key_id":"key-1","key_id":"key-1"',
        )
        status, _, _ = self.request(
            "PUT", payload=duplicate, headers={"If-None-Match": "*"},
        )
        self.assertEqual(status, "400 Bad Request")

    def test_rejects_rollback_and_same_sequence_fork(self):
        first = self.checkpoint(4, "4" * 64)
        self.request("PUT", payload=first, headers={"If-None-Match": "*"})
        rollback = self.checkpoint(3, "3" * 64)
        status, _, _ = self.request(
            "PUT", payload=rollback, headers={"If-Match": '"rev-1"'},
        )
        self.assertEqual(status, "409 Conflict")
        fork = self.checkpoint(4, "f" * 64)
        status, _, _ = self.request(
            "PUT", payload=fork, headers={"If-Match": '"rev-1"'},
        )
        self.assertEqual(status, "409 Conflict")

    def test_stale_writer_loses_compare_and_swap(self):
        first = self.checkpoint(0, "0" * 64)
        self.request("PUT", payload=first, headers={"If-None-Match": "*"})
        writer_a = self.checkpoint(1, "1" * 64)
        writer_b = self.checkpoint(1, "2" * 64)
        status_a, _, _ = self.request(
            "PUT", payload=writer_a, headers={"If-Match": '"rev-1"'},
        )
        status_b, _, _ = self.request(
            "PUT", payload=writer_b, headers={"If-Match": '"rev-1"'},
        )
        self.assertEqual(status_a, "204 No Content")
        self.assertEqual(status_b, "412 Precondition Failed")


    def test_multiprocess_compare_and_swap_allows_only_one_writer(self):
        initial = self.checkpoint(0, "0" * 64)
        self.request("PUT", payload=initial, headers={"If-None-Match": "*"})
        payload_a = self.checkpoint(1, "1" * 64)
        payload_b = self.checkpoint(1, "2" * 64)

        context = multiprocessing.get_context("spawn")
        start_event = context.Event()
        result_queue = context.Queue()
        processes = [
            context.Process(
                target=_process_conditional_put,
                args=(self.db_path, self.token, self.key, payload, start_event, result_queue),
            )
            for payload in (payload_a, payload_b)
        ]
        for process in processes:
            process.start()
        start_event.set()
        statuses = [result_queue.get(timeout=10) for _ in processes]
        for process in processes:
            process.join(timeout=10)
            if process.is_alive():
                process.terminate()
                process.join()
            self.assertEqual(process.exitcode, 0)
        self.assertCountEqual(statuses, ["204 No Content", "412 Precondition Failed"])

        status, headers, body = self.request("GET")
        self.assertEqual(status, "200 OK")
        self.assertEqual(headers["ETag"], '"rev-2"')
        self.assertIn(body, (payload_a, payload_b))

    def test_sqlite_online_backup_restore_preserves_anchor_and_history(self):
        first = self.checkpoint(0, "0" * 64)
        self.request("PUT", payload=first, headers={"If-None-Match": "*"})
        second = self.checkpoint(1, "1" * 64)
        self.request("PUT", payload=second, headers={"If-Match": '"rev-1"'})

        backup_path = os.path.join(self.temp.name, "anchor-backup.sqlite3")
        restored_path = os.path.join(self.temp.name, "anchor-restored.sqlite3")
        with sqlite3.connect(self.db_path) as source, sqlite3.connect(backup_path) as backup:
            source.backup(backup)
        shutil.copy2(backup_path, restored_path)

        restored_app = AnchorServiceApp(AnchorServiceConfig(
            database_path=restored_path,
            bearer_tokens={self.token: frozenset({"journal-1"})},
            verification_keys={"journal-1": {"key-1": self.key}},
        ))
        environ = {
            "REQUEST_METHOD": "GET",
            "PATH_INFO": "/v1/anchors/journal-1",
            "HTTP_AUTHORIZATION": f"Bearer {self.token}",
            "wsgi.input": io.BytesIO(),
        }
        captured = {}

        def start_response(status, headers):
            captured["status"] = status
            captured["headers"] = dict(headers)

        body = b"".join(restored_app(environ, start_response))
        self.assertEqual(captured["status"], "200 OK")
        self.assertEqual(captured["headers"]["ETag"], '"rev-2"')
        self.assertEqual(body, second)
        with sqlite3.connect(restored_path) as db:
            rows = db.execute(
                "SELECT revision, sequence FROM anchor_history ORDER BY revision"
            ).fetchall()
        self.assertEqual(rows, [(1, 0), (2, 1)])


    def test_service_restart_and_lost_response_reconcile_via_get(self):
        payload = self.checkpoint(0, "0" * 64)
        # Simulate the write being committed while the HTTP response is discarded.
        environ = {
            "REQUEST_METHOD": "PUT",
            "PATH_INFO": "/v1/anchors/journal-1",
            "HTTP_AUTHORIZATION": f"Bearer {self.token}",
            "CONTENT_LENGTH": str(len(payload)),
            "HTTP_IF_NONE_MATCH": "*",
            "wsgi.input": io.BytesIO(payload),
        }

        def discard_response(status, headers):
            pass

        b"".join(self.app(environ, discard_response))
        restarted = AnchorServiceApp(AnchorServiceConfig(
            database_path=self.db_path,
            bearer_tokens={self.token: frozenset({"journal-1"})},
            verification_keys={"journal-1": {"key-1": self.key}},
        ))
        get_environ = {
            "REQUEST_METHOD": "GET",
            "PATH_INFO": "/v1/anchors/journal-1",
            "HTTP_AUTHORIZATION": f"Bearer {self.token}",
            "wsgi.input": io.BytesIO(),
        }
        captured = {}

        def start_response(status, headers):
            captured["status"] = status
            captured["headers"] = dict(headers)

        body = b"".join(restarted(get_environ, start_response))
        self.assertEqual(captured["status"], "200 OK")
        self.assertEqual(captured["headers"]["ETag"], '"rev-1"')
        self.assertEqual(body, payload)

    def test_key_rotation_accepts_old_and_new_key_ids(self):
        old_payload = self.checkpoint(0, "0" * 64)
        new_key = b"n" * 32
        new_body = {
            "format": "furniturepro-handoff-anchor-v1",
            "journal_id": "journal-1",
            "sequence": 1,
            "last_hash": "1" * 64,
        }
        signed = {"key_id": "key-2", "body": new_body}
        signature = hmac.new(
            new_key,
            json.dumps(signed, sort_keys=True, separators=(",", ":"), ensure_ascii=True).encode(),
            hashlib.sha256,
        ).hexdigest()
        new_payload = json.dumps(
            {"key_id": "key-2", "body": new_body, "hmac_sha256": signature},
            sort_keys=True, separators=(",", ":"), ensure_ascii=True,
        ).encode()
        rotating = AnchorServiceApp(AnchorServiceConfig(
            database_path=self.db_path,
            bearer_tokens={self.token: frozenset({"journal-1"})},
            verification_keys={"journal-1": {"key-1": self.key, "key-2": new_key}},
        ))
        status, _, _ = self.request(
            "PUT", payload=old_payload, headers={"If-None-Match": "*"},
        )
        self.assertEqual(status, "204 No Content")
        environ = {
            "REQUEST_METHOD": "PUT",
            "PATH_INFO": "/v1/anchors/journal-1",
            "HTTP_AUTHORIZATION": f"Bearer {self.token}",
            "CONTENT_LENGTH": str(len(new_payload)),
            "HTTP_IF_MATCH": '"rev-1"',
            "wsgi.input": io.BytesIO(new_payload),
        }
        captured = {}

        def start_response(status, headers):
            captured["status"] = status
            captured["headers"] = dict(headers)

        b"".join(rotating(environ, start_response))
        self.assertEqual(captured["status"], "204 No Content")
        self.assertEqual(captured["headers"]["ETag"], '"rev-2"')

    def test_authorization_is_scoped_to_journal(self):
        environ = {
            "REQUEST_METHOD": "GET",
            "PATH_INFO": "/v1/anchors/journal-2",
            "HTTP_AUTHORIZATION": f"Bearer {self.token}",
            "wsgi.input": io.BytesIO(),
        }
        captured = {}

        def start_response(status, headers):
            captured["status"] = status

        b"".join(self.app(environ, start_response))
        self.assertEqual(captured["status"], "403 Forbidden")

    def test_history_is_append_only(self):
        first = self.checkpoint(0, "0" * 64)
        self.request("PUT", payload=first, headers={"If-None-Match": "*"})
        with sqlite3.connect(self.db_path) as db:
            with self.assertRaises(sqlite3.IntegrityError):
                db.execute("DELETE FROM anchor_history WHERE journal_id = 'journal-1'")
            db.rollback()
            count = db.execute(
                "SELECT COUNT(*) FROM anchor_history WHERE journal_id = 'journal-1'"
            ).fetchone()[0]
        self.assertEqual(count, 1)

    def test_oversized_and_missing_body_are_rejected(self):
        status, _, _ = self.request("PUT", payload=b"x" * 4097,
                                    headers={"If-None-Match": "*"})
        self.assertEqual(status, "413 Content Too Large")

        environ = {
            "REQUEST_METHOD": "PUT",
            "PATH_INFO": "/v1/anchors/journal-1",
            "HTTP_AUTHORIZATION": f"Bearer {self.token}",
            "CONTENT_LENGTH": "10",
            "HTTP_IF_NONE_MATCH": "*",
            "wsgi.input": io.BytesIO(b"short"),
        }
        captured = {}

        def start_response(status, headers):
            captured["status"] = status

        b"".join(self.app(environ, start_response))
        self.assertEqual(captured["status"], "400 Bad Request")


if __name__ == "__main__":
    unittest.main()
