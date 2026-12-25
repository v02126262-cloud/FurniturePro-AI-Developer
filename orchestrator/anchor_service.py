"""Reference WSGI service for independently storing signed handoff checkpoints.

This is a deployable reference implementation, not a production hosting setup.
Credentials and per-journal HMAC verification keys are injected at runtime.
"""
from __future__ import annotations

from collections.abc import Mapping
from contextlib import closing
import hashlib
import hmac
import json
import re
import sqlite3
import time
from dataclasses import dataclass

_FORMAT = "furniturepro-handoff-anchor-v1"
_PREFIX = "/v1/anchors/"
_MAX_BODY = 4096
_DIGEST = re.compile(r"^[0-9a-f]{64}$")
_JOURNAL = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$")


class AnchorServiceError(ValueError):
    """Invalid service configuration or checkpoint representation."""


@dataclass(frozen=True)
class AnchorServiceConfig:
    database_path: str
    # bearer token -> journal IDs it may access
    bearer_tokens: Mapping[str, frozenset[str]]
    # journal ID -> key ID -> HMAC-SHA256 key bytes
    verification_keys: Mapping[str, Mapping[str, bytes]]


def _canonical(value: object) -> bytes:
    return json.dumps(
        value, ensure_ascii=True, sort_keys=True, separators=(",", ":"), allow_nan=False
    ).encode("utf-8")


def _unique_object(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate JSON key")
        result[key] = value
    return result


def _verify_checkpoint(
    payload: bytes, journal_id: str, keys: Mapping[str, bytes]
) -> tuple[int, str]:
    if not isinstance(payload, bytes) or not 1 <= len(payload) <= _MAX_BODY:
        raise AnchorServiceError("checkpoint payload must be 1..4096 bytes")
    try:
        envelope = json.loads(payload, object_pairs_hook=_unique_object)
        if not isinstance(envelope, dict):
            raise ValueError("envelope must be an object")
        body = envelope["body"]
        signature = envelope["hmac_sha256"]
        if not isinstance(body, dict) or set(body) != {
            "format", "journal_id", "sequence", "last_hash"
        }:
            raise ValueError("invalid checkpoint body")
        if body["format"] != _FORMAT or body["journal_id"] != journal_id:
            raise ValueError("checkpoint identity mismatch")
        if set(envelope) == {"body", "hmac_sha256"}:
            # Backward compatibility for pre-key-ID envelopes.
            candidates = tuple(keys.values())
            signed = body
        elif set(envelope) == {"key_id", "body", "hmac_sha256"}:
            key_id = envelope["key_id"]
            if not isinstance(key_id, str) or key_id not in keys:
                raise ValueError("unknown key ID")
            candidates = (keys[key_id],)
            signed = {"key_id": key_id, "body": body}
        else:
            raise ValueError("unexpected envelope fields")
        if not isinstance(signature, str) or not re.fullmatch(r"[0-9a-f]{64}", signature):
            raise ValueError("invalid signature encoding")
        valid = False
        for key in candidates:
            expected = hmac.new(key, _canonical(signed), hashlib.sha256).hexdigest()
            valid = hmac.compare_digest(signature, expected) or valid
        if not valid:
            raise ValueError("signature verification failed")
        sequence = body["sequence"]
        last_hash = body["last_hash"]
        if isinstance(sequence, bool) or not isinstance(sequence, int) or sequence < 0:
            raise ValueError("invalid sequence")
        if not isinstance(last_hash, str) or not _DIGEST.fullmatch(last_hash):
            raise ValueError("invalid journal hash")
        return sequence, last_hash
    except (KeyError, TypeError, ValueError, json.JSONDecodeError) as exc:
        raise AnchorServiceError("invalid or unauthenticated checkpoint") from exc


class AnchorServiceApp:
    """Small WSGI application with SQLite transactions and strong ETag CAS."""

    def __init__(self, config: AnchorServiceConfig):
        if not isinstance(config, AnchorServiceConfig):
            raise AnchorServiceError("explicit AnchorServiceConfig is required")
        if not isinstance(config.database_path, str) or not config.database_path.strip():
            raise AnchorServiceError("database_path must be non-empty")
        if config.database_path.strip() == ":memory:":
            raise AnchorServiceError("database_path must name a durable file; :memory: is not supported")
        if not isinstance(config.bearer_tokens, Mapping) or not config.bearer_tokens:
            raise AnchorServiceError("at least one runtime bearer token is required")
        if not isinstance(config.verification_keys, Mapping):
            raise AnchorServiceError("verification_keys must be a mapping")
        self._db_path = config.database_path
        self._tokens: dict[str, frozenset[str]] = {}
        for token, journal_ids in config.bearer_tokens.items():
            if not isinstance(token, str) or not token:
                raise AnchorServiceError("invalid bearer token configuration")
            token_bytes = token.encode("utf-8")
            if (len(token_bytes) < 32 or len(token_bytes) > 4096
                    or any(ord(ch) <= 32 or ord(ch) == 127 for ch in token)):
                raise AnchorServiceError(
                    "bearer tokens must contain 32..4096 UTF-8 bytes and no control characters"
                )
            if not isinstance(journal_ids, (set, frozenset)) or not journal_ids:
                raise AnchorServiceError("each token needs an explicit journal allowlist")
            if any(not isinstance(item, str) or not _JOURNAL.fullmatch(item) for item in journal_ids):
                raise AnchorServiceError("invalid journal allowlist entry")
            self._tokens[token] = frozenset(journal_ids)
        self._keys: dict[str, dict[str, bytes]] = {}
        for journal_id, key_map in config.verification_keys.items():
            if not isinstance(journal_id, str) or not _JOURNAL.fullmatch(journal_id):
                raise AnchorServiceError("invalid verification-key journal ID")
            if not isinstance(key_map, Mapping) or not 1 <= len(key_map) <= 16:
                raise AnchorServiceError("each journal needs 1..16 verification keys")
            copied: dict[str, bytes] = {}
            for key_id, key in key_map.items():
                if (not isinstance(key_id, str)
                        or not re.fullmatch(r"[A-Za-z0-9._-]{1,64}", key_id)
                        or not isinstance(key, bytes) or len(key) < 32):
                    raise AnchorServiceError("invalid verification key entry")
                copied[key_id] = key
            self._keys[journal_id] = copied
        if not self._keys:
            raise AnchorServiceError("at least one journal verification key is required")
        self._initialize_database()

    def _connect(self) -> sqlite3.Connection:
        connection = sqlite3.connect(self._db_path, timeout=5.0, isolation_level=None)
        connection.execute("PRAGMA busy_timeout=5000")
        connection.execute("PRAGMA foreign_keys=ON")
        connection.execute("PRAGMA synchronous=FULL")
        return connection

    def _initialize_database(self) -> None:
        with closing(self._connect()) as db:
            db.execute("PRAGMA journal_mode=WAL")
            db.execute("""
                CREATE TABLE IF NOT EXISTS anchor_records (
                    journal_id TEXT PRIMARY KEY,
                    sequence INTEGER NOT NULL CHECK(sequence >= 0),
                    last_hash TEXT NOT NULL CHECK(length(last_hash) = 64),
                    payload BLOB NOT NULL CHECK(length(payload) BETWEEN 1 AND 4096),
                    revision INTEGER NOT NULL CHECK(revision > 0),
                    updated_at INTEGER NOT NULL
                )
            """)
            db.execute("""
                CREATE TABLE IF NOT EXISTS anchor_history (
                    journal_id TEXT NOT NULL,
                    revision INTEGER NOT NULL,
                    sequence INTEGER NOT NULL,
                    last_hash TEXT NOT NULL,
                    payload_sha256 TEXT NOT NULL,
                    recorded_at INTEGER NOT NULL,
                    PRIMARY KEY(journal_id, revision)
                )
            """)
            db.execute("""
                CREATE TRIGGER IF NOT EXISTS anchor_history_no_update
                BEFORE UPDATE ON anchor_history BEGIN
                    SELECT RAISE(ABORT, 'anchor history is append-only');
                END
            """)
            db.execute("""
                CREATE TRIGGER IF NOT EXISTS anchor_history_no_delete
                BEFORE DELETE ON anchor_history BEGIN
                    SELECT RAISE(ABORT, 'anchor history is append-only');
                END
            """)

    def _authorized(self, token: str, journal_id: str) -> bool:
        authorized = False
        for candidate, allowed in self._tokens.items():
            match = hmac.compare_digest(token.encode(), candidate.encode())
            authorized = (match and journal_id in allowed) or authorized
        return authorized

    @staticmethod
    def _response(start_response, status: str, body: bytes = b"", headers=None):
        output_headers = [
            ("Cache-Control", "no-store"),
            ("X-Content-Type-Options", "nosniff"),
        ]
        if not status.startswith("204 "):
            output_headers.append(("Content-Length", str(len(body))))
        if headers:
            output_headers.extend(headers)
        if body:
            output_headers.append(("Content-Type", "application/octet-stream"))
        start_response(status, output_headers)
        return [body]

    def __call__(self, environ, start_response):
        method = environ.get("REQUEST_METHOD", "")
        path = environ.get("PATH_INFO", "")
        if not isinstance(path, str) or not path.startswith(_PREFIX):
            return self._response(start_response, "404 Not Found")
        journal_id = path[len(_PREFIX):]
        if "/" in journal_id or not _JOURNAL.fullmatch(journal_id):
            return self._response(start_response, "404 Not Found")
        authorization = environ.get("HTTP_AUTHORIZATION", "")
        if not isinstance(authorization, str) or not authorization.startswith("Bearer "):
            return self._response(start_response, "401 Unauthorized")
        token = authorization[7:]
        if not self._authorized(token, journal_id):
            return self._response(start_response, "403 Forbidden")
        keys = self._keys.get(journal_id)
        if keys is None:
            return self._response(start_response, "404 Not Found")
        if method == "GET":
            return self._get(journal_id, start_response)
        if method == "PUT":
            return self._put(journal_id, environ, start_response, keys)
        return self._response(start_response, "405 Method Not Allowed", headers=[("Allow", "GET, PUT")])

    def _get(self, journal_id: str, start_response):
        with closing(self._connect()) as db:
            row = db.execute(
                "SELECT payload, revision FROM anchor_records WHERE journal_id = ?",
                (journal_id,),
            ).fetchone()
        if row is None:
            return self._response(start_response, "404 Not Found")
        payload, revision = row
        return self._response(
            start_response, "200 OK", bytes(payload),
            headers=[("ETag", f'"rev-{revision}"')],
        )

    def _put(self, journal_id: str, environ, start_response, keys):
        raw_length = environ.get("CONTENT_LENGTH", "")
        if not isinstance(raw_length, str) or not raw_length.isascii() or not raw_length.isdigit():
            return self._response(start_response, "411 Length Required")
        if len(raw_length) > 10:
            return self._response(start_response, "413 Content Too Large")
        length = int(raw_length)
        if not 1 <= length <= _MAX_BODY:
            return self._response(start_response, "413 Content Too Large")
        stream = environ.get("wsgi.input")
        try:
            payload = stream.read(length)
        except (AttributeError, OSError):
            return self._response(start_response, "400 Bad Request")
        if not isinstance(payload, bytes) or len(payload) != length:
            return self._response(start_response, "400 Bad Request")
        try:
            sequence, last_hash = _verify_checkpoint(payload, journal_id, keys)
        except AnchorServiceError:
            return self._response(start_response, "400 Bad Request")

        if_none_match = environ.get("HTTP_IF_NONE_MATCH")
        if_match = environ.get("HTTP_IF_MATCH")
        if if_none_match not in (None, "*"):
            return self._response(start_response, "400 Bad Request")
        if if_match is not None and (
            not isinstance(if_match, str)
            or not re.fullmatch(r'"rev-[1-9][0-9]{0,18}"', if_match)
        ):
            return self._response(start_response, "400 Bad Request")
        if if_none_match is not None and if_match is not None:
            return self._response(start_response, "400 Bad Request")

        try:
            with closing(self._connect()) as db:
                db.execute("BEGIN IMMEDIATE")
                row = db.execute(
                    "SELECT sequence, last_hash, payload, revision FROM anchor_records WHERE journal_id = ?",
                    (journal_id,),
                ).fetchone()
                if row is None:
                    if if_none_match != "*":
                        db.rollback()
                        return self._response(start_response, "412 Precondition Failed")
                    revision = 1
                    db.execute(
                        "INSERT INTO anchor_records VALUES (?, ?, ?, ?, ?, ?)",
                        (journal_id, sequence, last_hash, payload, revision, int(time.time())),
                    )
                else:
                    old_sequence, old_hash, old_payload, old_revision = row
                    current_etag = f'"rev-{old_revision}"'
                    if if_match != current_etag or if_none_match is not None:
                        db.rollback()
                        return self._response(start_response, "412 Precondition Failed")
                    if sequence < old_sequence or (sequence == old_sequence and last_hash != old_hash):
                        db.rollback()
                        return self._response(start_response, "409 Conflict")
                    if payload == bytes(old_payload):
                        db.commit()
                        return self._response(
                            start_response, "204 No Content",
                            headers=[("ETag", current_etag)],
                        )
                    revision = old_revision + 1
                    db.execute(
                        """UPDATE anchor_records
                           SET sequence=?, last_hash=?, payload=?, revision=?, updated_at=?
                           WHERE journal_id=?""",
                        (sequence, last_hash, payload, revision, int(time.time()), journal_id),
                    )
                db.execute(
                    """INSERT INTO anchor_history
                       (journal_id, revision, sequence, last_hash, payload_sha256, recorded_at)
                       VALUES (?, ?, ?, ?, ?, ?)""",
                    (journal_id, revision, sequence, last_hash,
                     hashlib.sha256(payload).hexdigest(), int(time.time())),
                )
                db.commit()
        except sqlite3.Error:
            return self._response(start_response, "503 Service Unavailable")
        return self._response(
            start_response, "204 No Content", headers=[("ETag", f'"rev-{revision}"')],
        )


def create_anchor_app(config: AnchorServiceConfig) -> AnchorServiceApp:
    """Build the WSGI app. The caller owns the HTTP server and TLS termination."""
    return AnchorServiceApp(config)
