"""Signed checkpoints for an independently hosted handoff-journal anchor.

This module defines the trust boundary, not a remote storage implementation.
Production deployments must inject an AnchorStore whose compare-and-swap state
lives outside the SQLite host and is protected by independent access controls.
The HMAC key must be supplied at runtime from a secret manager, never stored in
the repository, the journal database, or the anchor payload.
"""
from __future__ import annotations

from dataclasses import dataclass
import hashlib
import hmac
import json
import re
from typing import Mapping, Protocol

_DIGEST = re.compile(r"^[0-9a-f]{64}$")
_MAX_ENVELOPE_BYTES = 4096
_FORMAT = "furniturepro-handoff-anchor-v1"


class AnchorError(ValueError):
    """Raised when an external journal checkpoint is invalid or stale."""


@dataclass(frozen=True)
class AnchorSnapshot:
    sequence: int
    last_hash: str
    journal_id: str


@dataclass(frozen=True)
class VersionedAnchor:
    revision: str
    payload: bytes


class AnchorStore(Protocol):
    """Trusted independent store with atomic compare-and-swap semantics."""

    def read(self, journal_id: str) -> VersionedAnchor | None: ...
    def compare_and_swap(
        self, journal_id: str, expected_revision: str | None, payload: bytes
    ) -> str | None:
        """Return new opaque revision, or None when expected revision is stale."""
        ...


def _canonical(value: object) -> bytes:
    return json.dumps(
        value, ensure_ascii=True, sort_keys=True, separators=(",", ":"), allow_nan=False
    ).encode("utf-8")


def _unique_json_object(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate JSON object key")
        result[key] = value
    return result


class SignedHandoffAnchor:
    """HMAC-authenticated monotonic checkpoint coordinator.

    HMAC authenticates checkpoints but does not make a compromised signing
    service safe. The AnchorStore must enforce independent, durable CAS and
    access control. The caller must verify the journal before anchoring it.
    """

    def __init__(
        self, store: AnchorStore, signing_key: bytes, *,
        key_id: str = "primary",
        verification_keys: Mapping[str, bytes] | None = None,
    ):
        if not callable(getattr(store, "read", None)) or not callable(
            getattr(store, "compare_and_swap", None)
        ):
            raise AnchorError("A trusted AnchorStore with atomic compare-and-swap is required.")
        if not isinstance(signing_key, bytes) or len(signing_key) < 32:
            raise AnchorError("The runtime signing key must contain at least 32 bytes.")
        if (not isinstance(key_id, str) or not re.fullmatch(r"[A-Za-z0-9._-]{1,64}", key_id)):
            raise AnchorError("key_id must be 1-64 safe ASCII characters.")
        if verification_keys is not None and not isinstance(verification_keys, Mapping):
            raise AnchorError("verification_keys must be a mapping of key IDs to key bytes.")
        keys = dict(verification_keys or {})
        if len(keys) + (0 if key_id in keys else 1) > 16:
            raise AnchorError("At most 16 active/retired verification keys may be loaded.")
        for candidate_id, candidate_key in keys.items():
            if (not isinstance(candidate_id, str)
                    or not re.fullmatch(r"[A-Za-z0-9._-]{1,64}", candidate_id)
                    or not isinstance(candidate_key, bytes) or len(candidate_key) < 32):
                raise AnchorError("Every verification key needs a safe ID and at least 32 bytes.")
        keys[key_id] = signing_key
        self._store = store
        self._key_id = key_id
        self._keys = keys
        self._key = signing_key

    @staticmethod
    def _validate_snapshot(snapshot: AnchorSnapshot) -> None:
        if not isinstance(snapshot, AnchorSnapshot):
            raise AnchorError("An explicit AnchorSnapshot is required.")
        if (isinstance(snapshot.sequence, bool) or not isinstance(snapshot.sequence, int)
                or snapshot.sequence < 0):
            raise AnchorError("Anchor sequence must be a non-negative integer.")
        if not isinstance(snapshot.last_hash, str) or not _DIGEST.fullmatch(snapshot.last_hash):
            raise AnchorError("Anchor last_hash must be a lowercase SHA-256 digest.")
        if (not isinstance(snapshot.journal_id, str) or not snapshot.journal_id
                or len(snapshot.journal_id) > 128
                or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._:-]*", snapshot.journal_id)):
            raise AnchorError("Invalid journal_id.")

    def _encode(self, snapshot: AnchorSnapshot) -> bytes:
        body = {
            "format": _FORMAT,
            "journal_id": snapshot.journal_id,
            "sequence": snapshot.sequence,
            "last_hash": snapshot.last_hash,
        }
        signed = {"key_id": self._key_id, "body": body}
        signature = hmac.new(self._key, _canonical(signed), hashlib.sha256).hexdigest()
        envelope = _canonical({
            "key_id": self._key_id, "body": body, "hmac_sha256": signature,
        })
        if len(envelope) > _MAX_ENVELOPE_BYTES:
            raise AnchorError("Signed anchor envelope exceeds its size limit.")
        return envelope

    def _decode(self, payload: bytes, expected_journal_id: str) -> AnchorSnapshot:
        if not isinstance(payload, bytes) or not 1 <= len(payload) <= _MAX_ENVELOPE_BYTES:
            raise AnchorError("Stored anchor payload is missing or oversized.")
        try:
            envelope = json.loads(payload, object_pairs_hook=_unique_json_object)
            body = envelope["body"]
            signature = envelope["hmac_sha256"]
            if set(body) != {"format", "journal_id", "sequence", "last_hash"}:
                raise ValueError("unexpected checkpoint fields")
            if body["format"] != _FORMAT or body["journal_id"] != expected_journal_id:
                raise ValueError("anchor identity or format mismatch")
            if set(envelope) == {"body", "hmac_sha256"}:
                # Backward-compatible verification for pre-key-ID v1 envelopes.
                candidates = self._keys.values()
                signed = body
            elif set(envelope) == {"key_id", "body", "hmac_sha256"}:
                key_id = envelope["key_id"]
                if not isinstance(key_id, str) or key_id not in self._keys:
                    raise ValueError("unknown signing key ID")
                candidates = (self._keys[key_id],)
                signed = {"key_id": key_id, "body": body}
            else:
                raise ValueError("unexpected envelope fields")
            if not isinstance(signature, str):
                raise ValueError("invalid signature encoding")
            valid = False
            for candidate in candidates:
                expected = hmac.new(candidate, _canonical(signed), hashlib.sha256).hexdigest()
                valid = hmac.compare_digest(signature, expected) or valid
            if not valid:
                raise ValueError("anchor signature mismatch")
            snapshot = AnchorSnapshot(
                sequence=body["sequence"], last_hash=body["last_hash"],
                journal_id=body["journal_id"],
            )
            self._validate_snapshot(snapshot)
            return snapshot
        except (KeyError, TypeError, ValueError, json.JSONDecodeError) as exc:
            raise AnchorError("Stored external anchor failed authentication or validation.") from exc

    def read_trusted(self, journal_id: str) -> AnchorSnapshot | None:
        """Read and authenticate the current external checkpoint without changing it."""
        self._validate_snapshot(AnchorSnapshot(0, "0" * 64, journal_id))
        stored = self._store.read(journal_id)
        if stored is None:
            return None
        if (not isinstance(stored, VersionedAnchor)
                or not isinstance(stored.revision, str) or not stored.revision
                or len(stored.revision) > 256):
            raise AnchorError("AnchorStore returned an invalid versioned record.")
        return self._decode(stored.payload, journal_id)

    def verify(
        self, current: AnchorSnapshot, *, checkpoint_at_sequence: AnchorSnapshot | None = None,
    ) -> AnchorSnapshot | None:
        """Reject rollback and require proof of the anchored prefix when journal advances."""
        self._validate_snapshot(current)
        trusted = self.read_trusted(current.journal_id)
        if trusted is None:
            return None
        if current.sequence < trusted.sequence:
            raise AnchorError("Journal rollback detected: local sequence is behind the external anchor.")
        if current.sequence == trusted.sequence and current.last_hash != trusted.last_hash:
            raise AnchorError("Journal fork detected at the externally anchored sequence.")
        if current.sequence > trusted.sequence:
            self._require_prefix_proof(trusted, checkpoint_at_sequence)
        return trusted

    @staticmethod
    def _require_prefix_proof(
        trusted: AnchorSnapshot, checkpoint_at_sequence: AnchorSnapshot | None,
    ) -> None:
        if checkpoint_at_sequence != trusted:
            raise AnchorError(
                "The local journal does not prove the previously anchored sequence and hash."
            )

    def advance(
        self, current: AnchorSnapshot, *, checkpoint_at_sequence: AnchorSnapshot | None = None,
    ) -> str:
        """CAS-advance only when the previous external checkpoint is proven in the journal."""
        self._validate_snapshot(current)
        existing = self._store.read(current.journal_id)
        trusted = None
        expected_revision = None
        if existing is not None:
            if (not isinstance(existing, VersionedAnchor)
                    or not isinstance(existing.revision, str) or not existing.revision
                    or len(existing.revision) > 256):
                raise AnchorError("AnchorStore returned an invalid versioned record.")
            expected_revision = existing.revision
            trusted = self._decode(existing.payload, current.journal_id)
            if current.sequence < trusted.sequence:
                raise AnchorError("Refusing to move the external anchor backwards.")
            if current.sequence == trusted.sequence:
                if current.last_hash != trusted.last_hash:
                    raise AnchorError("Refusing to replace an anchor at the same sequence with a different hash.")
                return existing.revision
            self._require_prefix_proof(trusted, checkpoint_at_sequence)
        payload = self._encode(current)
        revision = self._store.compare_and_swap(
            current.journal_id, expected_revision, payload
        )
        if revision is None:
            raise AnchorError("External anchor changed concurrently; reload and verify before retrying.")
        if not isinstance(revision, str) or not revision:
            raise AnchorError("AnchorStore did not return a valid revision.")
        return revision
