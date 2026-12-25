# HTTPS handoff-anchor service contract

## Status

The repository includes a bounded HTTPS client adapter and a testable reference WSGI service in `orchestrator/anchor_service.py`. The reference service uses runtime bearer-token journal allowlists, per-journal HMAC verification keys, SQLite WAL with FULL synchronous mode, transactional conditional writes, and append-only revision history. It is not deployed or internet-exposed by this repository. No endpoint, account, credential, secret manager, backup system, or production database is provisioned. Production use remains disabled until an operator deploys and independently secures the service and completes the activation tests below.

## Resource model

The resource URL is:

`{base_url}/v1/anchors/{journal_id}`

The base URL must be HTTPS, without user information, query, or fragment. The client
uses certificate-verified TLS, a bounded timeout, a 4 KiB response limit, no redirects,
and no automatic retries. A bearer token may be supplied at runtime; it must not be
placed in the URL or logged.

## GET

- `200 OK`: response body is the exact signed-anchor envelope bytes; a strong ETag
  is mandatory and becomes the opaque revision.
- `404 Not Found`: no anchor exists.
- Other statuses, missing/weak ETags, and oversized payloads fail closed.

## Conditional PUT

- Initial creation sends `If-None-Match: *`.
- Update sends `If-Match: {previous strong ETag}`.
- `200`, `201`, or `204` succeeds only with a new strong ETag.
- `409 Conflict` or `412 Precondition Failed` is a compare-and-swap miss.
- Other statuses fail closed; the client never retries an ambiguous write.

The service MUST evaluate the precondition and commit the new representation atomically
against the same resource version. A read-then-unconditional-write implementation is
not compliant. Strong ETag comparison is required for If-Match. These semantics follow
HTTP conditional request rules in [RFC 9110, section 13](https://www.rfc-editor.org/rfc/rfc9110.html).

## Service-side requirements

- Enforce authentication and per-journal authorization independently of client claims. Runtime bearer tokens must contain at least 32 random UTF-8 bytes; short or control-character-bearing tokens are rejected at service construction.
- Store each journal resource durably with a unique journal ID and monotonic revision.
- Implement conditional PUT atomically; concurrent writers must not both win for one revision.
- Never accept a lower sequence or same-sequence/different-hash payload. The client-side
  HMAC coordinator also enforces monotonicity, but server-side policy is defense in depth.
- Limit payloads to 4096 bytes and reject malformed content.
- Return a strong ETag that changes on every accepted update.
- Keep service credentials and HMAC signing keys separate. The signing key remains in
  a secret manager and is not stored by this adapter.

## Signing-key rotation

The signed envelope now carries a `key_id`. A coordinator accepts one active signing
key plus up to 16 explicitly configured verification keys. To rotate:

1. Create a new random key of at least 32 bytes in the deployment secret manager.
2. Roll out the new key to every verifier as a verification key while the old key remains
   active for signing. Do not copy secret material into repository files, logs, or SQLite.
3. Switch the active signer to the new key ID and new key. Keep the old key in the
   verification keyring while old checkpoints or rollback/recovery windows may require it.
4. Verify that newly advanced checkpoints carry the new key ID and that all workers can
   verify both old and new envelopes.
5. After the documented recovery/backup-retention window, remove the old key from every
   verifier and secret manager. Treat emergency key compromise as a separate incident:
   stop writes, revoke the compromised key, rotate service credentials, and re-establish
   trust from an independently verified checkpoint.

Pre-key-ID envelopes remain verifiable only while the matching historical key remains
loaded. This is a staged application-level rotation mechanism, not a cloud secret-manager
integration; operators must supply key bytes at runtime.

## Activation gate

Local tests now exercise competing OS processes against SQLite conditional writes and restore a SQLite online backup into a fresh service instance. These tests validate the reference implementation on one host; they do not prove behavior across hosts, network partitions, filesystem failure, or a production storage stack.

Before production activation, deploy a service and run integration tests against it:
concurrent conditional writes from separate hosts, unauthorized access, lost response after commit,
service restart, backup/restore from the actual backup system, staged key rotation, and rollback/fork
rejection. The local process tests are not evidence of remote durability. The adapter alone does not
make the journal externally anchored or tamper-proof.
