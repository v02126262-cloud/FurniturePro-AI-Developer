# Worker process specification

`orchestrator.worker_process_spec.WorkerProcessSpec` is an immutable,
versioned, size-bounded description of one worker and its resource references.
It contains environment-variable names, never provider keys or database URLs.

`orchestrator.worker_child.run_worker_child` implements the first child
bootstrap boundary. The caller supplies one length-prefixed request frame containing the bounded
serialized spec, a deliberately minimal environment mapping, an immutable
allowlist of secret variable names, and a trusted runtime factory. The child
rejects truncated, oversized, or multi-message request frames and emits one
length-prefixed bounded result frame. The child validates the spec,
resolves only the named secrets, opens a fresh SQLite or injected PostgreSQL
connection, creates a deadline context, invokes the runtime once, closes the
connection, and returns one bounded JSON envelope.

## Security properties

- Only the `sqlite` and `postgresql` backends are accepted.
- SQLite requires an absolute host database path; SQLite URI strings are
  rejected. The child opens its own connection and enables foreign keys and a
  bounded busy timeout.
- PostgreSQL requires a validated PostgreSQL URL supplied through an explicitly
  named environment variable and an injected connector. The URL is never
  serialized into the spec or returned in the result.
- Provider credentials are resolved only when their variable names appear in
  the immutable operator allowlist. The runtime factory receives the key
  directly; it never receives the ambient environment mapping.
- The IPC transport uses a four-byte network-order length prefix, accepts one
  request frame only, rejects truncated/oversized/trailing data, and emits one
  versioned JSON result envelope with a strict byte cap.
  Exception text is never serialized, and exact resolved secret values are
  redacted from successful result serialization.
- Runtime execution receives a monotonic deadline context. The trusted parent
  must still enforce the hard wall-clock deadline with
  `orchestrator.process_supervisor`; cooperative context checks alone cannot
  kill a blocked child.
- No shell command, executable path, argv fragment, arbitrary environment
  mapping, or credential value is accepted by the spec.

## Explicitly not production-ready

This change does **not** implement the OS process launcher, minimal OS-level
environment construction, OS pipe creation/closure, process-group adapter, queue claim
or lease heartbeat wiring, durable quota/approval integration, or end-to-end
provider ambiguity recovery. The PostgreSQL connection factory is injected;
this module does not choose or install a driver. The caller must not pass the
whole parent environment as the child's environment.

Until a trusted launcher, lease-aware parent cancellation, result framing, and
end-to-end crash/lease/provider-ambiguity tests are implemented, the existing
thread dispatcher remains the supported default. No autonomous worker service
or deployment is enabled by this bootstrap.
