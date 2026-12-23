# Worker process specification

`orchestrator.worker_process_spec.WorkerProcessSpec` is an immutable,
versioned, size-bounded description of one worker and its resource references.
It contains environment-variable names, never provider keys or database URLs.

`orchestrator.worker_child.run_worker_child` implements the child bootstrap
boundary. The caller supplies one length-prefixed request frame containing the
bounded serialized spec, a deliberately minimal environment mapping, an
immutable allowlist of secret variable names, and a trusted runtime factory.
The child rejects truncated, oversized, or multi-message request frames and
emits one length-prefixed bounded result frame. It validates the spec, resolves
only the named secrets, opens a fresh SQLite or injected PostgreSQL connection,
creates a deadline context, invokes the runtime once, closes the connection,
and returns one bounded JSON envelope.

## Trusted process boundary

`orchestrator.subprocess_launcher.PosixSubprocessLauncher` is the current
trusted POSIX adapter for `orchestrator.process_supervisor.supervise_process`.
It creates a new process session, uses `shell=False`, disables stdin, closes
inherited descriptors, and supplies only the explicit environment mapping
provided by its caller. The executable must be an absolute path to an
executable file. stdout and stderr are drained by bounded reader queues.

The adapter is POSIX-only. It fails closed on Windows; it does not pretend that
POSIX process-group signalling is equivalent to Windows process-tree cleanup.
A Windows Job Object backend is a separate required implementation before
native Windows worker-child execution can be supported.

The parent sends one bounded length-prefixed request through the launcher's
explicit `write_stdin` method and must call `close_stdin` after the frame so
the child can verify EOF and reject trailing data. The supervisor's
`on_started` hook supports this handoff while retaining timeout, output-cap,
cancellation, and process-group cleanup ownership. Child stdout carries the
single length-prefixed response frame. The generic pipe handoff is now tested;
a trusted worker-specific child entry point and runtime-factory wiring are
still required before this becomes an end-to-end worker execution path.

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
  versioned JSON result envelope with a strict byte cap. Exception text is
  never serialized, and exact resolved secret values are redacted from
  successful result serialization.
- Runtime execution receives a monotonic deadline context. The trusted parent
  enforces the hard wall-clock deadline, aggregate output cap, cancellation,
  and process-group termination through `process_supervisor`.
- No shell command, executable path, argv fragment, arbitrary environment
  mapping, or credential value is accepted by the worker process spec.

## Explicitly not production-ready

The POSIX launcher is an adapter component, not yet a complete worker runtime.
The current pieces do not yet provide a worker-specific child entry point and
runtime-factory wiring, construct the final per-worker minimal environment
from approved configuration, connect queue claims and lease heartbeats to
process cancellation, or implement durable quota/approval integration and
end-to-end provider ambiguity recovery. The PostgreSQL connection factory is
injected; this module does not choose or install a driver.

Windows process-tree support is not implemented. Until bidirectional IPC,
lease-aware parent cancellation, durable result/lease handling, and end-to-end
crash/lease/provider-ambiguity tests are complete, the existing thread
dispatcher remains the supported default. No autonomous worker service or
deployment is enabled by this work.
