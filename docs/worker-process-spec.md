# Worker process specification

`orchestrator.worker_process_spec.WorkerProcessSpec` is an immutable,
versioned, size-bounded description of one worker and its resource references.
It contains environment-variable names, never provider keys or database URLs.

`orchestrator.worker_child.run_worker_child` implements the child bootstrap
boundary. The parent sends one length-prefixed request frame containing the
bounded serialized spec. The child receives a deliberately minimal environment
mapping, an immutable allowlist of secret variable names, and a trusted runtime
factory supplied by the child process code. It rejects truncated, oversized,
or multi-message request frames, validates the spec, resolves only the named
secrets, opens a fresh SQLite or injected PostgreSQL connection, creates a
deadline context, invokes the runtime once, closes the connection, and returns
one bounded JSON result envelope. `serve_worker_child` is the one-request
stream adapter around this operation; it does not select or import a runtime
factory from untrusted spec data.

## Trusted process boundary

`orchestrator.subprocess_launcher.PosixSubprocessLauncher` is the current
trusted POSIX adapter for
`orchestrator.process_supervisor.supervise_process`. It creates a new
process session, uses `shell=False`, closes inherited descriptors, and
supplies only the explicit environment mapping provided by its caller. The
executable must be an absolute path to an executable file. stdin, stdout, and
stderr are explicit pipes; stdout and stderr are drained by bounded reader
queues. The parent writes one bounded request to stdin and closes that pipe
after handoff so the child can verify EOF.

The adapter is POSIX-only. It fails closed on Windows; it does not pretend that
POSIX process-group signalling is equivalent to Windows process-tree cleanup.
A Windows Job Object backend is a separate required implementation before
native Windows worker-child execution can be supported.

The parent sends one bounded length-prefixed request through the launcher's
explicit `write_stdin` method and must call `close_stdin` after the frame.
The supervisor's `on_started` hook supports this handoff while retaining
timeout, output-cap, cancellation, and process-group cleanup ownership. Child
stdout carries the single length-prefixed response frame. The generic pipe
handoff and strict parent-side response decoder are tested. The decoder checks
framing, UTF-8 JSON, duplicate keys, protocol version, worker identity, exact
status fields, and bounded error codes. A trusted worker-specific executable
entry point and production runtime-factory wiring are still required before
this becomes an end-to-end worker execution path.


`orchestrator.worker_process_client.run_supervised_worker_child` now composes
that handoff, the process supervisor, and the strict response decoder. It
serializes one bounded spec frame, writes it once, closes stdin, enforces the
wall-clock and aggregate-output limits, rejects non-zero exits, and validates
the response against the expected worker identity. The caller must set the
supervisor output cap at least four bytes above the spec's declared response
payload cap; the supervisor currently caps aggregate stdout/stderr at 10 MB.
The helper returns the validated response and bounded process metadata. It
does not expose stderr or exception text as worker results. When no explicit
parent timeout is supplied, the hard deadline is the smaller of the spec's
execution timeout and the supervisor's 600-second ceiling. An explicit parent
timeout may shorten, but never extend, the worker spec deadline. Parent
cancellation is propagated only after the supervisor confirms process-group
termination and cleanup.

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

The POSIX launcher and child bootstrap are adapter components, not yet a
complete worker runtime. The current pieces do not yet provide a trusted
worker-specific executable entry point and production runtime-factory wiring,
construct the final per-worker minimal environment from approved configuration,
connect queue claims and lease heartbeats to process cancellation, or implement
durable quota/approval integration and end-to-end provider ambiguity recovery. The PostgreSQL
connection factory is injected; this module does not choose or install a
driver.

Windows process-tree support is not implemented. Until bidirectional IPC,
lease-aware parent cancellation, durable result/lease handling, and end-to-end
crash/lease/provider-ambiguity tests are complete, the existing thread
dispatcher remains the supported default. No autonomous worker service or
deployment is enabled by this work.
