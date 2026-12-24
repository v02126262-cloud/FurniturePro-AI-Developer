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
secrets, opens a child-owned SQLite connection or constructs a private
PostgreSQL connection factory, creates a deadline context, invokes the runtime
once, closes the database resource, and returns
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

The POSIX adapter is POSIX-only and fails closed on Windows; it does not
pretend that POSIX process-group signalling is equivalent to Windows
process-tree cleanup. A separate Windows Job Object backend is implemented
and has passed the real-Windows CI suite, including process-tree, cancellation,
timeout, and handle-cleanup tests. That backend remains opt-in: the current
trusted convenience client and fixed child entry point are POSIX-only, so
native Windows worker-child execution is not yet wired or enabled.

On Linux, the fixed orchestrator.worker_child_entry installs
PR_SET_PDEATHSIG(SIGKILL) before importing the worker bootstrap or runtime.
The trusted parent launcher supplies its PID, native thread ID, and the
thread's /proc starttime token in private, non-secret environment entries.
The child checks getppid() and the exact /proc task identity before and after
prctl. The starttime token prevents a recycled thread ID from satisfying the
check. This closes the startup race for both parent-process exit and parent
thread exit before signal installation. Failure to validate or install the
guard aborts the child. These bootstrap values are not forwarded to the
runtime's secret allowlist. The signal remains tied by Linux to the specific
parent thread that created the child; the synchronous convenience launcher
keeps that calling thread alive for the duration of the child run.

This is a direct-worker lifecycle guard, not process-tree containment.
PR_SET_PDEATHSIG is not inherited by forked descendants, and a descendant
that creates a new session can outlive both the worker and the supervisor.
The existing process-group cleanup still handles ordinary timeout,
cancellation, and errors while the supervisor is alive. Automatic cleanup of
arbitrary descendants after an abrupt supervisor crash remains unresolved and
requires a separately supervised guardian or an OS-managed containment
mechanism such as a delegated cgroup/systemd scope. Non-Linux POSIX platforms
retain only the existing process-group behavior. The guardian and cgroup
alternatives, including their failure modes and required adversarial tests, are
specified in [Linux worker descendant-containment design](linux-worker-containment-design.md).
Neither stronger backend is implemented or enabled.

The parent sends one bounded length-prefixed request through the launcher's
explicit `write_stdin` method and must call `close_stdin` after the frame.
The supervisor's `on_started` hook supports this handoff while retaining
timeout, output-cap, cancellation, and process-group cleanup ownership. Child
stdout carries the single length-prefixed response frame. The generic pipe handoff and strict parent-side response decoder are tested.
The decoder checks framing, UTF-8 JSON, duplicate keys, protocol version,
worker identity, exact status fields, and bounded error codes.

`orchestrator.worker_child_entry` is the fixed one-request executable
entry point. It binds the code-defined `run_trusted_worker_runtime`
dispatcher and selects only the fixed SQLite or PostgreSQL runtime; neither
provider URLs nor adapter import paths are accepted from the process spec.
Secrets can be supplied through the explicit local environment mode or,
on a Yandex Compute Cloud VM, through the opt-in Lockbox resolver selected by
`FURNITUREPRO_YANDEX_LOCKBOX_SECRET_ID` and optionally
`FURNITUREPRO_YANDEX_LOCKBOX_VERSION_ID`. Lockbox mode obtains a short-lived
VM service-account token from the fixed metadata endpoint and fetches only
the two allowed text entries over the fixed HTTPS payload endpoint. Direct
secret environment variables are rejected when Lockbox mode is selected;
there is no fallback. Values remain in memory and are passed to the child
bootstrap's immutable allowlist, not written to a file or logged. The resolver
is covered by fake-transport unit tests; a real Yandex VM/IAM/Lockbox staging
verification is still required. For the supervised Yandex path, the parent
uses `run_trusted_yandex_lockbox_postgresql_openrouter_child` from
`orchestrator.worker_process_client`. That launcher accepts only the secret ID
and optional pinned version ID, and places only those non-secret references
in the child's minimal environment. The parent never accepts or handles the
API key or database DSN in this mode. The child then resolves both values
through the VM service-account metadata and Lockbox payload APIs before the
existing allowlisted bootstrap. The launcher is still POSIX-only and requires
a trusted Yandex Compute Cloud VM with an attached, narrowly scoped service
account. The PostgreSQL driver is imported lazily only when a PostgreSQL
connection is requested.


`orchestrator.worker_process_client.run_supervised_worker_child` now composes
that handoff, the process supervisor, and the strict response decoder. It
serializes one bounded spec frame, writes it once, closes stdin, enforces the
wall-clock and aggregate-output limits, rejects non-zero exits, validates
the response against the expected worker identity, and rejects a child
response whose status is `error` even when the child process exits with code
zero. A valid protocol envelope is not by itself proof of successful worker
execution. The caller must set the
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
- PostgreSQL requires the fixed `WORKER_DATABASE_URL` environment reference,
a validated PostgreSQL URL, and the trusted child connector. The bootstrap
probes one connection, then supplies a private callable that opens independent
DB-API connections; the raw DSN is not passed to the runtime, serialized into
the spec, placed in argv, or returned in the result. Connections must have
autocommit disabled.
- Provider credentials are resolved only through the immutable two-name
  allowlist. Local mode reads explicitly named environment entries. Optional
  Yandex Lockbox mode uses only a VM metadata IAM token and the fixed Lockbox
  payload API; it requires exactly `OPENROUTER_API_KEY` and
  `WORKER_DATABASE_URL`, rejects duplicate/unexpected/binary entries and
  direct-environment fallback, and holds values in memory only. The runtime
  factory receives the resolved provider key and private DB connection
  factory; it never receives the ambient environment mapping or raw DSN.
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

## Current runtime scope and production limits

`run_trusted_sqlite_worker_runtime` verifies that the bootstrap connection's
`PRAGMA database_list` main path exactly matches the path in the worker spec
before opening any ledgers. In-memory and mismatched connections are rejected.
It then reuses the existing SQLite `run_worker_loop`, queue claim/recovery path, approval ledger, daily
request quota, provider-attempt journal, and operator-verified free-tier
registry. It currently registers exactly one provider implementation:
OpenRouter's fixed HTTPS endpoint. Model IDs must end in `:free`
and must have a current `free` verification record in the same
durable SQLite database before a provider request can be sent. The child passes
the resolved API key directly to the adapter; ambient environment lookup is
not used in this runtime. Lease heartbeat remains inside the child task execution path. A lost fenced
lease raises a typed `LeaseLostError` that unwinds the worker invocation rather
than allowing it to continue polling; the child then exits for parent-side
supervisor cleanup.

The trusted runtime now supports both existing SQLite and PostgreSQL
worker loops. The PostgreSQL runtime wires the existing queue, fenced run
store, approval ledger, request-quota ledger, provider journal, and verified
free-tier registry to one child-private connection factory. It uses the
existing `run_postgresql_worker_loop`; it does not recreate PostgreSQL
persistence or run schema migrations. The fixed entry point imports
`psycopg` lazily, so the ordinary unit-test and SQLite paths do not require
the optional PostgreSQL driver.

The Windows Job Object process backend is implemented and CI-tested, but
remains opt-in pending final lifecycle/security review. The trusted SQLite and PostgreSQL/OpenRouter child convenience paths are
POSIX-only; a Windows-specific trusted child launcher/entry-point integration
is not yet implemented. The new
child entry point and runtime are opt-in components and are not enabled in the
default dispatcher.
A real provider-call end-to-end test and operational deployment controls remain
outstanding. A supervised child crash after a durable provider `started` event is
covered by an integration test: the parent terminates the process group, the
request remains unresolved, and recovery requires manual reconciliation without
reissuing the provider call. A `not_sent` terminal event is treated as evidence
that the request did not reach the provider and therefore does not require
manual reconciliation. Lease-loss propagation is covered at the controller,
worker-loop, and parent-child response boundaries. The fixed parent launchers construct minimal environments containing
`OPENROUTER_API_KEY` and, for PostgreSQL, `WORKER_DATABASE_URL`, plus on
Linux the non-secret parent PID/TID/starttime bootstrap values. The worker
runtime receives the API key and a private connection factory, never the DSN. This
path is implemented but remains opt-in. Until
those checks are complete, the existing thread dispatcher remains the
supported default. No autonomous worker service or deployment is enabled.
