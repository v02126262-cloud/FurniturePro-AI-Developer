# Worker process specification

`orchestrator.worker_process_spec.WorkerProcessSpec` is the first, declarative
piece of the supervised worker-process boundary. It is an immutable,
versioned, size-bounded specification. It describes one worker and the
resource references needed by a future child bootstrap.

The spec deliberately does **not** launch a process, resolve credentials,
construct a provider, open a database connection, or claim a task. It is not
yet a production worker launcher.

## Security properties

- Only the `sqlite` and `postgresql` backends are accepted.
- SQLite requires an absolute host database path; SQLite URI strings are
  rejected. PostgreSQL requires the name of a database-URL environment
  variable, never the URL value.
- Provider credentials are represented only by an environment-variable name.
  The secret itself is not part of the serialized specification.
- Worker, provider, model, and environment-variable identifiers are validated
  against narrow ASCII allowlists.
- Iteration count, lease duration, wall-clock timeout, output cap, and encoded
  payload size are bounded.
- JSON parsing rejects duplicate keys, unknown fields, unsupported versions,
  invalid UTF-8, and malformed values.
- No shell command, executable path, argv fragment, arbitrary environment
  mapping, or credential value is accepted by this contract.

## Remaining integration work

A later change must implement a child entrypoint that accepts this spec over a
bounded IPC channel, resolves only the named secrets from an explicitly
allowlisted parent environment, creates fresh backend-specific connections
inside the child, and emits a bounded result protocol. A trusted parent must
launch it through the POSIX process-group supervisor and confirm complete
termination. Until those parts and end-to-end lease/provider-ambiguity tests
exist, the existing thread dispatcher remains the supported default.
