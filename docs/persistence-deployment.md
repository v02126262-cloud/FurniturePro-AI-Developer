# Persistence deployment preflight

**Status:** configuration guard implemented; shared PostgreSQL runtime is not.

Run the credential-free configuration check before enabling any worker:

```bash
python -m orchestrator.persistence_config
```

Exit codes:
- `0`: the configured SQLite single-host mode is internally consistent, or no worker has been enabled in the local environment.
- `2`: unsafe topology or configuration; do not start workers.
- `3`: PostgreSQL settings are syntactically valid, but the PostgreSQL adapter and its distributed fencing guarantees are not implemented.

## Environment

| Variable | Values | Meaning |
|---|---|---|
| `AI_DEV_PERSISTENCE_BACKEND` | `sqlite` (default), `postgresql` | Selected persistence backend. |
| `AI_DEV_WORKER_TOPOLOGY` | `single_host` (default), `multi_host` | Where workers may run. |
| `AI_DEV_WORKER_ENABLED` | `true` / `false` (default false) | Declares whether a worker process will be started. |
| `AI_DEV_SQLITE_PATH` | filesystem path | Durable local SQLite file; defaults to `./data/ai_developer.sqlite`. |
| `DATABASE_URL` | PostgreSQL URI | Required for PostgreSQL; TLS via `sslmode=require`, `verify-ca`, or `verify-full` is mandatory. |

## Fail-closed rules

- SQLite is supported only for a single-host deployment. A shared file may coordinate processes on one host; it is not a multi-host database.
- An in-memory SQLite database is rejected when workers are enabled because independent connections do not share durable lease state.
- SQLite workers are rejected on GitHub-hosted Actions when `GITHUB_ACTIONS=true`: each hosted runner is ephemeral and its local filesystem is not a cross-run queue.
- Multi-host workers require a PostgreSQL configuration with TLS. Passing this check does **not** mean PostgreSQL is implemented: the command returns exit code 3 and reports the missing adapter.
- Diagnostics expose the database hostname only. They never print the connection URI, username, password, or query credentials.

## What remains before PostgreSQL can be enabled

The existing [PostgreSQL adapter contract](postgresql-adapter-contract.md) remains the implementation specification. A production backend still needs versioned migrations, all persistence-domain adapters, atomic queue/run/artifact writes under one transaction, monotonically increasing fencing generations, and real PostgreSQL concurrency/migration tests. No hosted database, account, or secret is provisioned by this repository.

The GitHub Actions workflow remains offline and read-only. Do not add a provider call or worker start to scheduled workflows until the shared persistence backend and its integration gates pass.
