# Persistence deployment preflight

**Status:** SQLite single-host configuration is supported. PostgreSQL persistence adapters, ten ordered migrations, and real-server integration tests are implemented. PostgreSQL-backed queued-worker orchestration is not yet enabled; this preflight intentionally keeps it blocked.

Run the credential-free configuration check before enabling any worker:

```bash
python -m orchestrator.persistence_config
```

Exit codes:
- `0`: the selected SQLite single-host configuration is internally consistent, or no worker has been enabled in the local environment.
- `2`: unsafe topology or configuration; do not start workers.
- `3`: PostgreSQL connection settings are syntactically valid and the persistence adapters exist, but worker orchestration and production-operational gates are not enabled. This is an intentional fail-closed result, not a claim that the adapters are missing.

## Environment

| Variable | Values | Meaning |
|---|---|---|
| `AI_DEV_PERSISTENCE_BACKEND` | `sqlite` (default), `postgresql` | Selected persistence backend. |
| `AI_DEV_WORKER_TOPOLOGY` | `single_host` (default), `multi_host` | Where workers may run. |
| `AI_DEV_WORKER_ENABLED` | `true` / `false` (default false) | Declares whether a worker process will be started. |
| `AI_DEV_SQLITE_PATH` | filesystem path | Durable local SQLite file; defaults to `./data/ai_developer.sqlite`. |
| `DATABASE_URL` | PostgreSQL URI | Required for PostgreSQL; TLS with server-certificate verification via `sslmode=verify-ca` or `verify-full` is mandatory; `require` alone is rejected because it does not authenticate the server. |

## Fail-closed rules

- SQLite is supported only for a single-host deployment. A shared file may coordinate processes on one host; it is not a multi-host database.
- An in-memory SQLite database is rejected when workers are enabled because independent connections do not share durable lease state.
- SQLite workers are rejected on GitHub-hosted Actions when `GITHUB_ACTIONS=true`: each hosted runner is ephemeral and its local filesystem is not a cross-run queue.
- Multi-host workers require a PostgreSQL configuration with TLS. Passing this check validates configuration syntax only; it does not authorize or start workers.
- PostgreSQL adapter availability is reported accurately, but `runtime_ready` remains false until the durable worker service is wired to shared queue, quota, token-budget, and human-approval enforcement and the operational gates are reviewed.
- Diagnostics expose the database hostname only. They never print the connection URI, username, password, or query credentials.

## Implemented PostgreSQL boundary

The repository contains ten ordered, checksum-verified transactional migrations and PostgreSQL adapters for the fenced task queue, fenced run/artifact persistence, approvals, request quotas, token budgets, provider request/usage journals, free-tier evidence, and GitHub issue intake. Disposable CI applies the migrations and runs real-server integration tests on PostgreSQL 15, 16, 17, and 18. It also performs a disposable `pg_dump`/`pg_restore` rehearsal for representative durable records.

These checks are test evidence, not production backup automation. Follow the [PostgreSQL backup and restore runbook](postgresql-operations-runbook.md) for the operator-led procedure; it still requires deployment-specific credentials, encryption-key custody, retention, and restore drills. Historical upgrade paths, full SQLite/PostgreSQL behavioral parity, operator-provisioned connection and secret handling, and end-to-end worker integration remain open.

The controller exposes a portable fenced-execution resume path, but the current `orchestrator.worker.run_one_iteration` and `run_worker_loop` still require SQLite queue/run/approval implementations. The cross-store task-resume inspector and durable agent-handoff journal are also SQLite-specific. There is not yet a PostgreSQL worker runtime that composes the PostgreSQL queue, fenced run store, approvals, request/token quotas, provider journal, and recovery inspection into one end-to-end loop. This is a hard deployment blocker, not a configuration toggle.

The GitHub Actions workflow remains offline and does not start workers or call AI providers. Do not enable scheduled AI calls or autonomous dispatch until the shared worker integration and operational gates pass.
