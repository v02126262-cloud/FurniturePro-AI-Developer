# Persistence deployment preflight

**Status:** SQLite single-host configuration is supported. PostgreSQL persistence adapters, thirteen ordered migrations, and real-server integration tests are implemented. A bounded PostgreSQL worker API now composes shared quota, token-budget, approval, provider-recovery, and handoff-journal controls; production worker service activation remains intentionally blocked.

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
| `AI_DEV_POSTGRES_SECRET_SOURCE` | `environment` (default), `yandex_lockbox` | Selects whether the preflight expects a direct DSN or a Yandex Lockbox reference. |
| `DATABASE_URL` | PostgreSQL URI | Required only when secret source is `environment`; exactly one `sslmode=verify-full` parameter is mandatory. |
| `FURNITUREPRO_YANDEX_LOCKBOX_SECRET_ID` | Yandex Lockbox ID | Required for `yandex_lockbox`; only the non-secret resource reference is read by the parent preflight. |
| `FURNITUREPRO_YANDEX_LOCKBOX_VERSION_ID` | Yandex Lockbox version ID | Optional version pin; recommended for staging and production. |

## Fail-closed rules

- SQLite is supported only for a single-host deployment. A shared file may coordinate processes on one host; it is not a multi-host database.
- An in-memory SQLite database is rejected when workers are enabled because independent connections do not share durable lease state.
- SQLite workers are rejected on GitHub-hosted Actions when `GITHUB_ACTIONS=true`: each hosted runner is ephemeral and its local filesystem is not a cross-run queue.
- PostgreSQL environment-secret mode requires exactly one `sslmode=verify-full` parameter in `DATABASE_URL`. This enables TLS with CA-chain and server-hostname verification; `require`, `verify-ca`, duplicate parameters, and weaker modes are rejected.
- Yandex Lockbox mode is selected only by `AI_DEV_POSTGRES_SECRET_SOURCE=yandex_lockbox`. It requires a valid Lockbox secret ID and accepts an optional pinned version ID. It rejects direct `DATABASE_URL`, `WORKER_DATABASE_URL`, or `OPENROUTER_API_KEY` values so the preflight cannot silently fall back to local secrets.
- The preflight does not contact Yandex, retrieve secrets, or prove IAM access. It only validates the non-secret resource references and reports `database_secret_source`; the supervised child launcher retrieves secret values later from the VM metadata service and Lockbox API.
- PostgreSQL preflight returns exit code `3` and `ready=false` even when its configuration is syntactically valid. This is intentional until deployed worker operations, least-privilege roles, TLS, process containment, and recovery controls are verified.
- The fixed child entrypoint repeats this validation immediately before `psycopg.connect()`; the deployment preflight alone is not treated as a security boundary.
- The CA must be trusted by libpq through the system trust store or an operator-configured `sslrootcert`. Do not disable certificate or hostname verification to work around certificate errors.
- Multi-host workers require a PostgreSQL configuration with TLS. Passing this check validates configuration syntax only; it does not authorize or start workers.
- PostgreSQL adapter availability is reported accurately, but `runtime_ready` remains false until the bounded worker API passes the full CI matrix and the deployed service has operator-reviewed stop controls, shared database credentials, restore drills, and least-privilege enforcement.
- Diagnostics expose the database hostname only. They never print the connection URI, username, password, or query credentials.

## Implemented PostgreSQL boundary

The repository contains thirteen ordered, checksum-verified transactional migrations and PostgreSQL adapters for the fenced task queue, fenced run/artifact persistence, approvals, request quotas, token budgets, provider request/usage journals, free-tier evidence, and GitHub issue intake. Disposable CI applies the migrations and runs real-server integration tests on PostgreSQL 15, 16, 17, and 18. It also performs a disposable `pg_dump`/`pg_restore` rehearsal for representative durable records.

These checks are test evidence, not production backup automation. Follow the [PostgreSQL backup and restore runbook](postgresql-operations-runbook.md) for the operator-led procedure; it still requires deployment-specific credentials, encryption-key custody, retention, and restore drills. Historical upgrade paths, full SQLite/PostgreSQL behavioral parity, operator-provisioned connection and secret handling, and production worker operations remain open.

The original `orchestrator.worker.run_one_iteration` remains SQLite-specific. A separate bounded PostgreSQL worker API now exists in `orchestrator.postgresql_worker`: it composes the PostgreSQL queue, fenced run store, approvals, shared request quota, provider journal, read-only replay-safety inspection, and hash-chained handoff journal. Its runtime requires migration 0011 and fails closed if any recovery check or approval is missing. This is an API, not a deployed or supervised production worker service; external database provisioning, stop controls, restore drills, least-privilege credentials, and full operational sign-off remain mandatory.

The GitHub Actions workflow remains offline and does not start workers or call AI providers. Do not enable scheduled AI calls or autonomous dispatch until the shared worker integration and operational gates pass.
