# Autonomous operations

## What runs automatically

The \`Autonomous Maintenance\` GitHub Actions workflow is designed to run:
- every 15 minutes on the repository's default branch (after this workflow is merged there);
- on manual dispatch;
- on pull requests targeting \`main\`.

Each run checks Python compilation and the offline unit-test suite. Pull-request runs also check patch whitespace. The workflow uses read-only repository permissions, does not require secrets, and does not call an AI provider.

## Important limits

This is an always-available scheduled health check, not yet a continuously running AI developer. GitHub may delay or drop scheduled runs during high load; schedules are not an uptime guarantee. GitHub-hosted runners are ephemeral and stop after each job. There is no permanent process.

The AI task executor is deliberately not enabled by this workflow yet. Enabling model calls requires a separately configured provider secret, explicit usage caps, task-source validation, and a safe artifact-only output path. No provider key should be committed to the repository or pasted into chat.

## Safety boundaries

- This repository only; no application repository credentials or source access.
- No shell execution of model-generated content.
- No automatic pushes, branch protection changes, PR merges, deployments, or paid-model fallback.
- The workflow has \`contents: read\` permission only.
- Human approval remains required for accepting implementation and final results.

## Activation

Scheduled GitHub Actions workflows run from the default branch. Therefore this workflow must be reviewed and merged into \`main\` before its schedule becomes active. Until then, it can be tested from its pull request or started manually where GitHub permits it.

## Daily quota and task queue readiness

The core now includes an atomic SQLite daily usage ledger. A gateway can reserve requests against a provider-specific UTC-day cap, defaulting to 40 requests/day, and separate processes share the counter when they use the same durable database file. A failed provider call still consumes its reserved slot.

This does **not** make the current GitHub-hosted schedule safe for live AI calls: each hosted runner is ephemeral, so its local SQLite file disappears after the job. A durable shared ledger plus a validated task queue must be connected and tested before enabling provider calls in scheduled workflows. The workflow intentionally remains offline and read-only.
\n## Task intake form and queue\n\nThe repository now has a GitHub Issue Form named **AI task intake**. It requires a project label, bounded task description, explicit repository-relative allowed paths, and acknowledgement that submission does not authorize execution or merging. It is a durable manual intake record in GitHub Issues, but it is not yet connected to an automatic worker.\n\nThe orchestration core also includes `SQLiteTaskQueue`, which validates task contracts, atomically claims one pending task, uses expiring leases for crash recovery, and requires the current lease owner to complete or block a task. The queue database must be on durable shared storage to coordinate workers. A local file on an ephemeral Actions runner does not satisfy that requirement. Scheduled model execution remains disabled until this boundary is solved and tested.\n
## Queued execution safety

A queued task may enter its first provider call only after a durable intake approval for the exact task scope has been recorded with `python -m orchestrator.record_approval --stage intake`. The queue and run store must use the same SQLite database file: every run-state save then verifies the live worker claim and writes the run/artifacts under one `BEGIN IMMEDIATE` transaction. A separate heartbeat connection renews the lease during long provider calls. If the lease has been reclaimed or expired, stale workers cannot persist results. Do not configure separate queue and run database files for queued execution.

When provider telemetry is enabled, request starts and terminal outcomes are recorded without prompts or completions. A process crash can leave an unresolved request; inspect it with `python -m orchestrator.recovery_audit --db <shared-database>` and reconcile against provider-side history before any manual retry.


## Ambiguous provider request reconciliation

A request marked `transport_error_unknown` remains unresolved: a timeout does not prove that the provider never received or completed the request. The read-only recovery audit reports both crashed `started` attempts and ambiguous transport failures. After checking provider-side history, a trusted operator may append an attestation with:

```bash
python -m orchestrator.reconcile_provider_request --db ./shared.sqlite \\
  --attempt-id <attempt-id> --actor-id <trusted-operator> \\
  --resolution confirmed_not_received --evidence-ref <provider-case-reference>
```

Supported resolutions are `confirmed_received`, `confirmed_not_received`, and `indeterminate`. An indeterminate finding stays in the unresolved report. Reconciliation records are append-only and do not trigger retries; even `confirmed_not_received` requires a separate, explicit operator decision to enqueue new work. Actor identity is an operator attestation, not authenticated by this CLI. Evidence references must be short opaque IDs, not URLs containing credentials or free-form notes.


## Portable state snapshots and restore

The shared SQLite database can be backed up consistently without stopping a worker:

\`\`\`bash
python -m orchestrator.state_snapshot create --db ./shared.sqlite --output ./backups/state-2026-12-19.zip
python -m orchestrator.state_snapshot verify --snapshot ./backups/state-2026-12-19.zip
\`\`\`

Restore always writes a new database file and refuses to overwrite an existing path:

\`\`\`bash
python -m orchestrator.state_snapshot restore --snapshot ./backups/state-2026-12-19.zip --output-db ./recovered.sqlite
python -m orchestrator.recovery_audit --db ./recovered.sqlite
python -m orchestrator.dashboard --db ./recovered.sqlite
\`\`\`

The snapshot uses SQLite's online backup API, a SHA-256 digest, a schema catalog, and SQLite \`integrity_check\`. Creation verifies the completed archive before publishing it. The source database is opened read-only and is not modified. A snapshot contains task descriptions, workflow history, generated artifacts, approvals, and provider metadata present in that database. Treat it as sensitive source material: encrypt it before copying it to an untrusted destination, restrict filesystem access, and do not commit snapshots or upload them to this public repository.

**Important:** snapshots are backup/restore only. They do not provide a shared live database, distributed locking, multi-runner coordination, automatic replication, or continuous execution. GitHub-hosted runner disks and Actions caches are not durable shared storage. Live autonomous workers still require a separately provisioned durable database service or a secured persistent host, with explicit backup, access-control, and recovery policies. The scheduled maintenance workflow remains offline and read-only.


## Bounded local worker loop

The core now exposes `python -m orchestrator.worker`-independent Python API `run_worker_loop(..., max_iterations=N)`: it polls the durable SQLite queue, runs at most one claimed workflow phase per iteration, and applies capped exponential backoff while idle. The loop checks a caller-supplied stop predicate between iterations and returns a deterministic count report. The caller must supply the gateway, queue, run store, and approval ledger explicitly.

This is a bounded polling primitive, not a background service. It does not install a daemon, survive process termination by itself, create workflow runs, advance phases, approve work, complete tasks, or launch generated code. For a persistent deployment, run it under an independently configured process supervisor with a shared durable SQLite file on a supported single host, or wait for the planned transactional PostgreSQL backend before using multiple hosts. Do not put a live shared SQLite database on an arbitrary network filesystem.
