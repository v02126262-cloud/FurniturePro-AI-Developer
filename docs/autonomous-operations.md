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
