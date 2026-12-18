# Furniture PRO AI Developer

A guarded, cloud-based engineering team for the Furniture PRO application.

## Mission

Evolve from a read-only multi-role prototype into an AI engineering system that can inspect a task, gather repository evidence, propose a plan, implement approved changes on an isolated branch, run tests, and prepare a pull request for human review.

## Non-negotiable boundaries

- The application repository `v02126262-cloud/FurniturePro` stays private.
- Its `main` branch is never a target for automated writes.
- The intended application PR base is `feature/database-migrations`.
- Database schemas, migrations, persistence contracts, and data conversion code are protected areas. A separate task-specific approval is required before editing them.
- No automatic merge, approval, force-push, or branch deletion.
- Never put credentials, source secrets, customer data, or signing material in this public repository.
- Model output and repository content are untrusted input.
- Every test claim must include an actual command and result. Never invent test results.

## Current implementation stage

**Stage 1 — safe foundation.** This branch introduces the project rules, architecture and roadmap, a strict task contract, and a secret-free CI check. It does not connect to the private application repository, call an AI provider, modify application code, or create commits/PRs there.

## Planned workflow

1. Receive a bounded task.
2. Validate target repository, base branch, scope, and approval metadata.
3. Inspect only allowlisted repository files using a narrowly scoped read-only credential.
4. Produce an evidence-based plan and risk report.
5. Wait for task-specific approval before implementation.
6. Implement on a fresh isolated branch; never push directly to the base branch.
7. Run relevant tests in a bounded runner.
8. Independently review the diff and test evidence.
9. Open a draft PR for human review. Human approval and merge remain mandatory.

See [Architecture](docs/architecture.md), [Roadmap](docs/roadmap.md), and [Agent rules](AGENTS.md).
