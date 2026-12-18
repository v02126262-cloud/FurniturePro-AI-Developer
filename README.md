# Furniture PRO AI Developer

A standalone, provider-neutral AI engineering team. It can be used for Furniture PRO or any other software project, but it does not connect to any application repository by default.

## Mission

Build a coordinated team of AI roles that can understand a bounded task, plan a solution, delegate specialist work, validate tests, perform independent review, and report a result. The orchestration core is developed independently of any target application's source code.

## Agent team

- **Coordinator:** task intake, scope, handoffs, and status.
- **Technical Lead:** architecture, implementation plan, and acceptance criteria.
- **Specialist Engineer:** domain-specific design and implementation proposal.
- **QA Engineer:** reproducible test plan and evidence.
- **Security Reviewer:** secrets, data handling, and permission boundaries.
- **Independent Reviewer:** separate review and blocker report.

## Current implementation

**Autonomous Core — foundation in progress.** The repository contains bounded task validation, a provider-neutral role catalog, a deterministic workflow state machine, a provider gateway contract with per-run request/character budgets, and an in-memory dispatcher with phase-based role handoffs and append-only artifact records. Human approval is required before specialist implementation, before QA stage, and before final completion. The provider gateway supports an opt-in OpenAI-compatible HTTPS adapter with environment-only credentials, bounded requests/responses, disabled redirects, and no retries or fallback; tests use fake offline adapters. Task runs are in-memory by default; an explicit SQLite store can persist run history and immutable artifacts when the caller supplies a database path. The resumable controller persists after each role, skips already-saved role outputs after restart, and produces a deterministic progress report. It never advances workflow phases or grants human approvals automatically. No database is opened automatically. No private repository access, shell execution, or Git operations are performed by the core.

## Design principles

- No private repository connection or application-source access.
- No provider API key is required for the orchestration core.
- Provider adapters must be optional and must never silently fall back to paid models.
- Every task has an explicit scope and bounded input.
- Model outputs are untrusted data and require validation.
- Test claims require actual commands and recorded results.
- No automatic merge or unreviewed deployment.

## Next milestones

1. Complete deterministic orchestration and role handoffs.
2. Add pluggable model adapters with explicit free-tier configuration and hard usage limits.
3. Add a task board, run history, and structured artifacts.
4. Add isolated, opt-in execution sandboxing.
5. Add reproducible evaluation and regression tests.

See [Architecture](docs/architecture.md), [Roadmap](docs/roadmap.md), [Provider setup](docs/provider-setup.md), [Autonomous operations](docs/autonomous-operations.md), and [Agent rules](AGENTS.md).
