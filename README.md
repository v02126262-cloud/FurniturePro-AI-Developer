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

**Autonomous Core — foundation in progress.** The repository contains bounded task validation, a provider-neutral role catalog, a deterministic workflow state machine, a provider gateway contract with per-run request/character budgets plus an optional persistent SQLite daily quota ledger, and an in-memory dispatcher with phase-based role handoffs and append-only artifact records. Human approval is required before specialist implementation, before QA stage, and before final completion. An optional content-free provider-request journal records request start and response/ambiguous transport outcomes; unresolved starts are surfaced by the read-only recovery audit for manual provider-side reconciliation, never automatic retry. The provider gateway supports an opt-in OpenAI-compatible HTTPS adapter with environment-only credentials, bounded requests/responses, disabled redirects, and no retries or fallback; tests use fake offline adapters. Task runs are in-memory by default; an explicit SQLite store can persist run history and immutable artifacts when the caller supplies a database path. The resumable controller persists after each role, skips already-saved role outputs after restart, and produces a deterministic progress report. A lease-based SQLite task queue validates task envelopes, persists pending work, atomically claims tasks across workers, expires abandoned leases, and enforces worker ownership for completion. Claimed-task execution renews leases on a dedicated heartbeat connection and rechecks ownership before persisting model output; queue/run stores remain separate, so this is not atomic cross-database fencing. Every enqueue, claim/reclaim, lease renewal, completion/block transition, and explicit requeue of blocked tasks and optional bounded stop/requeue reasons are recorded in a transactionally consistent SQLite event journal; database triggers prevent event updates and deletions. An optional SQLite approval ledger stores append-only intake, plan, implementation, sandbox-execution, and final-acceptance decisions; sandbox-execution approval is bound to the exact command, writable paths, and resource limits, while other stages are bound to the exact task scope; the controller can require intake authorization before any model call and enforce later plan/implementation gates; the final queue-acceptance gate can require durable final acceptance. A local `python -m orchestrator.record_approval` CLI records explicit decisions without starting execution; its actor identity must come from a trusted local operator. A GitHub Issue Form now provides a bounded manual task-intake front end; it records requests but does not execute them. The optional SQLite daily quota ledger atomically limits provider requests across gateway instances when they share durable storage; GitHub-hosted runners still need a separate durable cross-run store before scheduled AI calls can be enabled. It never advances workflow phases or grants human approvals automatically. No database is opened automatically. No private repository access, shell execution, or Git operations are performed by the core. A non-executing sandbox-plan validator now checks explicit command prefixes, approved writable paths, and resource ceilings. A separate Docker argv builder prepares a hardened, digest-pinned, network-disabled container command with a read-only workspace and exact writable-path mounts, but it does not launch Docker. The execution approval now binds the Docker image digest, workspace identity, exact command/mounts, runtime limits, and SHA-256 contents of every scoped file; editing a file invalidates prior approval. The Docker builder overrides the image entrypoint, requires the image to be preloaded locally, and caps memory, CPU, PIDs, file descriptors, and individual writable-file size. A read-only host preflight rejects symlink path components, hard-linked files, missing targets, and writable directories. A private staging primitive copies only explicitly scoped regular files (excluding unlisted files such as `.env`) into a temporary workspace with bounded size and safe file modes; the host preflight requires that no extra files or directories appear in that staged tree. A reviewable sandbox manifest exposes the exact command and approval fingerprint without starting execution. A context-managed preparation session stages only approved files and cleans up the private copy on exit. These primitives do not close every TOCTOU race. No executor exists and no generated command is run.

## Persistence boundary

The persistence boundary is now described by structural contracts in `orchestrator/storage_interfaces.py` for run state, queue leases, human approvals, request quotas, token budgets, and provider-request journaling. SQLite remains the only implemented backend; protocol conformance tests ensure the current adapters satisfy the declared surface. The remote PostgreSQL adapter and shared transaction/session implementation are not yet present. An optional HTTPS client for the signed handoff anchor now uses verified TLS, strong ETags, conditional compare-and-swap, bounded responses, and fail-closed transport handling. It is only a client contract: no remote service is deployed or configured, and the journal is not yet externally anchored in production. See [HTTPS handoff-anchor service contract](docs/handoff-anchor-http-contract.md).

The read-only cross-store task-resume inspector now correlates queue state, immutable saved artifacts, and content-free provider request events. A separate operator-only reconciliation CLI can record provider-side evidence and requeue a blocked task only after an explicit confirmed_not_received attestation. It prevents automatic reissue of ambiguous or already-answered provider calls and recommends manual reconciliation where billing or response delivery is uncertain. It does not claim leases, resume tasks, or bypass existing approval and budget gates. See [Cross-store task resume inspection](docs/task-resume-recovery.md).

## Safe self-improvement

The project now specifies an evidence-based learning loop: collect scoped run evidence, evaluate outputs, quarantine candidate lessons, turn validated lessons into regression tests, and propose feature-branch changes for human review. The loop is not yet implemented as an active worker; it cannot grant approvals, change safety policy, merge, or deploy itself. See [Safe autonomous learning](docs/self-improvement.md) and [Roadmap](docs/roadmap.md).

## Design principles

- No private repository connection or application-source access.
- No provider API key is required for the orchestration core.
- Provider adapters must be optional and must never silently fall back to paid models.
- Every task has an explicit scope and bounded input.
- Model outputs are untrusted data and require validation.
- Test claims require actual commands and recorded results.
- No automatic merge or unreviewed deployment.

## Next milestones

1. Finish SQLite schema migration coverage and verify the full branch review.
2. Connect the GitHub Issue Form to a durable cross-run queue and quota ledger for ephemeral GitHub Actions workers.
3. Implement an actual isolated, opt-in sandbox backend that enforces the validated plan and explicit approval gates.
4. Expand role-specific evaluation fixtures and adversarial regression tests; deterministic output-contract fixtures now cover all six roles. A bounded post-run workspace audit now verifies that only explicitly writable files changed. A deterministic independent auditor now checks required planning/implementation/QA evidence, explicit QA status, observed changed paths against task scope and the engineer's declared file list, and supplied security findings; it emits severity-ranked blockers. A coordinator-facing audit handoff converts that report into either a remediation request or a recommendation for human acceptance review. This handoff does not advance workflow state, retry work, or grant approval. A bounded remediation-cycle planner can now turn blocking findings into a parent-linked, scope-preserving correction request, cap attempts (default three, hard maximum five), record fresh re-audit outcomes, and stop on pass or exhaustion. The planner exposes the exact pending request for a separate approval step; it does not dispatch an agent, enqueue work, modify files, or grant approval.

See [Architecture](docs/architecture.md), [Roadmap](docs/roadmap.md), [Provider setup](docs/provider-setup.md), [Autonomous operations](docs/autonomous-operations.md), and [Agent rules](AGENTS.md).
