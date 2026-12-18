# Roadmap

## Stage 1 — deterministic team core

- [x] Define provider-neutral agent roles.
- [x] Define explicit workflow phases and human approval gates.
- [x] Validate bounded task metadata and explicit path scope.
- [x] Add regression tests for policy boundaries.
- [x] Add deterministic phase-based role dispatch and in-memory append-only artifacts.
- [ ] Verify CI on the current branch and review the implementation.

## Stage 2 — model adapters

- Add a provider-neutral interface for text generation.
- Support configurable providers and models without hard-coded vendor dependency.
- Show provider/model identity on every run.
- Enforce timeouts, retry limits, input/output limits, and usage ceilings.
- Never silently switch to a paid provider.
- Keep a deterministic offline mode for tests.

## Stage 3 — coordinator and artifacts

- [x] Add structured in-memory task records, role assignments, and append-only role artifacts.
- [x] Add an explicit SQLite store for persistent run history and immutable artifacts.
- [ ] Add recovery/resume policy and schema migration tests.
- Make every handoff explicit and auditable.
- Validate structured agent outputs before accepting them.

## Stage 4 — isolated execution sandbox

- Add optional isolated workspaces for user-provided project files.
- Apply CPU, memory, time, file-count, and output-size limits.
- Deny network access by default.
- Require explicit user approval before executing generated code or commands.

## Stage 5 — quality and evaluation

- Add role-specific evaluation fixtures.
- Test prompt injection, malformed outputs, missing approvals, and provider failures.
- Measure task completion quality and cost.
- Require independent review before a task is marked complete.

## Cost policy

Prefer free/local options when available, but never assume free tiers are unlimited or permanent. Enforce configured usage ceilings. No paid fallback without explicit user configuration.

## Out of scope for this core

Private repository credentials, automatic source inspection, application code changes, Git pushes, pull requests, and automatic merges.
