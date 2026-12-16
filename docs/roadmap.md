# Implementation Roadmap

## Phase 1 — Foundation
- [x] Create a dedicated private repository.
- [x] Establish a protected working branch for initial setup.
- [x] Define safety, cost, and approval rules.
- [x] Define the first specialist roles.
- [ ] Verify a free inference provider and model without enabling billing.
- [ ] Choose the smallest viable orchestration runtime.

## Phase 2 — Minimal orchestrator
- [ ] Add provider-neutral model client.
- [ ] Add task input and structured run report.
- [ ] Add context loader for the target GitHub repository.
- [ ] Add dry-run mode; no writes to the target repository.

## Phase 3 — Specialist workflow
- [ ] Add role-specific prompts and bounded handoffs.
- [ ] Add independent review stage.
- [ ] Add test-evidence collection.
- [ ] Add budget/quota stop conditions.

## Phase 4 — GitHub integration
- [ ] Use least-privilege GitHub permissions.
- [ ] Read target repository metadata and selected files.
- [ ] Create task branches only after approval.
- [ ] Prepare PRs; no automatic merge.

## Phase 5 — Pilot
- [ ] Run a read-only audit against Furniture PRO.
- [ ] Run one documentation-only task on a dedicated branch.
- [ ] Verify logs, cost controls, and approval gates.
- [ ] Expand to source changes only after the pilot passes.
