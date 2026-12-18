# V2 implementation roadmap

## Phase 0 — Safety foundation (this commit)
- Dedicated v2 development track.
- Repository boundaries and approval policy.
- Explicit roles and phased rollout.

## Phase 1 — Read-only GitHub integration
- Connect only to `v02126262-cloud/FurniturePro`.
- Read repository metadata, branch head, file tree, build configuration, source, and tests.
- Verify the requested base branch exists and record its exact SHA.
- Exclude secrets, local properties, signing keys, generated binaries, and customer data.
- Produce a source-cited audit report.
- No branch creation, writes, commits, or PRs in this phase.

## Phase 2 — Multi-role engineering pipeline
- Orchestrator decomposes a bounded task.
- Kotlin Multiplatform, Android, Windows, Database, UI/UX, and QA roles produce scoped work.
- Independent reviewer checks evidence and contradictions.
- Agents must distinguish inspected facts, inferences, and recommendations.

## Phase 3 — Isolated patch generation
- Require explicit task approval and file scope.
- Create a unique task branch from the verified `feature/database-migrations` SHA.
- Generate a minimal patch; do not write to shared branches.
- Require separate approval for all protected database paths.

## Phase 4 — Verification
- Run offline/static checks first.
- Run Android and Windows builds/tests only in available, supported environments.
- Preserve complete logs and report unavailable environments honestly.
- Independent reviewer inspects the resulting diff and test evidence.

## Phase 5 — Pull Request handoff
- After explicit approval, push only to the isolated task branch.
- After separate explicit approval, open a PR targeting `feature/database-migrations`.
- Include scope, changed files, tests, risks, and reviewer findings.
- Never merge automatically.

## Release criteria

A phase is complete only when its implementation and tests exist in the repository and the
results are observed. A design document or successful model response alone is not completion.

## Cost constraint

Use free tiers and local/offline checks where possible. Before enabling any service with
possible charges, stop and request explicit approval. Free quotas and availability are not
guaranteed.
