# V2 implementation roadmap

## Phase 0 — Safety foundation (completed)
- Dedicated v2 development track.
- Repository boundaries and approval policy.
- Explicit roles and phased implementation.

## Phase 1 — Read-only GitHub integration (prototype implemented; validation pending)
- Connect only to `v02126262-cloud/FurniturePro`.
- Read the approved `feature/database-migrations` branch and record its exact SHA.
- Enumerate the Git tree and select a bounded set of allowlisted text files.
- Exclude common secret, local-settings, signing, generated, and binary paths.
- Apply basic credential-pattern redaction before external model submission.
- Do not call GitHub write APIs.
- Remaining: execute in Colab, test failure cases, strengthen secret scanning, and review actual selected files.

## Phase 2 — Multi-role engineering pipeline (prototype implemented; validation pending)
- Run Technical Lead, KMP, Android, Windows, Database/SQLDelight, QA/CI, and Independent Reviewer roles.
- Pass bounded prior-role summaries and the same inspected evidence bundle.
- Require findings to distinguish facts, hypotheses, and recommendations.
- Remaining: add structured outputs, stronger evidence validation, retries/rate-limit handling, and automated tests.

## Phase 3 — Isolated patch generation (not started)
- Require explicit task approval and exact file scope.
- Create a unique task branch from the verified `feature/database-migrations` SHA.
- Generate a minimal patch; never write to shared branches.
- Require separate explicit approval for all protected database paths.

## Phase 4 — Verification (not started)
- Run offline/static checks first.
- Run Android and Windows builds/tests only in available, supported environments.
- Preserve complete logs and report unavailable environments honestly.
- Independent reviewer inspects the resulting diff and test evidence.

## Phase 5 — Pull Request handoff (not started)
- After explicit approval, push only to the isolated task branch.
- After separate explicit approval, open a PR targeting `feature/database-migrations`.
- Include scope, changed files, tests, risks, and reviewer findings.
- Never merge automatically.

## Release criteria

A phase is complete only when its implementation and tests exist in the repository and the
results are observed. A committed prototype or successful model response alone is not validation.

## Cost constraint

Use free tiers and local/offline checks where possible. Before enabling any service with
possible charges, stop and request explicit approval. Free quotas and availability are not guaranteed.
