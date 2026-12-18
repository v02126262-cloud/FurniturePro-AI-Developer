# Architecture

## Target operating model

The AI Developer is an orchestrator with specialist roles, not a collection of agents with unrestricted repository access.

### Components

- **Task intake:** accepts one bounded engineering task and a declared file scope.
- **Policy gate:** validates repository identity, base branch, risk classification, and trusted human approvals.
- **Repository reader:** read-only access to the private application repository; allowlisted text files only.
- **Coordinator:** creates a plan, tracks evidence, and assigns specialist reviews.
- **Specialists:** Kotlin Multiplatform, Android, Windows Desktop, SQLDelight/database, QA/CI, security, and independent reviewer.
- **Model router:** provider abstraction with explicit model selection, timeouts, token limits, and no silent paid fallback.
- **Sandbox:** isolated runner with bounded CPU/time, no persistent credentials, and controlled network access.
- **Change manager:** creates a task branch only after approval and prepares a diff for review.
- **Reporter:** records commit SHA, changed paths, test commands/results, risks, and PR URL.
- **Cost guard:** enforces per-run limits and stops when a configured budget is reached.

## Trust boundaries

1. Public AI Developer repository and its Actions workflows.
2. Private Furniture PRO repository.
3. External model provider.
4. Ephemeral CI runner.
5. Human approval and GitHub pull-request review.

No boundary is implicitly trusted. Public workflow triggers must not expose private-repository credentials to untrusted code or fork pull requests.

## Intended application workflow

- Read target: `v02126262-cloud/FurniturePro`.
- Read-only base: `feature/database-migrations`.
- Proposed write branch: `ai/task-<short-id>`.
- PR base: `feature/database-migrations`.
- Forbidden automated target: `main`.
- Merge: human only.

## Execution sequence

```text
Task
  -> Contract validation
  -> Human approval of scope
  -> Read-only evidence collection
  -> Technical Lead plan
  -> Specialist analysis
  -> Human implementation approval
  -> Isolated task branch
  -> Code changes
  -> Tests
  -> Independent diff review
  -> Human approval to publish
  -> Draft Pull Request
  -> Human review and merge
```

## Current stage

Stage 1 is intentionally offline and secret-free. No workflow in this stage can access the private application repository or invoke a model. Private-repository access and model execution are later, separately reviewed milestones.
