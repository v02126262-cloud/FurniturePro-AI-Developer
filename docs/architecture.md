# Architecture

## Product boundary

Furniture PRO AI Developer is an independent AI engineering workbench. It does not require, discover, or connect to a private application repository. A project may be described through user-provided task context and explicitly supplied files; external repository integrations are separate optional future work and are not part of the current core.

## Agent roles

- **Coordinator:** owns intake, task scope, state, and handoffs.
- **Technical Lead:** produces architecture, plan, and acceptance criteria.
- **Specialist Engineer:** prepares domain-specific implementation proposals.
- **QA Engineer:** defines reproducible checks and records evidence.
- **Security Reviewer:** checks secret handling, permissions, and unsafe assumptions.
- **Independent Reviewer:** checks the result independently and identifies blockers.

## Execution flow

```text
Task intake
  -> Bounded task validation
  -> Technical Lead plan
  -> Human plan approval
  -> Specialist engineering
  -> Human implementation approval
  -> QA evidence
  -> Independent review
  -> Human final acceptance
  -> Complete
```

The current state machine enforces these transitions deterministically. It does not execute agent prompts or call a model. Each stage's outputs are structured artifacts to be consumed by a future model adapter or human operator.

## Core modules

- `orchestrator/task_contract.py`: validates project label, task length, and explicit path scope.
- `orchestrator/agents.py`: role catalog, workflow phases, approval gates, and required-output validation.
- `tests/`: regression tests for task validation and workflow policy.

## Provider boundary

Model providers are not part of the core. Future adapters must implement a common interface, expose model identity, enforce timeouts and usage limits, and fail closed when a provider is unavailable. Paid fallback is prohibited unless a user explicitly configures it.

## Security and reliability

- Treat all model and user-supplied content as untrusted.
- Do not place API keys or personal data in source files or logs.
- Keep task inputs bounded and reject traversal paths and wildcards.
- Separate planning approval, implementation approval, and final acceptance.
- Never claim a test passed unless its actual run result is available.
- No repository writes, shell execution, or deployments are performed by this orchestration core.
