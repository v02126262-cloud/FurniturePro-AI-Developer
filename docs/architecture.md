# Initial Architecture

## Design goals
- Cloud-first operation from a mobile device.
- Free model and infrastructure tiers only.
- GitHub is the source of truth.
- Human approval for risky writes and all merges.
- No always-on paid servers.
- Specialist roles are logical agents with separate prompts and scoped tools; they do not need separate paid deployments.

## Planned workflow
1. Owner submits a task.
2. Orchestrator reads the task and repository state.
3. Architect produces a scoped plan and identifies risks.
4. Specialist role prepares a focused change on a task branch.
5. Tester runs relevant checks in available CI or cloud workspace.
6. Independent reviewer inspects the diff and test evidence.
7. Orchestrator reports results and opens a Pull Request.
8. Owner reviews and decides whether to merge.

## Planned roles
- Orchestrator / Technical Lead
- Kotlin Multiplatform Engineer
- Database and SQLDelight Engineer
- UI / UX Engineer
- QA and CI Engineer
- Independent Code Reviewer

## Initial technology direction
- GitHub repository for prompts, policies, and orchestration code.
- GitHub Actions for event-driven automation within free quotas.
- A free-tier hosted inference API selected only after verifying current model availability, rate limits, data handling, and whether a payment method is required.
- A provider-neutral model adapter so the system can change providers without rewriting the agents.
- Python is the initial candidate for orchestration because it is lightweight and works well in cloud CI.

## Not decided yet
- Final model provider and model ID.
- Whether orchestration uses a small custom Python runner or an agent framework.
- Exact GitHub App / token permission model.
- Whether Codespaces is needed; prefer Actions for repeatable CI and use interactive cloud workspaces only when necessary.

## Cost guard
No workflow may provision paid infrastructure or switch to a paid model tier automatically. Quota exhaustion must stop the run and produce a clear report.
