# Furniture PRO AI Developer v2

A controlled, cloud-first multi-agent engineering system for the Furniture PRO application.

## Current status

This directory is the v2 implementation track. The existing Colab prototype remains unchanged.
This scaffold defines the safety boundaries and staged implementation; it is not yet an operational
autonomous coding system.

## Target workflow

1. Accept one bounded task and classify its risk.
2. Inspect the target repository and the exact approved base branch.
3. Build an evidence-backed plan and assign bounded specialist work.
4. Generate changes only in a dedicated task branch.
5. Run the available Android, Windows, unit, and database test suites.
6. Have an independent reviewer inspect the complete diff and test evidence.
7. Prepare a Pull Request targeting `feature/database-migrations`.
8. Stop for human review. Never merge automatically.

## Team

- Orchestrator / Technical Lead
- Kotlin Multiplatform Engineer
- Android Engineer
- Windows Desktop Engineer
- Database / SQLDelight Engineer
- UI / UX Engineer
- QA / CI Engineer
- Independent Code Reviewer
- Security and Release Gate

Agents are logical roles. They may share one model provider initially; separate model instances
are not assumed to be available on a free tier.

## Repository boundaries

- AI system repository: `v02126262-cloud/FurniturePro-AI-Developer`
- Application repository: `v02126262-cloud/FurniturePro`
- Application base branch: `feature/database-migrations`
- The application's `main` branch is out of scope and must never be written.
- Every application task uses a new isolated branch created from the verified approved base SHA.

## Initial implementation strategy

Start with read-only repository inspection. Add write capability only after read-only inspection,
secret handling, branch isolation, diff review, and approval gates have tests.

See:
- [Safety and approval policy](SAFETY_AND_APPROVALS.md)
- [Implementation roadmap](ROADMAP.md)
- [Agent contracts](agents/README.md)
