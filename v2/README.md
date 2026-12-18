# Furniture PRO AI Developer v2

A controlled, cloud-first multi-agent engineering system for the Furniture PRO application.

## Current status

The v2 branch now contains a **read-only executable prototype** at [runner](runner/README.md).
It reads the approved application branch, filters eligible text files, applies basic secret-pattern
redaction, and sends the resulting source bundle to Groq for a seven-role analysis sequence.

This is not yet a fully autonomous coding system. It has no application-repository write capability,
no automated test execution, no patch generation, and no PR workflow. The existing Colab prototype
remains unchanged. The runner has been committed but still requires a real environment execution
and security review before being treated as validated.

## Target workflow

1. Accept one bounded task and classify its risk.
2. Inspect the target repository and the exact approved base branch.
3. Build an evidence-backed plan and assign bounded specialist work.
4. Generate changes only in a dedicated task branch, after separate approval.
5. Run the available Android, Windows, unit, and database test suites.
6. Have an independent reviewer inspect the complete diff and test evidence.
7. Prepare a Pull Request targeting `feature/database-migrations`, after separate approval.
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

The current prototype executes seven analysis roles sequentially through one configured Groq model.
Separate model instances are not assumed to be available on a free tier.

## Repository boundaries

- AI system repository: `v02126262-cloud/FurniturePro-AI-Developer`
- Application repository: `v02126262-cloud/FurniturePro`
- Application base branch: `feature/database-migrations`
- The application's `main` branch is out of scope and must never be written.
- Every future application task must use a new isolated branch created from the verified approved base SHA.

## Next work

1. Run and validate the read-only runner in Colab using secrets, not notebook literals.
2. Improve path filtering, secret scanning, and evidence/citation output.
3. Add automated tests for safety boundaries and API error handling.
4. Only then design isolated patch generation behind explicit task and file-scope approvals.

See:
- [Runner setup](runner/README.md)
- [Safety and approval policy](SAFETY_AND_APPROVALS.md)
- [Implementation roadmap](ROADMAP.md)
- [Agent contracts](agents/README.md)
