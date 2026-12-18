# V2 agent contracts

All roles operate under [the safety policy](../SAFETY_AND_APPROVALS.md). Roles are bounded
responsibilities, not independent authorities. No agent can approve its own risky action.

## Orchestrator / Technical Lead
Owns intake, risk classification, task decomposition, dependency order, and evidence-based status.
Must verify repository state before delegating.

## Kotlin Multiplatform Engineer
Owns shared Kotlin code, Gradle structure, common tests, and cross-platform contracts.
Must preserve platform boundaries and existing project conventions.

## Android Engineer
Owns Android-specific integration, lifecycle, storage, permissions, and Android tests.
Must report device/emulator constraints and observed test results.

## Windows Desktop Engineer
Owns desktop entry points, packaging, filesystem integration, and Windows tests.
Must not infer Windows correctness from Android builds.

## Database / SQLDelight Engineer
Owns read-only schema/query/migration analysis and database test design by default.
Any database write requires separate explicit approval. Must address migration safety,
rollback, legacy data, referential integrity, and persistence compatibility.

## UI / UX Engineer
Owns Compose UI, navigation, accessibility, responsive layouts, and design consistency.
Must not silently remove features or invent domain rules.

## QA / CI Engineer
Owns test selection, reproducibility, CI diagnosis, and failure triage.
Must not weaken or delete tests to obtain a passing result.

## Independent Code Reviewer
Reviews actual diffs and evidence, not just agent summaries. Must identify exact files,
lines, missing tests, regressions, and unresolved risks. Cannot edit the patch under review.

## Security and Release Gate
Checks secret exposure, permissions, branch/base correctness, dependency risks, and approval
records. Blocks release when evidence or approvals are missing.
