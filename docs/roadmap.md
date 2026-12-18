# Roadmap

## Stage 1 — Safe foundation (this PR)

- [x] Define immutable repository and database boundaries.
- [x] Define the agent architecture and approval gates.
- [x] Add strict task contract validation.
- [x] Add secret-free Python CI.
- [ ] Human review and merge of this foundation PR.

## Stage 2 — Read-only audit

- Add a narrowly scoped read-only credential through GitHub Actions secrets.
- Restrict execution to trusted manual dispatch and protected branch context.
- Inspect allowlisted text files from `feature/database-migrations`.
- Redact secrets and enforce file/byte limits before model submission.
- Produce evidence-backed findings without code changes.

## Stage 3 — Model provider and cost controls

- Add provider interface and explicit model router.
- Add request, token, timeout, retry, and spend limits.
- Do not silently fall back to paid models.
- Confirm provider data handling before transmitting private source.

## Stage 4 — Human-gated implementation

- Require task-specific approval and an explicit file allowlist.
- Create isolated task branches only.
- Keep database paths blocked unless separate database approval is granted.
- Never write to the application base branch.

## Stage 5 — Tests and independent review

- Run relevant common, Android, and desktop tests where supported.
- Capture exact commands, environments, exit codes, and logs.
- Review the actual diff independently.
- Block publication on failed tests, missing evidence, or policy violations.

## Stage 6 — Draft PR delivery

- Open a draft PR against `feature/database-migrations` only after separate approval.
- Include changed files, test evidence, risks, and rollback notes.
- Require human review and merge.

## Cost policy

Prefer public-repository GitHub-hosted Linux runners and free model tiers where available. Free tiers and quotas can change; the system must enforce limits rather than assume unlimited usage. Avoid Windows runners unless a Windows-specific test is required.
