# Roadmap

## Stage 1 — deterministic team core

- [x] Define provider-neutral agent roles.
- [x] Define explicit workflow phases and human approval gates.
- [x] Validate bounded task metadata and explicit path scope.
- [x] Add regression tests for policy boundaries.
- [x] Add deterministic phase-based role dispatch and in-memory append-only artifacts.
- [x] Verify CI on the current branch and review the implementation.

## Stage 2 — model adapters

- [x] Add a provider-neutral interface for text generation.
- [x] Add an opt-in OpenAI-compatible HTTPS adapter with explicit provider/model/endpoint.
- [x] Show provider/model identity in generation results.
- [x] Enforce request, timeout, input/output, response-byte, and aggregate usage ceilings.
- [x] Disable redirects, automatic retries, and provider fallback.
- [x] Keep deterministic offline adapters for tests.
- [x] Document and pin an OpenRouter :free model profile with current free-tier limits; re-verify pricing/availability before live use.

## Stage 3 — coordinator and artifacts

- [x] Add structured in-memory task records, role assignments, and append-only role artifacts.
- [x] Add an explicit SQLite store for persistent run history and immutable artifacts.
- [x] Add recovery/resume policy: persist after each role and skip saved role outputs on restart.
- [x] Add SQLite run-store schema compatibility tests (fresh, legacy-unversioned, and future-version rejection).
- [x] Add an atomic SQLite daily quota ledger and gateway enforcement for deployments with durable shared storage.
- [x] Add a lease-based SQLite task queue with atomic claims, lease expiry/reclaim, worker ownership checks, and independent heartbeat renewal during long provider calls.
- [x] Define typed portable fenced-queue and fenced-run-store protocols with generation-bearing claim identity; implement SQLite and PostgreSQL adapters, verify generation-preserving renewal, generation-advancing reclaim, stale-claim rejection, and same-file enforcement for the SQLite adapter. PostgreSQL controller recovery is now exercised through the portable protocols; automatic worker-service deployment remains open.
- [x] Add a bounded polling worker loop with stop checks, capped idle backoff, per-iteration reporting, and offline tests; persistent service supervision and cross-host shared storage remain separate deployment work.
- [x] Add an append-only SQLite lifecycle journal committed atomically with queue state transitions, including bounded stop/requeue reasons.
- [x] Add explicit audited requeue of blocked tasks with backward-compatible event-journal migration.
- [x] Add a bounded GitHub Issue Form for manual task intake.
- [x] Add a read-only GitHub Issues adapter with strict issue-body validation and bounded responses.
- [x] Add idempotent issue-to-SQLite-queue ingestion; changed task bodies are reported as conflicts, never silently overwritten.
- [x] Add an explicit manual CLI for issue ingestion with a required database path and no task execution.
- [x] Add PostgreSQL migration 0001 for run snapshots, immutable artifacts, fenced queue rows, and append-only queue events. It is the first entry in the thirteen-migration checksum-verified chain and is applied against real PostgreSQL 15–18 in CI.
- [x] Add PostgreSQL migration 0002 for approvals, request quotas, exact-token reservations, provider request/usage journals, and free-tier evidence, including the token-budget serialization guard and per-attempt terminal-event uniqueness. The complete migration chain is server-validated on PostgreSQL 15–18.
- [x] Implement PostgreSQL DB-API adapters for queue, fenced run/artifact, approvals, request quota, token budget, provider journal/telemetry, and free-tier evidence. Real PostgreSQL 15–18 integration CI covers the adapters, migration and backup/restore behavior, multi-process races, and controller recovery. Keep the same-file SQLite fence explicitly SQLite-only.
- [x] Implement PostgreSQL issue-source identity and normalized task digest with atomic queue/event insertion; duplicate submissions are no-ops and changed task bodies conflict. Add concurrent-ingestion integration coverage on PostgreSQL 15–18.
- [x] Wire the explicit issue-ingestion CLI to the opt-in PostgreSQL adapter; PostgreSQL DSNs remain environment-injected and schema migration requires an explicit flag.
- [ ] Integrate queued workers with shared quota reservation/settlement and human approval checks; keep autonomous dispatch disabled until operator-controlled external database setup and recovery gates pass. See [Durable cross-run state contract](durable-state-contract.md).
- [x] Add an append-only, scope-bound SQLite approval ledger for intake, plan, implementation, sandbox execution, and final acceptance; enforce it in the controller and final queue-completion gate when configured.
- [x] Add a local manual approval-recording CLI that requires explicit database paths and never starts execution.
- [x] Require exact-scope durable human intake approval before a queued task can enter its first provider call; blocked-task requeue remains explicit and audited.
- [x] Connect assigned agent roles to the provider gateway with strict JSON output validation.
- [x] Make every SQLite-backed agent role handoff explicit and auditable with persisted artifact digests, idempotent event keys, and resume-time reconciliation.
- [x] Validate structured agent outputs and restored task/artifact snapshots before accepting an agent handoff.
- [x] Add an optional HTTPS handoff-anchor client with verified TLS, bounded payloads/timeouts, strong ETags, conditional compare-and-swap, and fail-closed error handling; no endpoint is configured.
- [x] Wire optional signed external-anchor verification into controller resume and reconcile the anchor after each durable role handoff; bootstrap is an explicit operator action and missing anchors fail closed.
- [x] Add versioned signing-key IDs, bounded verification keyrings, backward verification for legacy envelopes, and a documented staged rotation procedure; secret-manager provisioning remains deployment work.
- [x] Add a reference WSGI anchor service with runtime bearer-token journal allowlists, server-side HMAC verification, SQLite WAL/FULL durability settings, atomic conditional writes, monotonic sequence/fork rejection, and append-only revision history; add offline service tests, including competing OS processes and SQLite online-backup restoration. Additional local tests cover service reinitialization after a committed write with a discarded response, and staged verification-key rotation. These are local integration tests, not evidence of a deployed remote service.
- [ ] Deploy and independently secure the remote anchor service; verify atomic server-side CAS under real concurrent clients, authorization, durability, backup/restore, key rotation, and rollback/fork rejection before production activation.

## Stage 4 — isolated execution sandbox

- [x] Add a non-executing sandbox-plan validator for explicit command allowlists, exact writable-path scope, and resource ceilings.
- [x] Add a non-executing Docker argv builder with digest-pinned images, exact entrypoint override, no image pulls, and hardened container flags.
- [x] Enforce a 10 MiB per-file write ceiling plus file-descriptor, memory, CPU, PID, and temporary-filesystem limits.
- [x] Add a deterministic Docker runtime fingerprint covering image digest, workspace, command, mounts, and runtime limits.
- [x] Bind approval to SHA-256 content digests for every explicitly scoped workspace file; edits invalidate prior approval.
- [x] Persist and verify the Docker runtime fingerprint in the approval ledger before execution.
- [x] Bind the image digest and workspace identity into sandbox approvals before any executor exists.
- [x] Add an explicit approval verifier that rebuilds the exact invocation and rejects stale or superseded decisions.
- [x] Add a reviewable, data-only sandbox manifest for human inspection before an approval decision.
- [x] Add a context-managed preparation session that stages exact files and builds the manifest against the staged copy.
- [x] Add read-only host workspace preflight for canonical paths, symlink components, regular-file-only mounts, and hard-link rejection.
- [x] Add private staging that copies only explicitly scoped files, rejects symlinks/hard links, checks source stability, and excludes unlisted files/secrets.
- [x] Add a post-run audit that rejects unapproved file changes and unsafe workspace mutations.
- [x] Write the trusted executor security contract and failure semantics.
- [x] Add a bounded process supervisor with aggregate output accounting, wall-clock deadline, terminate/kill escalation, and fake-adapter tests.
- [x] Add fd-based private staging of exact scoped files with O_NOFOLLOW traversal, source-stability checks, bounded copies, and cleanup tests.
- [ ] Integrate staged-session ownership, exact approval revalidation, and immediate pre-launch workspace verification into one trusted execution entry point; direct mutable source-workspace checks alone do not close TOCTOU races.
- [ ] Add a trusted OS process adapter and Docker launcher with rootless-daemon/image preflight, container-ID tracking, and independently enforced limits.
- [ ] Add isolated workspaces, default-deny networking, and explicit execution approval enforcement.

## Stage 5 — quality and evaluation

- [x] Add deterministic output-contract fixtures for all six agent roles and verify exact required keys.
- [x] Add a data-only comparison report requiring identical benchmark/task digests and explicitly attributed human ratings.
- [x] Add a versioned synthetic furniture-engineering benchmark suite with task digests and weighted review rubrics.
- [x] Add data-only weighted human rubric scoring bound to task/output digests and reviewer identity.
- [x] Add an explicit single-task benchmark runner through a caller-supplied bounded provider gateway.
- [x] Add sequential multi-model campaign orchestration across the registered benchmark tasks.
- [x] Add append-only SQLite storage for content-free campaign reports.
- [x] Add an explicit local review-bundle exporter with output-digest verification, exclusive file creation, and no raw-completion persistence in campaign history.
- [x] Add a deterministic no-network campaign preflight planner for per-model request, prompt, output, character and declared token ceilings; no provider calls, quota reservations or cost claims.
- [x] Persist reviewer-attributed rubric scores bound to exact successful campaign outputs.
- [x] Add read-only historical analytics by model and furniture-engineering category.
- [x] Add read-only benchmark timelines and cautious candidate quality-regression signals requiring multiple reviewers.
- [x] Add a unified read-only JSON report command for local benchmark history.
- [x] Capture exact provider-reported token counts and add source-attributed, effective-dated token cost accounting (no default prices).
- [x] Journal provider request start and response/ambiguous transport outcomes without storing prompt or completion text; keep crash/timeout ambiguity visible until append-only operator reconciliation.
- [ ] Add provider-backed quality scoring with reproducible datasets and explicit cost accounting.
- [x] Add regression coverage for prompt injection, malformed outputs, missing approvals, and provider failures.
- [x] Add deterministic independent audit of task evidence, scope, QA status, workspace audit result, and supplied security findings.
- [x] Route audit outcomes to remediation or human-acceptance review without automatic workflow advancement.
- [x] Add a parent-linked remediation planner with unchanged file scope, explicit authorization lookup, fresh re-audit outcomes, and a bounded retry ceiling.
- [ ] Persist remediation-cycle state and connect approved requests to the durable task queue with idempotent dispatch.
- [ ] Measure task completion quality and cost with verified token/pricing data and independently reviewed benchmark outcomes.
- [ ] Require independent review before a task is marked complete.

## Stage 6 — safe autonomous learning

- [x] Specify an evidence-based self-improvement loop and autonomy levels in [Self-improvement](self-improvement.md).
- [x] Add a durable, provenance-bound SQLite evidence and feedback ledger.
- [x] Separate quarantined candidate lessons from the explicitly human-approved playbook.
- [x] Add deterministic candidate-risk signals for low evidence diversity, model-only evidence, repeated content, sensitive-data patterns, injection-like instructions, and same-scope approved lessons.
- [ ] Add semantic contradiction detection, calibrated poisoning thresholds, and broader privacy/overfitting evaluation; current signals are conservative warnings, not proof.
- [x] Export only latest-human-accepted lessons as deterministic, digest-bound, data-only regression datasets.
- [x] Add a deterministic declaration-coverage evaluator for versioned cases; it checks explicit lesson-digest references only and is not semantic or behavioral proof.
- [ ] Generate bounded feature-branch proposals with evidence, cost, and rollback notes.
- [x] Make approved lessons available to agent prompts through an explicit ledger and scope supplied to the controller; record digest citations in persisted role artifacts for traceability.
- [x] Generate deterministic citation-coverage reports from persisted role artifacts against the approved lesson dataset.
- [ ] Integrate the learning loop with a durable worker and explicit provider budgets.
- [ ] Keep policy changes, permission changes, merges, and deployments human-only.

## Cost policy

Prefer free/local options when available, but never assume free tiers are unlimited or permanent. Enforce configured usage ceilings. No paid fallback without explicit user configuration.

## Out of scope for this core

Private repository credentials, automatic source inspection, application code changes, Git pushes, pull requests, and automatic merges without explicit authorization.


## Operational visibility

- [x] Add a deterministic read-only operations report for queue state, run phases, provider outcomes/token totals, latest human decisions, pricing records, and benchmark campaigns.
- [x] Require an explicit database path; use a read-only SQLite connection and report missing components as unavailable.
- [x] Exclude task content, prompts, completions, credentials, and provider identities from the report.
- [x] Persist daily token limits and show exact usage, active reservations, and safe remaining aggregate budget in the read-only dashboard.
- [ ] Build an interactive UI only after the underlying worker, executor, and budget controls are production-ready.


## Daily token-budget controls

- [x] Add append-only exact-token daily usage ledger, separated by provider/model and UTC day.
- [x] Require exact provider-reported token counts when a daily token limit is configured; unknown usage pauses further calls.
- [x] Persist immutable daily token-budget policy history and expose deterministic remaining-usage metadata for future dashboard integration.
- [x] Add atomic SQLite per-request token reservations, exact settlement, fail-closed handling for unknown usage, and dashboard visibility of active reservations.
- [ ] Integrate provider-specific hard output-token caps where each API supports them; local reservation is only as reliable as the declared per-request bound.
- [x] For SQLite queued execution, require queue and run state to share one SQLite file; atomically verify live claim ownership and persist each run update under one IMMEDIATE transaction. Split-database SQLite execution is rejected; PostgreSQL uses a single transactional database connection for queue fencing and run/artifact writes.
- [x] Add an append-only, source-attributed free-tier verification registry with expiry/recheck dates and opt-in gateway enforcement.
- [ ] Keep provider switching manual until duplicate-call, request-idempotency, and cross-provider cost semantics are explicitly reviewed.


## PostgreSQL persistence implementation

- [x] Add migration 0006 to block TRUNCATE on every append-only evidence table; verify the full migration chain and real-server rejection on PostgreSQL 15–18.
- [x] Add migration 0007 to protect monotonic request counters and permanent token-budget guard rows, and require a matching terminal event before releasing active token reservations.
- [x] Add migration 0008 to require a matching reserved event at commit and link new terminal reservation events to exact immutable token-usage rows.
- [x] Add migration 0009 to distinguish conclusive preflight `not_sent` outcomes from ambiguous provider transport outcomes.
- [x] Add migration 0010 to bind token reservations to provider attempts, persist `dispatch_intent` before adapter invocation, and release only reservations proven not dispatched; legacy/unlinked reservations remain fail-closed.
- [x] Add migration 0011 for the PostgreSQL append-only, globally hash-chained agent handoff journal, including database-level UPDATE/DELETE/TRUNCATE protection.
- [x] Add migration 0012 and PostgreSQL storage for revisioned remediation cycles, immutable attempts, and atomic exact-scope-approved queue dispatch; PostgreSQL 15–18 CI passed.\n- [x] Add migration 0013 and PostgreSQL storage for generation-fenced Docker recovery claims and append-only evidence; PostgreSQL 15–18 CI passed.\n- [ ] Add a read-only PostgreSQL recovery verifier/coordinator with repeatable-read snapshots, generation-history validation, bounded classification, and no automatic resume.
- [x] Add a PostgreSQL handoff-journal adapter with idempotent writes, concurrent-writer serialization, and read-only full-chain verification.
- [x] Add a bounded PostgreSQL worker iteration and loop API that requires shared request quota, provider journal, durable approvals, read-only replay-safety inspection, and the PostgreSQL handoff journal before provider work; production service deployment remains blocked.

- [x] Add transactional PostgreSQL migration 0001 for queue, run snapshots, and immutable artifacts; apply the full migration chain on PostgreSQL 15–18 in CI.
- [x] Add transactional PostgreSQL migration 0002 for approvals, request quotas, token reservations, provider request/usage journals, and free-tier evidence; apply the full migration chain on PostgreSQL 15–18 in CI.
- [x] Implement the initial DB-API PostgreSQL fenced task-queue adapter with one-row `FOR UPDATE SKIP LOCKED` claiming, capability/role filtering, monotonically increasing generations, atomic event writes, renewal, assertion, completion, and blocking.
- [x] Add fake-connection unit tests for PostgreSQL queue protocol conformance, SQL shape, generation behavior, expiry rejection, and transaction rollback.
- [x] Implement PostgreSQL fenced run/artifact persistence: lock and verify exact live queue generation, then atomically persist workflow state and immutable artifacts in the same PostgreSQL transaction; recheck lease using the database clock before commit; add stale-generation and expiry tests.
- [x] Implement PostgreSQL append-only approval ledger with exact scope-digest checks and latest-decision semantics.
- [x] Implement PostgreSQL atomic daily request quota reservation using a conditional upsert that cannot exceed the configured provider/day limit.
- [x] Implement PostgreSQL exact-token budget policy, usage, active reservation, and settlement operations serialized by a provider/model guard row; fail closed on unknown token usage.
- [x] Implement PostgreSQL provider request start/terminal journal, operator reconciliation, and content-free telemetry adapters.
- [x] Implement PostgreSQL source-attributed free-tier verification registry with latest-evidence and expiry checks.
- [x] Add disposable PostgreSQL services to CI; apply all eleven migrations in isolated schemas and exercise current adapters on PostgreSQL 15–18, including SKIP LOCKED, stale-generation persistence, issue-intake concurrency, request-quota races, token-reservation races, and backup/restore.
- [x] Add real cross-process PostgreSQL tests proving independent workers claim distinct tasks and concurrent processes cannot oversubscribe a shared request quota.
- [x] Expand validation across PostgreSQL 15–18, multi-process lease-reclaim/save races, stale-worker fencing, worker/process crash recovery, migration rollback, ordered-prefix upgrades from every valid prefix (versions 1–12), and disposable backup/restore rehearsal. Production backup automation, deployment-specific retention/encryption configuration, and signed-off restore drills remain open; the operator procedure is in [PostgreSQL operations runbook](postgresql-operations-runbook.md).
- [x] Extend PostgreSQL fenced run persistence with real-server tests for concurrent reclaim-versus-save races and SQLite/PostgreSQL artifact conformance.
- [x] Implement PostgreSQL approval, request quota, token budget, provider journal/telemetry, and free-tier adapters.
- [x] Add a PostgreSQL migration runner that hashes exact migration bytes, verifies the complete applied prefix, rejects gaps/unknown versions/checksum drift, serializes application, and commits each migration with its checksum-ledger row; real PostgreSQL tests cover idempotence, drift, gaps, and atomic rollback after failure.
- [ ] Complete the full SQLite/PostgreSQL shared adapter-conformance suite. Selected common behavior contracts already run against both backends for queue, run-store, approvals, quotas, token budget, provider journal, free-tier evidence, and repository-scoped issue intake; complete parity remains open.
- [x] Define a forward-only migration policy: verified pre-upgrade backup, transactional failure rollback, no destructive down-migrations, and recovery by restoring backup or applying a reviewed forward correction.
- [x] Add an automated disposable backup/restore rehearsal to PostgreSQL CI for server versions 15–18; it verifies migration ledger/checksums and representative queue/run-artifact/approval data after `pg_dump`/`pg_restore`. This is test evidence only, not production backup automation or a complete operator restore runbook.
- [ ] Define and rehearse supported schema-upgrade paths from every prior version before production use.
- [x] Use portable persistence protocols in queued-task controller resume for SQLite and PostgreSQL; real-server recovery tests cover resume and reclaimed-claim rejection. Automatic worker deployment, quota/approval wiring into a durable worker service, and remote execution remain open.
