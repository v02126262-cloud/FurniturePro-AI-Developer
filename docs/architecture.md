# Furniture PRO AI Developer

A standalone, provider-neutral AI engineering team. It can be used for Furniture PRO or any other software project, but it does not connect to any application repository by default.

## Mission

Build a coordinated team of AI roles that can understand a bounded task, plan a solution, delegate specialist work, validate tests, perform independent review, and report a result. The orchestration core is developed independently of any target application's source code.

## Agent team

- **Coordinator:** task intake, scope, handoffs, and status.
- **Technical Lead:** architecture, implementation plan, and acceptance criteria.
- **Specialist Engineer:** domain-specific design and implementation proposal.
- **QA Engineer:** reproducible test plan and evidence.
- **Security Reviewer:** secrets, data handling, and permission boundaries.
- **Independent Reviewer:** separate review and blocker report.

## Current implementation

**Autonomous Core — foundation in progress.** The repository contains bounded task validation, a provider-neutral role catalog, a deterministic workflow state machine, a provider gateway contract with per-run request/character budgets, and phase-based role handoffs with append-only artifacts. Human approval is required before specialist implementation, before QA stage, and before final completion. The dispatcher validates role ownership, complete output contracts, artifact size, and duplicate IDs. SQLite and PostgreSQL task-queue adapters persist pending tasks, atomically lease work, support lease expiry/reclaim, and require the current generation-bearing claim for renewal and completion. PostgreSQL run snapshots and immutable artifacts are atomically persisted with the exact live queue claim in one transaction; the controller rejects stale generations and resumes only missing role outputs after reclaim. A GitHub Issue Form collects project label, task description, and explicit allowed paths as a manual intake front end; `issue_intake.py` strictly parses its four required sections, checks the safety acknowledgement, and reuses the shared task contract validator. It does not trigger execution. It blocks every phase handoff until all roles assigned to the current phase have recorded their required artifacts (except an explicit move to BLOCKED). An optional SQLiteRunStore persists run state and append-only artifacts only when explicitly constructed with a database path; task specifications, assignments, and existing artifacts cannot be silently rewritten. No database is opened automatically. The adapter makes a live provider request only when an application explicitly constructs it and calls generate(). These modules do not access external repositories, execute shell commands, or perform Git operations.

## Read-only GitHub issue adapter

`GitHubIssueSource` is an opt-in, read-only adapter for open issues in the explicitly configured repository. It uses the fixed GitHub API host over HTTPS, sends GET only, optionally reads a token from one named environment variable, requests at most 50 issues, and bounds response bytes and timeout. It ignores pull requests and ordinary issues, accepts only the `AI task:` title prefix, verifies that each issue URL belongs to the configured repository, and validates the issue-form body through the existing strict parser. Invalid task forms are returned as bounded rejection records rather than silently entering a queue.

The adapter does not add labels, assign, comment, close, claim, call an AI provider, or run code. `PostgreSQLIssueIntake` now atomically records repository/issue identity, normalized task digest, queue row, and enqueue event in one transaction. Repeated identical submissions are no-ops; changed task bodies are reported as conflicts and never overwrite accepted work. The CLI exposes both explicit SQLite and opt-in PostgreSQL ingestion modes; PostgreSQL DSNs are read from a named environment variable, and schema changes occur only when `--apply-migrations` is explicitly supplied. Neither mode claims issues, calls a model, or starts execution. External database configuration, human approval transitions, and operational recovery must be integrated and reviewed before any worker may execute tasks. GitHub Actions' ephemeral local filesystem is not a suitable shared queue.

## Idempotent issue ingestion

`ingest_issue_batch` maps each validated GitHub issue to a deterministic repository-scoped queue ID. For the default AI Developer repository, SQLite retains the historical `gh-<issue-number>` format so existing local queues remain compatible. Other repositories use `gh-<12-character-repository-digest>-<issue-number>`, the same shared identity function used by PostgreSQL. Repeated polling of an unchanged issue is idempotent; if two SQLite intake processes race to insert the same issue, the losing process rereads the winning row and reports `already_present` when its task is identical. If the stored task differs from the current issue body, the adapter reports a conflict and preserves the original task rather than silently rewriting it. When a custom repository encounters an old unscoped `gh-<issue-number>` row, intake fails closed with a manual-review conflict because the old row does not prove which repository owns it. Task capabilities, role requirements, and priority are preserved. Invalid form submissions remain in the rejection report and are not enqueued. The function requires an explicitly constructed SQLite queue and does not claim or modify the source issue.

## Manual issue-ingestion command

The optional CLI can use an explicit SQLite path with `python -m orchestrator.ingest_issues --database ./ai-developer-queue.sqlite`, or an opt-in PostgreSQL DSN environment variable with `python -m orchestrator.ingest_issues --postgres-dsn-env AI_DEVELOPER_DATABASE_URL`. Add `--apply-migrations` only when intentionally applying pending checksum-verified PostgreSQL migrations. It reads open task issues, validates them, performs idempotent queue ingestion, and prints counts only. A GitHub token is optional for public read access and, when used, is read only from the named environment variable (default `GITHUB_TOKEN`). Exactly one storage backend must be supplied; no default database or DSN is selected. It never prints secrets, claims work, calls a model, or starts task execution. PostgreSQL mode requires the optional `psycopg` package.


## Queue completion requires final acceptance

The `complete_accepted_task` boundary is the only supported workflow-aware completion helper. It refuses to mark a queue item completed unless the workflow is in `COMPLETE` and records plan approval, implementation approval, passing QA, passing independent review, and final human acceptance. Queue lease ownership and expiry checks still apply after approval. This helper does not create approvals; it only verifies evidence already present in the workflow state.



The queue supports lease renewal for long-running work. Only the current, unexpired lease owner can extend its lease; an expired or superseded worker must reclaim the task before continuing. This prevents a slow worker from silently extending ownership after another worker has reclaimed the task. A blocked task can be returned to pending only through an explicit `requeue(task_id, actor_id, reason=...)` operation; block and requeue reasons are stored as bounded audit metadata; that action is recorded in the lifecycle journal. Existing event journals are migrated transactionally to recognize the new requeue event without losing prior history.

Every SQLite and PostgreSQL queue state transition is recorded in an append-only `queue_events` journal in the same transaction as the task update. Events capture task ID, event type, actor ID, UTC timestamp, prior/new status, attempt number, lease generation, and an optional bounded stop/requeue reason; they deliberately exclude task bodies, prompts, and credentials. `events_for(task_id)` returns the ordered history for audit and recovery diagnostics. A failed state transition rolls back its event as well, so the journal cannot claim a change that did not commit.

## Durable human approval ledger

`SQLiteApprovalLedger` and `PostgreSQLApprovalLedger` store append-only decisions for intake authorization, plan approval, implementation approval, sandbox command execution, and final acceptance. Task-stage decisions are bound to a SHA-256 fingerprint of the exact project, task text, and allowed-path list; sandbox-execution decisions instead bind to a fingerprint that also includes the exact argv, writable paths, and resource limits. A later rejection supersedes an earlier approval, and any task-scope change invalidates the previous decision. SQLite triggers prevent update/deletion of approval records. Existing approval journals are migrated transactionally when the intake stage is introduced, preserving all prior decisions. The dedicated sandbox-execution decision is reserved for a future execution backend; the current sandbox module only validates plans and never runs commands. When supplied to the resumable controller, the ledger blocks the first provider call until intake is authorized, and blocks specialist and QA provider calls until the matching stage is approved; when supplied to `complete_accepted_task`, it also requires durable final acceptance. The ledger is opt-in and requires an explicit database path. It records human decisions but does not itself authenticate the actor; the calling application must establish actor identity securely. A local manual entry point is available as `python -m orchestrator.record_approval` with explicit queue/ledger paths, task ID, stage, actor ID, and approve/reject decision. The `sandbox_execution` stage additionally requires a bounded JSON plan file, so approval cannot be reused after the command or its limits change. The CLI records evidence only and never starts execution; its actor ID is trustworthy only when supplied by a trusted local operator.

## Queue and durability boundary

The SQLite task queue is durable only when its database path is on storage that survives worker restarts and is shared by the workers. The PostgreSQL queue and its related persistence adapters provide a shared cross-process backend when configured against an external PostgreSQL service; PostgreSQL 15–18 are covered by the integration matrix. GitHub-hosted Actions runners are ephemeral, so a runner-local SQLite database is not a cross-run queue. PostgreSQL now provides an atomic, idempotent issue-intake adapter, but the explicit CLI still uses SQLite and no automatic worker is wired. Do not enable scheduled model calls until the CLI/service integration, external database operations and backups, durable quota accounting, and human approval transitions are integrated and reviewed.

## PostgreSQL persistence and recovery

The PostgreSQL backend is opt-in and uses an explicit DB-API connection factory; importing the package does not connect to a database. The ordered migration runner serializes concurrent migrators with a transaction-scoped advisory lock, verifies the complete applied migration prefix and SHA-256 checksums, and commits each schema change with its migration-ledger row. Applied migrations are forward-only; an operator must take and verify a restorable backup before upgrades.

The PostgreSQL task queue records append-only lifecycle events in the same transaction as each state transition. Lease generations fence stale workers even when a worker ID is reused. `PostgreSQLFencedRunStore` locks the queue row and checks status, worker identity, generation, and lease expiry before changing a run snapshot or inserting immutable artifacts. It rechecks lease liveness against the database clock before commit, so a reclaim cannot overtake a writer holding the queue-row lock and an expired or superseded worker cannot persist output.

The PostgreSQL adapters also implement approval, request-quota, token-budget, provider-request-journal, free-tier-registry, and idempotent GitHub issue-intake contracts. Migration 0003 adds the append-only source identity ledger and its deferred queue foreign key, allowing source identity, queue task, and enqueue event to commit together. Migration 0004 adds database triggers that reject UPDATE, DELETE, and TRUNCATE against the applied migration checksum ledger while allowing the runner to append new migration records. Migration 0005 adds an explicit database check requiring both exact token counts whenever a provider usage event is marked metered; unknown counts are accepted only with `metered=false` and both token columns NULL. The controller recovery integration tests exercise a reclaimed worker resuming from a persisted phase and skipping role outputs already present in durable storage. The CI integration matrix targets PostgreSQL 15, 16, 17, and 18 and includes migration concurrency and a disposable backup/restore rehearsal. These tests are evidence for adapter behavior, not a production backup service, deployment, or worker scheduler.

## Sandbox policy boundary

`build_sandbox_plan` validates an explicit argv prefix, exact writable-path membership in the approved task scope, and bounded timeout, memory, output, and file limits. Network access is hard-disabled in the policy object, and shell interpreters are rejected as the top-level argv executable. This does not prevent Python code from spawning subprocesses inside the container; stricter child-process denial requires a trusted minimal image/runtime or an additional host-enforced policy. The result is a data-only `SandboxPlan`; it has no execution method and does not launch a process. This is not yet a complete isolation boundary: a future backend must enforce filesystem namespaces, resource controls, process limits, network denial, and any required child-process policy independently before generated code can run. Never treat a validated plan as proof that a command was safely executed.

## Docker sandbox invocation builder

`build_docker_invocation` creates a data-only Docker argv tuple for a digest-pinned image. The proposed container overrides the image entrypoint with the exact approved executable, uses no network, `--pull=never` (the pinned image must already exist locally), a read-only root filesystem, dropped Linux capabilities, `no-new-privileges`, a non-root UID, bounded memory/CPU/PIDs, a 256-file-descriptor limit, a 10 MiB per-file write ceiling, and a bounded temporary filesystem. The workspace is mounted read-only and only individually approved paths are over-mounted read-write. The builder does not call Docker. `require_docker_execution_approval` performs a read-only host preflight: it checks the exact scoped file tree, rejects symlink/hard-link/special-file entries, and hashes every scoped file. `stage_allowed_files` can create a private copy containing only those scoped files. These checks do not eliminate all time-of-check/time-of-use races; a future trusted launcher must use a private staged tree, keep it inaccessible to untrusted writers, enforce wall-clock/stdout/stderr/file-count limits, and control a hardened local Docker daemon. `record_approval` now stores a `docker_sandbox_fingerprint` covering the image digest, workspace identity, generated mounts, command, runtime limits, and SHA-256 digest of every explicitly scoped file. The content digest is computed through no-follow file descriptors and rechecks file identity/metadata after reading, so editing a file at the same path invalidates the approval. `require_docker_execution_approval` rebuilds the canonical invocation and checks the latest append-only ledger decision against that exact fingerprint; changed image/workspace/limits and a later rejection invalidate authorization. This remains an authorization boundary only: it inspects the workspace and verifies current file contents, but it does not launch Docker or enforce wall-clock/stdout/stderr/file-count limits. Docker flags are defense-in-depth, not a substitute for a hardened host or rootless/isolated daemon.


## Exact Docker sandbox authorization

`require_docker_execution_approval` reconstructs the Docker invocation from the task, plan, image digest, workspace path, and runtime limits, recomputes its fingerprint, and requires a matching latest `sandbox_execution` approval in the explicit SQLite ledger. A changed image, workspace, command, writable mount, or resource limit produces a different fingerprint; a later rejection supersedes an earlier approval. The returned object contains the canonical argv, approval record, and successful workspace preflight result but has no execution method. The verifier reruns the read-only host preflight immediately before returning. This still does not close time-of-check/time-of-use races or launch a container.


## Host workspace preflight

`verify_workspace_mounts` performs a read-only preflight before a future Docker launch. It requires the workspace tree to contain exactly the files listed in `TaskSpec.allowed_paths` (and only their required parent directories), rejecting unlisted files such as `.env`, symlinks, hard links, special files, non-canonical writable paths, missing targets, and writable directories; only pre-existing regular files can be mounted read-write. This reduces the writable surface but does not close time-of-check/time-of-use races. A real executor should stage a private workspace copy or hold an exclusive trusted workspace lock, rerun validation immediately before launch, and avoid mounting user-controlled host paths directly.


## Private scoped workspace staging

`stage_allowed_files` copies only the explicitly listed `TaskSpec.allowed_paths` into a temporary workspace; unlisted repository files such as `.env` are not copied. It opens source directories and files through directory file descriptors with no-follow semantics, rejects symlinks and hard links, accepts only existing regular files, checks for source changes during copying, and enforces 10 MiB per file, 100 MiB total, and 40 files maximum. Read-only staged files are mode `0444`; approved writable files are mode `0666`; staged directories are mode `0755`. The host verifier enforces those exact modes, rejecting permission drift before approval. The staging object is a context manager and deletes its temporary tree on exit. This is a staging primitive, not an executor; a future runner must use the staged root, verify the exact approval against that root, and clean it up on every exit path.


## Reviewable sandbox approval manifest

`build_sandbox_manifest` composes the Docker invocation, exact scoped-workspace preflight, file-content digest, and final approval fingerprint into one immutable manifest. `to_dict()` exposes the generated Docker argv, image digest, workspace identity, writable files, content digest, and approval fingerprint for a human review screen or future CLI. The manifest explicitly reports `execution_started: false`; building or viewing it does not write an approval or launch a container.


## Prepared sandbox session

`prepare_sandbox_session` combines scoped staging and manifest creation into one context-managed object. It copies only the task's explicit files into a private temporary directory, builds the content-bound manifest against that staged copy, and removes the directory on context exit or if preparation fails. The returned manifest contains the staging path needed for the separate human approval step. The session still does not launch Docker; a future executor must keep the staged path alive through approval and execution, then clean it up.

## Design principles

- No private repository connection or application-source access.
- No provider API key is required for the orchestration core.
- Provider adapters must be optional and must never silently fall back to paid models.
- Every task has an explicit scope and bounded input.
- Model outputs are untrusted data and require validation.
- Test claims require actual commands and recorded results.
- No automatic merge or unreviewed deployment.

## Next milestones

1. Complete deterministic orchestration and role handoffs.
2. Add pluggable model adapters with explicit free-tier configuration and hard usage limits.
3. Add a task board, run history, and structured artifacts.
4. Add isolated, opt-in execution sandboxing.
5. Add reproducible evaluation and regression tests.

See [Architecture](docs/architecture.md), [Roadmap](docs/roadmap.md), and [Agent rules](AGENTS.md).


## Evidence-backed autonomous learning foundation

`SQLiteLearningLedger` is an explicit-path, durable SQLite store for immutable evidence records, quarantined candidate lessons, and append-only human decisions. Evidence records bind a task and artifact to a source identifier, SHA-256 digest, evaluator version, provider/model identity, evidence kind, and UTC observation time. Candidate lessons bind a bounded scope and lesson text to a digest and one or more existing evidence IDs. Duplicate evidence IDs and identical lesson content cannot be silently overwritten.

Candidate lessons are not returned by `approved_lessons()` unless their latest recorded decision is an explicit ACCEPT. A later REJECT removes the lesson from the approved view without deleting history. Model critiques may be stored as evidence but do not promote themselves. The ledger does not authenticate the actor string: the calling application must obtain actor identity from a trusted human-authentication boundary. Nor does the ledger independently verify that a claimed test command ran; trusted ingestion must capture the command, exit status, and output digest before recording test evidence. It does not fine-tune models, alter prompts automatically, execute generated code, schedule workers, or modify policy. Poisoning, contradiction, repeated-evidence thresholds, and conversion of approved lessons into regression tests remain future work.


## Candidate lesson risk review

`SQLiteLearningLedger.review_candidate` computes deterministic warning signals without changing candidate state or decisions. It flags single-item evidence, insufficient source diversity, single-task overfitting risk, model-critique-only evidence, repeated source digests, common credential/PII patterns, instruction-injection-like text, and the existence of already-approved lessons in the same scope. The method is a triage aid, not a semantic truth detector: same-scope lessons may be compatible, and pattern checks cannot guarantee detection of all secrets or personal data. It never auto-approves, auto-rejects, or removes evidence. Human review remains mandatory, and actor authentication remains the responsibility of the calling application.


## Approved-lesson regression datasets

`orchestrator.learning_regression` exports a deterministic JSON dataset containing only lessons whose latest ledger decision is human ACCEPT. Each case includes a stable ID, scope, expected lesson text, lesson digest, and evidence IDs. The dataset includes a SHA-256 digest over its canonical content and a format version for review and version control. Rejected and pending lessons are excluded. This is data-only: it does not generate executable tests, run model evaluations, or prove that an agent follows the lesson. A future evaluator must assess behavior against the versioned cases and report its method and limitations.
