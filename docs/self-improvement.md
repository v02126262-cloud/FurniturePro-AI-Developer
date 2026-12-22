# Safe autonomous learning and self-improvement

## Goal

The AI Developer may improve its own engineering process from recorded evidence. It must not silently rewrite its policies, grant itself permissions, execute unreviewed code, or promote its own changes to the default branch.

## Learning loop

1. **Observe:** collect completed task artifacts, test results, reviewer findings, provider/model identity, elapsed time, and measured usage. Never collect credentials or unrelated workspace files.
2. **Evaluate:** compare outputs against versioned role contracts and deterministic regression fixtures. Keep model-generated self-scores separate from test evidence and human ratings.
3. **Extract candidate lessons:** identify recurring failure patterns and propose a small, source-linked rule, prompt, fixture, or test change. Every lesson records its evidence IDs, confidence, scope, and creation time.
4. **Deduplicate and challenge:** check for contradictory lessons, prompt injection, poisoned examples, and overfitting. A single model assertion is not sufficient evidence for a durable lesson.
5. **Validate offline:** turn accepted candidates into deterministic tests or evaluation cases. Run the existing suite and the new regression cases without making provider calls.
6. **Propose:** create a bounded change on a feature branch and open/update a pull request. Include before/after evidence, cost, limitations, and rollback notes.
7. **Human promotion:** a human reviews and merges. No learning result may alter approval policy, allowed paths, secrets handling, provider budgets, sandbox policy, or branch protections on its own.

## Evidence quality

- Test outcomes are evidence only when produced by an identified test command and captured exit status.
- Human ratings must identify the reviewer and the artifact being rated; they are not inferred from silence.
- Model-generated critiques are hypotheses, not ground truth.
- A lesson should require repeated independent evidence or explicit human confirmation.
- Preserve negative examples and failed approaches; do not train only on successes.
- Store provenance: task ID, artifact ID, role, model/provider, contract version, evaluator version, and evidence digest.
- Keep secrets, personal data, and unrelated source content out of the learning corpus.

## Separation of memory

Use three separate stores:
- **Run history:** immutable task artifacts and execution evidence.
- **Candidate lessons:** quarantined suggestions that have not been accepted.
- **Approved playbook:** human-approved, versioned lessons and evaluation cases.

The model may read approved lessons within the task's scope. Retrieval also fails closed for lessons whose deterministic review flags possible sensitive data or instruction-injection patterns, even if a human decision was mistakenly recorded as ACCEPT. This filter is a defense-in-depth safeguard, not a substitute for trusted evidence ingestion or human review. It may propose changes to the playbook, but cannot approve or publish them.

## Autonomy levels

- **Level 0 — observe:** collect metrics and test evidence.
- **Level 1 — propose:** draft lessons and regression tests.
- **Level 2 — validate:** run deterministic offline checks in an isolated, approved environment.
- **Level 3 — prepare PR:** create a feature-branch proposal after explicit repository-write authorization.
- **Level 4 — promote:** human-only merge and policy changes.

The repository has a durable learning ledger, approved-lesson dataset export, bounded citation evaluator, and optional prompt-context integration. The controller loads only explicitly approved lessons for an explicitly supplied scope; agents are asked to cite a digest when a lesson materially informs an output. No scheduled AI learning worker is active.

## Safety invariants

- No private application repository access by default.
- No self-granted permissions, approvals, or quota increases.
- No automatic merge, deployment, or change to protected policy.
- No generated-code execution outside the separately approved sandbox.
- No paid-provider fallback; usage limits remain externally configured.
- Every proposed change is reviewable, attributable, reproducible, and reversible.


## Implemented ledger foundation

The repository now includes `orchestrator.learning.SQLiteLearningLedger`. It persists provenance-bound evidence, stores lessons in quarantine, and exposes only lessons with a latest explicit human ACCEPT decision through the approved-playbook view. Evidence, candidate content, and decision history are append-only at the SQLite trigger level. Rejection supersedes acceptance without erasing the earlier event. The ledger records metadata and source digests; it does not independently authenticate human identities or prove that test commands actually ran. Those guarantees belong to a trusted evidence-ingestion layer that is not yet implemented.

This is a durable learning-memory foundation, not autonomous model training. The system can preserve reviewed lessons for future prompt context, but no background learner, automatic prompt mutation, self-training job, or unattended PR writer is active yet.


## Candidate risk signals

The ledger now exposes deterministic review flags for thin or correlated evidence, model-only critiques, repeated source content, common secret/PII patterns, instruction-injection-like lesson text, and same-scope approved lessons requiring a conflict check. These are conservative triage signals only: they do not prove poisoning, detect semantic contradictions reliably, or guarantee privacy scrubbing. A warning does not automatically reject a lesson, and absence of warnings does not make it safe. Human review remains required.


## Regression dataset export

Human-approved lessons can now be exported into a deterministic, versioned JSON evaluation dataset. The export includes only candidates whose latest decision is ACCEPT, binds the canonical dataset with SHA-256, and preserves evidence references. Rejection removes a lesson from subsequent exports without erasing its decision history. This produces reviewable test material, not executable test code or an evaluation result; a separate evaluator is still required.


## Declared lesson-use evaluator

The data-only evaluator searches persisted role-artifact text for SHA-256 digests from the approved lesson dataset. Its report records the dataset digest, output digest, evaluator version, per-case citation flags, and a citation rate. The controller can optionally load only explicitly approved lessons for an explicitly supplied scope into agent prompts. Agents are asked to cite a lesson digest only when it materially informs an output. This is a narrow traceability metric: it cannot establish that a lesson was understood, correctly applied, or reflected in behavior. Never use this metric alone to approve a lesson, accept a task, or claim quality improvement. Behavioral evaluation still requires independent tests and human review.


## Provider usage telemetry

An optional `SQLiteProviderUsageLedger` records each attempted provider call with UTC time, provider/model identity, agent role, input/output character counts, and a bounded outcome category. Events are append-only. Prompt text, completion text, credentials, and raw provider error messages are not stored. Failed provider calls and rejected outputs are counted as attempts when telemetry is enabled. The ledger does not estimate tokens or money: character counts are not token counts, and no price is inferred. A future cost report must use an explicitly versioned, verified provider pricing source and preserve the source timestamp. Telemetry is opt-in and requires the caller to provide a durable SQLite path.


## Reproducible model comparisons

The data-only `orchestrator.model_comparison` module compares observations only when they share the same benchmark identifier and exact task-text SHA-256 digest. Each observation records provider/model identity, output digest, outcome, input/output character counts, optional elapsed milliseconds, and an optional explicit human score (1–5) tied to a reviewer identifier. Reports contain no raw prompts or completions and serialize deterministically. Human scores are reported separately from operational measurements; no model self-score is treated as quality evidence. This is a reporting primitive, not a provider runner, blind-review system, statistical significance test, token estimator, or cost calculator. Comparable quality evaluation still needs a versioned task suite, independent rubric, multiple runs, and reviewer calibration.


## Versioned furniture engineering benchmark suite

The repository includes `orchestrator.engineering_benchmark`, a synthetic, data-only suite covering cabinet dimensional reasoning, cut-list validation, offcut optimization, database migration reliability, offline synchronization conflicts, and archive-import security. Each task has a stable identifier, exact prompt digest, deliverable boundary, and rubric whose integer weights total 100. The suite contains no executable payloads and does not access the private Furniture PRO application repository. Rubrics are review aids, not hidden ground truth; dimensional tasks explicitly require assumptions and unresolved manufacturing questions to be surfaced. A benchmark run still requires an authorized runner, independently reviewed outputs, and repeated observations before model rankings are meaningful.


## Weighted benchmark review scoring

The data-only `orchestrator.benchmark_scoring` module validates complete, human-entered rubric scores for a registered benchmark task. Each criterion is scored from 0 to 5 and combined using the task's published integer weights into a 0–100 weighted result. The record binds the benchmark version, exact task digest, provider/model identity, output digest, and reviewer identifier. It stores no model answer text and does not infer, generate, or approve scores. Reviews from different reviewers remain separate; calibration and adjudication are still required before treating scores as comparable.


## Explicit benchmark task runner

The data-only suite can now be executed one task at a time through a caller-supplied `ProviderGateway`. The runner does not select a provider, retry, fall back, access a repository, execute generated code, or persist raw outputs. It records the exact task digest, provider/model identity, output digest, character counts, elapsed milliseconds, and outcome. Successful output text is returned to the caller for separate human review; provider failures produce a metadata-only observation. This is a bounded single-task primitive, not yet a multi-model scheduler, durable benchmark campaign, token-cost meter, or unattended evaluator.


## Sequential multi-model benchmark campaigns

`orchestrator.benchmark_campaign` accepts an explicit ordered collection of configured gateways and a non-empty subset of registered tasks. It executes each task once per supplied gateway in stable sequential order, then builds a separate same-task comparison across the supplied models. Duplicate provider/model identities and unregistered tasks are rejected. Provider failures are retained as failed observations rather than retried or silently replaced. The caller remains responsible for configuring free-tier policies, request/day quotas, durable telemetry ledgers, and safe output handling. Campaign results are returned in memory; no unattended scheduling or automatic human scoring is performed.


## Persistent benchmark campaign history

`orchestrator.benchmark_campaign_store` stores immutable SQLite campaign reports when the caller supplies an explicit database path and campaign ID. Reports contain task digests, provider/model identity, outcomes, character counts, elapsed time and per-task comparison summaries. Raw prompts and model completions are excluded. Existing campaign IDs cannot be overwritten; report digests are checked on load. This is local metadata history, not cloud synchronization, automatic scheduling, cost accounting or proof of answer quality. Human scoring remains a separate explicit review step.


## Human review history bound to exact outputs

`orchestrator.benchmark_review_store` persists a `HumanBenchmarkReview` only when its benchmark version, task ID and digest, provider/model identity, and output digest match a successful observation in the named saved campaign. Reviewer identity and weighted rubric scores are retained in an append-only SQLite table. A reviewer cannot submit a duplicate review for the same campaign output. This records attributed human judgment; it does not authenticate the reviewer identity, prove reviewer competence, or turn a subjective score into objective truth. Initialize the campaign store first so the referenced campaign table exists, then use the review store against the same explicit database path.


## Historical benchmark analytics

`orchestrator.benchmark_analytics` opens the explicitly supplied SQLite history in read-only mode and verifies each campaign report digest before aggregation. It reports per-model and per-engineering-category attempt counts, success rates, average latency and output length, human review counts and average scores, score dispersion, and the number of tasks with differing successful output digests. It never writes to the database or stores raw completions. Metrics are descriptive only: reviewer identity is not authenticated, subjective scores are not ground truth, and output variation does not by itself mean instability or regression. Comparisons are meaningful only when benchmark version and task digests match.


## Benchmark trends and candidate regression signals

`orchestrator.benchmark_trends` builds read-only timelines from immutable campaign and optional human-review history. It verifies campaign report digests, the registered benchmark version, and exact task digests. A candidate score regression is emitted only between adjacent observations for the same provider/model and exact task when both observations have the configured minimum number of distinct reviewer IDs (two by default), and the average weighted score falls by at least the configured threshold (10 points by default). Campaign-only databases are supported and simply produce timelines without score-regression signals.

These are triage signals, not proof of a model regression: reviewer IDs are not authenticated, rubric scores are subjective, and the report is not a statistical significance test. Output digest changes, latency, output length, and provider success/failure are deliberately not classified as quality regressions. The module opens the database read-only and stores no model completions.


## Unified quality report command

The read-only command `python -m orchestrator.benchmark_report --db ./benchmark-history.sqlite` combines model/category analytics with per-task timelines and candidate score-regression signals into one JSON document on standard output. The database path is mandatory. Optional flags are `--regression-threshold` (default 10 points on the 0–100 scale) and `--minimum-reviewers` (default two distinct reviewer IDs per observation). The command does not create or modify the database, call providers, or store report output. It can analyze campaign-only history before any human reviews have been recorded.


## Provider-reported token telemetry

The OpenAI-compatible adapter now reads `usage.prompt_tokens` and `usage.completion_tokens` when the selected endpoint returns valid usage metadata. These exact provider-reported counts flow through the gateway, append-only usage ledger, benchmark observations, campaign history and analytics. Missing counts remain null; the system never estimates tokens from characters. Existing usage databases receive additive nullable token columns. No prices or cost estimates are produced yet: cost accounting still requires a verified, timestamped price source tied to the exact provider/model and billing rules.


## Source-attributed token cost accounting

`orchestrator.pricing.SQLiteModelPriceBook` stores append-only USD rates in the same explicit SQLite database as provider usage telemetry. Every rate must include exact provider/model IDs, input and output USD per million tokens, an effective timestamp, a verification timestamp, a source name and an HTTPS source URL. There are no bundled/default prices, and a zero price is accepted only as an explicitly entered, source-attributed rate.

`build_token_cost_report(db_path)` calculates costs from provider-reported token counts only, selecting the latest rate effective at each event timestamp. Missing token counts or missing applicable rates remain unpriced instead of being estimated. Reports separate priced and unpriced events and use decimal arithmetic. Source records are not independently verified by the software; the operator must confirm the source and its billing conditions. Taxes, credits, discounts, cache rates, tool charges and other provider-specific adjustments are not modeled. Do not treat this as an invoice or billing guarantee.


The read-only cost report is available from the command line: `python -m orchestrator.pricing --db ./provider-usage.sqlite`. It prints JSON and requires an explicit database path. Price records are added through the `SQLiteModelPriceBook.add_price(...)` API only after a human verifies the provider's published rates; the report itself never fetches or invents prices.



## Read-only operations dashboard

`orchestrator.dashboard` provides a single metadata-only status report for components that share one explicitly supplied SQLite database. Run it with `python -m orchestrator.dashboard --db ./operations.sqlite`. It reports queue counts and journal size, persisted run counts by workflow phase, provider outcomes and exact token totals when those columns exist, latest recorded human decisions, price-record count, and benchmark campaign count. Missing component tables are marked unavailable.

The command opens SQLite in read-only mode and does not create schema, claim tasks, call providers, change approvals, or execute generated code. It intentionally excludes task descriptions, artifact contents, prompts, completions, worker identities, provider/model identifiers and credentials. Approval ledgers record decisions rather than pending requests, so pending approval count is explicitly unavailable rather than guessed. Provider budget limits are not yet represented in this report.


## Exact-token daily usage guard

`orchestrator.token_quota.DailyTokenUsageLedger` records only provider-reported input and output token counts, keyed by exact provider/model and UTC day. Configuring `ProviderConfig.max_tokens_per_day` requires this durable ledger. The gateway requires both `max_tokens_per_day` and an explicit `max_tokens_per_request`, and atomically reserves that maximum in SQLite before calling the provider. Concurrent gateway instances share the reservation ledger, so they cannot all spend the same remaining allowance. After the call, the reservation is settled against exact provider-reported input/output counts. If a provider omits usage, fails ambiguously, or the process crashes before settlement, the unknown attempt or outstanding reservation fails closed; operators must inspect the ledger rather than silently release capacity. No token estimates are substituted.

The per-request maximum is an operator-declared bound, not a universal API guarantee. The gateway rejects a response that reports more tokens than reserved, but the provider may already have incurred that usage. Configure provider-side output limits as well; only the provider can enforce a true pre-generation maximum. Token limits do not prove a provider's free tier is available, and they are not a USD budget. Paid fallback and automatic provider switching remain disabled; operators must explicitly select another verified free-tier configuration.


## Verified free-tier model registry

`orchestrator.free_tier_registry.SQLiteFreeTierRegistry` stores append-only operator-entered verification records for exact provider/model IDs. Each record requires a source name, credential-free HTTPS source URL, verification timestamp, and mandatory recheck deadline. A newer `not_free` or `unknown` record supersedes an older free record; expired records fail closed. No network probe or pricing inference is performed.

`ProviderConfig.free_tier_only` defaults to `True`; in this mode the gateway requires an explicit registry and blocks calls without current free-tier evidence. Setting `free_tier_only=False` is an explicit operator choice that permits a non-free-tier configuration. The stricter `require_verified_free_tier=True` flag can also require evidence when the broader policy is otherwise disabled. It does not guarantee that the provider will continue honoring the free tier after verification, so rechecks and provider-side controls remain necessary. Provider switching remains manual; the system never retries a failed request on another provider.


## Paired behavioral learning evaluation

The data-only `orchestrator.learning_effectiveness` evaluator compares human rubric scores for the same benchmark task, exact task digest, provider/model identity, and identical reviewer panel before and after a candidate lesson is introduced. It requires at least two distinct reviewers by default, one review per reviewer in each group, different output digests, and a configurable minimum score improvement. The result is a measurable comparison signal, not proof of causation or statistical significance. It does not approve lessons, change prompts, or promote candidates automatically; a human still decides whether the evidence is sufficient.


## Versioned learning playbooks and rollback

`orchestrator.learning_playbook_versions.SQLiteLearningPlaybookStore` snapshots
the safe approved lesson view into immutable, digest-verified playbook versions.
A release proposal is prepared from the current approved lessons, then requires
a separate explicit human approval for that exact snapshot digest before it
can be published. Publishing uses an expected-revision check and an
idempotency key; a stale proposal or a newer rejection fails closed.

Rollback never edits or deletes a prior version. An operator selects a
previous version, prepares a rollback proposal, records a separate human
approval for that exact target snapshot, and publishes it as a new version
whose `source_version_id` identifies the historical version being restored.
The append-only event ledger records both publication and rollback. This
provides a reversible knowledge release history without automatically
changing model behavior or bypassing lesson-level approval.
