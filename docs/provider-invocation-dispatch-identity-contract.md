# Provider Invocation Dispatch Identity Contract

Status: isolated provider dispatch is implemented and exercised through the standard worker path when an explicit IsolatedOpenRouterAdapter is configured. The current child-process backend is Linux-only and fails closed on macOS, Windows, and unsupported Linux architectures. The original lease claim, persisted execution identity, canonical request revision, single gateway attempt ID, durable invocation journal, and cross-store recovery inspection are wired. Terminal-event agreement between the invocation journal and legacy provider ledger is an additional fail-closed acceptance gate tracked by the current audit.

## Why this contract is required

The repository currently has two different execution paths:

- The live worker path calls `ProviderGateway.generate()`. When the explicitly configured adapter is `IsolatedOpenRouterAdapter`, the gateway creates one opaque `attempt_id` in `SQLiteProviderUsageLedger.begin_request()` and passes that same ID, the original claim, persisted execution identity, canonical request revision, and lease guard to the adapter.
- The isolated adapter commits and reads back the matching dispatch identity in `SQLiteProviderInvocationJournal` before it calls `launch_provider_invocation()` with a v2 envelope containing `task_id`, `worker_id`, `lease_generation`, `attempt_id`, `phase`, `request_revision`, `execution_id`, provider/model/role, prompt, and a request digest.

The two paths share one durable identity chain. The legacy request telemetry stores the task/phase/provider/model attempt identity, while the separate `SQLiteProviderInvocationJournal` stores the complete immutable lease, execution, revision, and envelope-digest identity. `SQLiteRunStore` schema v3 persists the execution ID, and the engine forwards the original claim and canonical revision into `GenerationRequest`. The recovery inspector reads the legacy ledger and invocation journal together; it must fail closed on any mismatch.

## Contract invariants

1. **One attempt identity.** The parent creates one opaque `attempt_id` and commits it to the durable journal before starting a child process. The child receives that exact ID. No component may generate a second attempt ID.
2. **Complete lease identity.** A dispatch record binds `task_id`, `worker_id`, and positive `lease_generation`. A worker name alone is not a fencing token.
3. **Execution and request revision.** Every invocation binds a stable `execution_id` to a specific `request_revision`. The execution ID distinguishes one execution lineage; the revision distinguishes the exact role/request snapshot within that lineage. Neither may be inferred from task ID or phase alone.
4. **Canonical request digest.** The parent constructs the exact v2 request envelope and computes its canonical SHA-256 digest before durable dispatch. The digest includes all identity fields and prompt bytes, but the journal stores only the digest, never the prompt or credentials.
5. **Commit-before-spawn.** A child may start only after the dispatch intent is durably committed and read-back verified. A journal failure means no child process and no provider network call.
6. **Parent owns state.** The child has no queue, run-store, approval-ledger, or provider-journal write capability. It returns a bounded result envelope only.
7. **Validate-before-accept.** The parent validates every identity field and digest against the committed dispatch record, then checks the exact lease generation is still live before accepting output or persisting artifacts.
8. **Unknown means no automatic retry.** Timeout, cancellation, parent crash, malformed/missing result, or transport ambiguity remains unresolved unless provider-side evidence confirms the request was not received. A fresh attempt requires a separately committed attempt identity and explicit recovery policy.
9. **Terminal events are append-only and single-assignment.** Each attempt can receive exactly one terminal classification. A child result is not itself proof that the provider accepted or rejected a request; the parent must map the validated result conservatively.
10. **Platform claims are explicit.** The current provider child backend is Linux-only: it requires `PR_SET_PDEATHSIG`, a verified parent-thread identity, and the architecture-specific seccomp guard that prevents descendants from escaping the inherited process group. macOS, Windows, and unsupported Linux architectures fail closed before child creation. Windows support requires a separately reviewed Job Object backend with kill-on-close and descendant containment; macOS requires an equally explicit parent-death and descendant-containment design.

## Implemented durable record

`orchestrator/provider_invocation_journal.py` implements the additive `SQLiteProviderInvocationJournal`. It creates immutable `provider_invocation_dispatches` records and append-only `provider_invocation_events`, verifies dispatch read-back before commit returns, rejects duplicate child-start and terminal events, and leaves legacy telemetry rows untouched. The journal stores the request digest rather than prompt or credentials. Lifecycle timestamps must be timezone-aware and monotonic: each appended child-start or terminal event cannot precede the previous event or the committed dispatch timestamp. The read-only recovery inspector independently revalidates the timeline and fails closed if stored timestamps are malformed or out of order. Its schema and persistence behavior have regression coverage. The isolated adapter commits dispatches from the configured live worker path; worker crash/restart tests exercise that path with offline fixtures.

## Durable record contract

The dedicated append-only `provider_invocation_dispatches` table is implemented rather than overloading the existing telemetry event table with mutable dispatch state.

Minimum immutable dispatch columns:

- `attempt_id TEXT PRIMARY KEY`
- `task_id TEXT NOT NULL`
- `worker_id TEXT NOT NULL`
- `lease_generation INTEGER NOT NULL CHECK (lease_generation > 0)`
- `execution_id TEXT NOT NULL`
- `request_revision TEXT NOT NULL`
- `phase TEXT NOT NULL`
- `provider_id TEXT NOT NULL`
- `model_id TEXT NOT NULL`
- `role TEXT NOT NULL`
- `request_digest TEXT NOT NULL CHECK (length(request_digest) = 64)`
- `created_at TEXT NOT NULL`

The prompt, API key, authorization headers, raw provider errors, and completion text must not be stored in this table.

Record lifecycle separately as append-only events keyed by `attempt_id`, for example:

- `dispatch_committed` — durable intent exists; child has not necessarily started.
- `child_started` — parent observed successful process startup.
- `response_received` — a validated child result containing a provider response was received.
- `provider_rejected` — a validated, explicit provider rejection was received.
- `transport_error_unknown` — provider receipt/outcome cannot be established.
- `cancelled_unknown` — cancellation occurred after dispatch intent and provider receipt is not disproven.
- `child_exit_unknown` — child exited without a valid result.

The existing `provider_request_events` and reconciliation APIs must remain backward compatible during migration. Existing historical rows lack the new identity fields and must not be retroactively assigned guessed lease or execution identities.

## Identity production and data flow

- `worker_dispatcher` knows the worker ID, but the current `run_worker_fleet_dispatch` / worker-loop boundary must be inspected to ensure the actual claimed `LeaseClaim` (including generation) is passed into the execution path without reconstruction.
- `resume_claimed_task` already receives the original `LeaseClaim`, renews it, runs a heartbeat, and checks claim ownership before fenced persistence. This is the authoritative source for `worker_id` and `lease_generation`.
- `execute_current_phase` receives the original `LeaseClaim` from `resume_claimed_task` and forwards it unchanged to `execute_current_role` and `GenerationRequest`. The controller renews and heartbeats that claim and checks it before fenced persistence.
- `SQLiteRunStore` schema v3 persists an immutable execution ID in `task_run_execution_identity`; `execute_current_phase` reads that ID after the initial durable save. `execute_current_role` computes the canonical request revision from the exact prompt and provider/model policy.
- `ProviderGateway` creates the attempt ID once in the legacy request ledger and passes that same ID to the isolated adapter. The adapter commits the complete invocation dispatch before child launch. Before implementation, define a migration-safe schema and write protocol for execution lineage and request revision. Do not silently use a process-local counter or reconstruct identity after restart.
- The gateway creates `attempt_id` once in the parent-side legacy telemetry ledger and passes that same ID through `GenerationRequest` to the isolated adapter. The adapter uses it unchanged for the invocation journal and child envelope.

## Required transaction and acceptance sequence

1. Validate approval, run snapshot, adapter/provider policy, and current generation-bearing lease.
2. Build the exact request and all identity fields in the parent.
3. Compute the canonical envelope digest.
4. In one durable transaction, insert the immutable dispatch row and `dispatch_committed` event; enforce uniqueness and verify read-back.
5. Launch the child with that exact serialized envelope.
6. Record observed child startup as a separate event; startup failure is not proof that no request reached the provider unless the launcher can prove the child never executed.
7. On child completion, bound and parse the result; verify all identity fields and digest.
8. Re-check heartbeat and exact lease generation immediately before any artifact/run persistence. Persist through the existing fenced store transaction.
9. Append exactly one terminal journal event. If terminal persistence fails after provider response, stop and require reconciliation; do not replay automatically.
10. On timeout/cancel/parent crash/invalid IPC, retain an unresolved attempt and require evidence-backed reconciliation before any retry.

## Audit result — exact current boundary

The original fenced claim now survives the complete worker-to-provider-request boundary: `run_one_iteration` obtains it from `claim_next_fenced`, `resume_claimed_task` renews it and starts a heartbeat, `execute_current_phase` forwards the same object to `execute_current_role`, and `GenerationRequest` carries it unchanged. The controller checks the live claim before dispatch and before fenced persistence.

The execution-lineage blocker is also implemented: `SQLiteRunStore` schema v3 creates an immutable execution ID in `task_run_execution_identity` in the same transaction as a new run. `execute_current_phase` reads that persisted ID, and `execute_current_role` calculates the canonical request revision from the exact semantic request. The gateway creates one attempt ID and passes it unchanged through both journals and the child envelope.

PR #93 adds fail-closed comparison between the isolated invocation terminal event and the legacy provider usage terminal event, including protection against a `confirmed_not_received` attestation that contradicts an isolated response. The live provider API was not called during these tests; integration was exercised with deterministic offline fixtures.

## Required tests before integration

- Attempt ID is created once, committed before launcher invocation, and identical in journal, request envelope, and result.
- Journal insert/read-back failure proves the launcher and adapter are never called.
- Reusing an attempt ID with different identity or digest is rejected.
- Wrong task, worker, lease generation, execution ID, revision, phase, provider/model, or digest is rejected.
- A lease reclaimed while the child runs causes result rejection and prevents persistence.
- A valid child result followed by a lease loss is not persisted.
- Parent crash after dispatch commit leaves a visible unresolved attempt; restart does not auto-launch it again.
- Child startup failure, timeout, cancellation, malformed output, and missing output remain conservatively classified.
- Terminal event races cannot create two terminal outcomes.
- Legacy telemetry rows migrate without guessed identities and remain queryable.
- Unsupported OS fails closed before dispatch; POSIX containment tests remain platform-gated.
- Full regression suite and both CI workflows pass on the exact commit.

## Explicit non-goals for the first integration

- No exactly-once provider execution claim.
- No automatic retry of ambiguous attempts.
- No prompt or credential persistence in the journal.
- No Windows isolation claim until Windows process containment is implemented and tested.
- No change to approval requirements, task queue semantics, or merge/deployment policy.

## Remaining implementation gate

The isolated adapter is wired into `ProviderGateway` and the standard worker path when explicitly configured. The recovery inspector now validates attempt identity and terminal-outcome agreement across the legacy and isolated journals. Keep ambiguous outcomes fail-closed and do not claim exactly-once provider execution. The remaining platform gate is Windows process containment; the current child launcher is POSIX-specific and unsupported platforms must fail closed.

## Proposed migration-safe execution lineage and request revision design

This section is a design decision for review, not a claim that the run-store migration or worker integration is implemented.

### Identity semantics

- **Execution lineage:** one stable opaque execution_id per persisted TaskRun lifecycle. It is created when the run is first durably created, not when a worker claims it and not when a provider call starts. Reclaiming a lease, restarting a worker, or restarting the process must reuse the same execution ID. A genuinely new run lifecycle must receive a new ID.
- **Request revision:** a content-derived SHA-256 identifier for the canonical role-request snapshot. It is not a process-local counter. Its canonical input is the immutable semantic request: execution ID, task ID, phase, role, provider ID, model ID, prompt bytes, and all generation-affecting parameters (including output limits and relevant structured options). Exclude volatile dispatch fields such as attempt ID, worker ID, lease generation, timestamps, and process identity. Identical semantic requests in the same execution lineage therefore have the same revision; a changed prompt or generation parameter produces a different revision.
- **Envelope digest:** remains distinct from request revision. It hashes the complete serialized invocation envelope, including attempt and lease identity. The revision identifies what was requested; the envelope digest identifies this exact dispatch.

Canonicalization must be versioned (for example, request_revision_v1) and deterministic: UTF-8 strings, explicit field names, stable key ordering, unambiguous length-delimited or canonical JSON encoding, no implicit defaults, and explicit representation of optional values. A future canonicalization change must use a new version prefix and must not reinterpret old revisions.

### Run-store schema migration

Introduce a dedicated run identity table in SQLiteRunStore schema version 3 rather than adding nullable identity columns to legacy rows and guessing values:

- task_run_execution_identity(task_id TEXT PRIMARY KEY REFERENCES task_runs(task_id), execution_id TEXT NOT NULL UNIQUE, created_at TEXT NOT NULL, identity_version INTEGER NOT NULL CHECK(identity_version = 1)).
- Insert the task_runs row and its execution identity in the same transaction when a new run is created.
- Read-back verify both records before the create operation reports success.
- Treat the identity row as immutable: reject UPDATE and DELETE through triggers or equivalent store-level invariants.
- On v2→v3 migration, do not manufacture execution IDs for historical runs. Existing rows remain explicitly legacy/unidentified until a controlled recovery or operator-approved new execution lifecycle creates a new identity. A worker must fail closed for isolated provider dispatch if a run has no identity row.
- A missing identity row for a newly created v3 run is corruption, not a cue to generate an ID during resume.

The migration must be additive, transactional, idempotent under the repository's migration runner, and preserve all existing task-run and artifact rows. Migration tests must cover populated v2 databases, empty databases, repeated initialization, rollback on injected failure, and legacy rows remaining unidentified.

### Revision and dispatch persistence

The immutable dispatch journal remains the source of truth for each provider attempt. Its existing request_revision column stores the versioned content-derived revision. Before commit_dispatch, the parent must:

1. Load the persisted execution ID for the task run.
2. Build the exact semantic request snapshot and calculate its revision.
3. Build the complete envelope with the current original LeaseClaim.
4. Calculate the envelope digest.
5. Commit the immutable dispatch row and first event atomically, then read back and compare every identity field and digest before spawning.

No prompt or credential is added to the execution identity table or invocation journal. The journal stores only the content-derived revision and envelope digest. The prompt is reconstructed from the current approved run state and compared by recomputing the revision; it is never recovered from the journal.

### Crash and recovery rules

- A worker restart or lease reclaim does not create a new execution ID.
- A retry with an identical semantic request gets the same request revision but a new attempt ID, new lease binding, and new envelope digest.
- A changed semantic request gets a new request revision and a new attempt ID.
- A committed dispatch with no terminal event remains unresolved after restart. Recovery must inspect the journal and require evidence-backed reconciliation; it must never spawn the same attempt again.
- If the persisted run identity is missing, duplicated, or inconsistent, stop before dispatch and require repair. Never infer identity from task ID, phase, worker name, queue attempt count, or wall-clock time.

### Integration and acceptance gates

Before process isolation is enabled in the standard worker path:
- Implement and test the schema v3 migration and atomic run-identity creation.
- Propagate the original LeaseClaim unchanged from execute_current_phase through execute_current_role to GenerationRequest.
- Add deterministic canonicalization/revision tests (same snapshot stable across restart; any generation-affecting field changes the revision; volatile lease/attempt fields do not).
- Prove journal commit/read-back occurs before child launch and that journal failure prevents both child launch and provider invocation.
- Prove stale lease generation rejects child output before any artifact or run-state persistence.
- Define and test reconciliation between the new invocation journal and legacy provider usage ledger; no double terminal classification or automatic retry.
- Keep unsupported platforms fail-closed and retain the current Draft PR state until both CI workflows pass on the exact final commit.

The isolated child path is active only when callers explicitly configure `IsolatedOpenRouterAdapter`; it is not an automatic fallback. Production use on Windows remains unsupported until a separately reviewed process-containment implementation is available.

## Run-store v3 implementation status

The proposed run identity migration is now implemented in `orchestrator/storage.py`:

- `SCHEMA_VERSION` is 3; fresh databases and v2 databases install the dedicated `task_run_execution_identity` table.
- The v2→v3 DDL is enclosed in an explicit `BEGIN IMMEDIATE` transaction. A failed table/trigger creation must roll back the schema change and leave `user_version` at 2.
- A newly inserted `task_runs` row receives a random opaque UUID execution ID in the same `save()` transaction. Read-back is checked before the save can commit.
- Updating an existing run never invents an identity. This preserves legacy v2 rows as unidentified after migration.
- Identity rows have database-level UPDATE and DELETE rejection.
- `SQLiteRunStore.get_execution_id(task_id)` returns the persisted ID or `None` for a legacy run.

Regression coverage was added for fresh schema, v1/v2 migration fixtures, stable identity across save/reopen, preservation of legacy rows, identity immutability, repeat migration, rollback when identity insertion fails, and rollback when v2 migration DDL fails.

This persistence foundation is now consumed by the controller and engine: the saved run receives an immutable execution ID, the engine derives a canonical request revision, and the original lease claim is forwarded into `GenerationRequest`. Isolated dispatch remains explicit opt-in through the configured adapter; the invocation journal stores digests and identity metadata, not prompts or credentials.
