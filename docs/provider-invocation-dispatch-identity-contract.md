# Provider Invocation Dispatch Identity Contract

Status: partially implemented contract. The additive SQLite dispatch journal and its persistence tests are present; propagation of the original lease claim into the provider request and execution identity/revision persistence remain open integration gates.

## Why this contract is required

The repository currently has two different execution paths:

- The live worker path calls `ProviderGateway.generate()`, which creates an opaque `attempt_id` inside `SQLiteProviderUsageLedger.begin_request()`, appends `started`, and then invokes `adapter.generate()` in-process.
- The isolated path calls `launch_provider_invocation()` with a v2 envelope containing `task_id`, `worker_id`, `lease_generation`, `attempt_id`, `phase`, `request_revision`, `execution_id`, provider/model/role, prompt, and a request digest.

The paths do not yet share a durable identity contract. The legacy request telemetry stores task and phase, but not worker identity, lease generation, execution identity, request revision, or the envelope digest. A separate `SQLiteProviderInvocationJournal` now stores the complete immutable dispatch identity and append-only lifecycle events. `TaskRun` also has no persisted execution ID or revision field. Wiring the child process into the gateway before resolving these gaps would create an invocation that cannot be reliably tied to the lease and durable request record after a crash.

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
10. **Platform claims are explicit.** The current launcher is POSIX-specific. Windows support must use a separately reviewed process-containment mechanism (for example, Job Objects with kill-on-close and descendant containment); until then, unsupported platforms must fail closed before dispatch.

## Implemented durable record

`orchestrator/provider_invocation_journal.py` implements the additive `SQLiteProviderInvocationJournal`. It creates immutable `provider_invocation_dispatches` records and append-only `provider_invocation_events`, verifies dispatch read-back before commit returns, rejects duplicate child-start and terminal events, and leaves legacy telemetry rows untouched. The journal stores the request digest rather than prompt or credentials. Its schema and persistence behavior have regression coverage. This implementation does not yet create dispatches from the live worker path.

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
- `execute_current_phase` receives `lease_claim` from `resume_claimed_task`, and `run_one_iteration` passes the original claim returned by `claim_next_fenced`. However, `execute_current_phase` currently calls `execute_current_role` without forwarding that claim; `execute_current_role` therefore cannot put `worker_id` or `lease_generation` into `GenerationRequest`. This is a concrete, bounded propagation gap.
- `execute_current_phase` and `execute_current_role` know the task, phase, role, and exact prompt. They are the natural boundary for an invocation context, but they currently do not receive a persisted execution identity.
- The saved `TaskRun` currently has no execution ID or monotonic request revision. `SQLiteRunStore` persists task specification, workflow state, assignments, and artifacts only; its schema version is 2. Before implementation, define a migration-safe schema and write protocol for execution lineage and request revision. Do not silently use a process-local counter or reconstruct identity after restart.
- The gateway currently creates `attempt_id` internally. Refactor the future contract so the parent creates it once, passes it through the request context, and the ledger persists it before launch. The gateway must not replace it.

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

The original fenced claim already survives the worker-to-controller boundary: `run_one_iteration` obtains it from `claim_next_fenced`, `resume_claimed_task` renews it, starts a heartbeat, and supplies it to `execute_current_phase`. The claim is then used by `require_live_claim` and fenced persistence. The missing hop is specifically `execute_current_phase` → `execute_current_role` → `GenerationRequest`; the claim is not forwarded beyond the phase controller today.

The second blocker is independent: `TaskRun` has no durable execution lineage or request-revision field, and `SQLiteRunStore` schema v2 has no corresponding columns/table. Adding only `worker_id` and `lease_generation` to `GenerationRequest` would therefore create a partially identified invocation and would not satisfy the envelope contract. The next implementation should first define a transactional execution identity/revision record and its migration/recovery semantics, then propagate the already-existing claim through the engine. No provider process integration is authorized by this audit alone.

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

Do not connect `ProviderGateway` to `launch_provider_invocation()` until the execution-ID/revision persistence strategy, lease-claim propagation into `GenerationRequest`, terminal-event reconciliation with the legacy request ledger, and remaining migration tests above are implemented and reviewed. The durable identity journal is implemented, but process isolation is not yet active in the standard worker path.
