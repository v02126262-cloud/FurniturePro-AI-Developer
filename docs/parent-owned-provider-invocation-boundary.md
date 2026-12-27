# Parent-owned provider invocation boundary

Status: design contract; Worker Fleet integration is not complete.

## Required ownership split

The parent dispatcher owns the task's generation-fenced queue claim and ParentOwnedTaskLease heartbeat for the complete operation. The child receives one immutable ProviderInvocationRequest and performs only the bounded provider operation. It receives no queue, quota-ledger, telemetry-ledger, approval, sandbox, Docker, or shared-database authority.

The request/result envelope binds task ID, worker ID, lease generation, stable attempt ID, phase, exact request revision, execution ID, provider/model, and a canonical request digest. The parent validates the returned ProviderInvocationResult against every identity field and digest, verifies that its lease is still live, then records provider accounting and continues with approval/request loading, staging, sandbox execution, output audit, durable result persistence, and fenced queue transition.

## Provider attempt state machine

1. Parent creates a stable attempt identity for this dispatch and binds it to task ID, worker ID, lease generation, provider/model, and request digest.
2. Parent reserves daily request and token capacity idempotently for that attempt. A retry of parent-side preparation must return the same reservation, not consume another quota slot.
3. Parent commits dispatch_intent before the child can invoke the provider.
4. Child returns a response with exact attempt identity, request digest, token counts when supplied, and one of success, failure, or unknown.
5. Parent validates identity and live lease before accepting the result. It settles token usage once and appends the provider request terminal event.
6. If the child crashes or times out after dispatch intent, the attempt remains ambiguous. Do not retry the provider call automatically. Reconciliation requires provider-side evidence or an explicit operator decision.

unknown is not a successful response and must not carry response text. Missing exact token counts must remain unmetered/unknown; never estimate them.

## Existing persistence primitives and gaps

The repository already has append-only provider request events, immutable reconciliation records, token reservations, dispatch-intent events, settlement, and stale pre-dispatch reservation recovery. The existing gateway coordinates these operations inside ProviderGateway.generate().

The primitives are not yet a parent-owned idempotent dispatch protocol:

- SQLiteProviderUsageLedger.begin_request() generates a new UUID internally; it has no caller-supplied stable attempt ID and no queue-claim-fenced start operation.
- PostgreSQLProviderUsageLedger.begin_request_fenced() checks the exact live queue generation in the same transaction as the journal start, but also generates its own attempt ID. SQLite has no equivalent fenced start method.
- DailyUsageLedger.reserve() increments the daily request count for each call; it has no attempt-idempotency key. The PostgreSQL daily request ledger has the same semantic limitation.
- SQLite and PostgreSQL token quota reserve() generate a new reservation ID on each call. Both schemas have a partial unique index that prevents more than one `reserved` event for a non-null attempt_id. However, the API does not look up and return the existing reservation for a repeated attempt: a retry can fail on the uniqueness constraint instead of being an idempotent replay. The reservation row itself is keyed by a generated reservation_id.
- Token settle() consumes a live reservation and appends a usage event. A repeated settlement cannot safely be treated as an idempotent replay after the reservation has been deleted.
- Provider telemetry record_attempt() appends a new row and is not keyed by the invocation attempt ID.

Consequently, a retry around the current gateway can double-reserve daily request quota, or encounter a duplicate token reservation rather than safely recovering the original reservation. Do not reuse these methods from a new parent dispatcher and assume retries are safe.

## Trusted runtime wiring audit

The current trusted SQLite and PostgreSQL worker runtime constructors instantiate and pass the daily request-count ledger and provider request journal to ProviderGateway. They do not instantiate or pass DailyTokenUsageLedger / PostgreSQLDailyTokenUsageLedger, and they do not configure max_tokens_per_day or max_tokens_per_request. Token-budget primitives and migrations therefore exist, but the supervised trusted runtime does not currently enforce a durable daily token budget through its gateway configuration.

ProviderGateway itself supports an optional token_usage_ledger and token-budget configuration, but that optional capability is not wired by either trusted runtime constructor. Do not claim token quota enforcement in the supervised runtime until the configuration and persistence path are explicitly connected and tested.

The same runtime constructors instantiate queue, run-store, approval, request-quota, provider-usage, and free-tier adapters inside the worker runtime. The SQLite runtime passes those adapters to run_worker_loop; the PostgreSQL runtime passes them to run_postgresql_worker_loop. This confirms that the current supervised child runtime still owns the queue lifecycle and performs provider accounting through its own gateway. It is not yet the bounded child-only provider invocation described by the parent-owned design contract.

## SQLite provider-attempt preparation prototype

A first isolated primitive now exists in `orchestrator/provider_attempt_coordinator.py`. It accepts a caller-owned SQLite connection and refuses initialization unless the connection is idle and the same database already contains the queue, daily request counter, and provider request journal tables.

`prepare_attempt` opens one `BEGIN IMMEDIATE` transaction, verifies the exact claimed task, worker ID, lease generation, and unexpired timezone-aware lease, then binds a caller-supplied stable attempt ID to the request identity and SHA-256 request digest. It reserves the daily request count, writes an idempotency reservation row, creates the provider-attempt record, and appends the journal start event before committing. Replays return the original durable count only when the full identity and reservation linkage match. Conflicting reuse and incomplete reservation evidence fail closed. No network operation occurs inside this transaction.

Focused tests cover replay, conflicting identity, stale/expired claims, daily-limit contention between different attempts, rollback after an injected journal failure, and two independent connections racing on the same attempt ID.

This is deliberately a preparation prototype, not yet the production coordinator: it is not wired into Worker Runtime or ProviderGateway; it does not yet reserve token quota; it does not yet persist dispatch intent or idempotent terminal settlement; and it does not remove queue/database write authority from the child. Those integration and lifecycle steps remain mandatory before replacing the current runtime path.

## Transaction-boundary findings

A common database file or connection factory does not mean the current operations share one transaction:

- The SQLite trusted runtime creates queue, request-quota, provider-journal, approval, run-store, and free-tier adapters separately. Each adapter opens and commits its own SQLite connection. They share a database file, but there is no single transaction spanning queue-claim fencing, journal start, daily request quota, and token quota.
- The PostgreSQL trusted runtime passes one connection factory to its adapters, but each operation obtains its own connection and commits independently. PostgreSQLProviderUsageLedger.begin_request_fenced() does check the exact queue row and append the journal start in one transaction; the daily request quota and token quota are separate transactions.
- Therefore, the current PostgreSQL fenced journal primitive is useful but does not make the overall provider attempt atomic. Likewise, SQLite BEGIN IMMEDIATE on an individual ledger connection cannot atomically fence the queue claim and update separate ledgers unless those operations are deliberately moved onto one shared transaction/connection boundary.

The existing supervised child runtime also still invokes the worker loop with queue and ledger adapters in the child. This is not parent-owned provider accounting. Do not describe the parent-owned boundary as implemented until the child contract is narrowed to the bounded provider invocation and parent-side persistence is wired end-to-end.

## Token-reservation integration contract

The provider setup example intentionally places `DailyUsageLedger`, `DailyTokenUsageLedger`, and `SQLiteProviderUsageLedger` on one configured SQLite file. That permits a future coordinator to use one caller-owned connection, but it does not make the existing ledger methods transaction-scoped: `DailyTokenUsageLedger.reserve()` opens and commits its own transaction.

The current token ledger enforces several important invariants through unique partial indexes and triggers:

- one `reserved` event per non-null attempt ID;
- at most one dispatch-intent event and one terminal event per reservation;
- dispatch intent and terminal settlement must follow a matching reserved event;
- linked reservations cannot be settled as `settled` or `unknown` before dispatch intent;
- a reservation cannot be deleted without a terminal event;
- terminal usage must match exact immutable usage evidence.

A parent-owned coordinator must preserve these invariants rather than bypassing them. It must not call `DailyTokenUsageLedger.reserve()` while holding its own transaction because that method executes `BEGIN IMMEDIATE` on a separate connection and commits independently.

The coordinator's durable attempt record must also retain the token reservation identity and reserved maximum after the active reservation row is removed by settlement. Otherwise a replay after successful settlement cannot distinguish “already settled for this attempt” from “no reservation exists” and may incorrectly create a second reservation. The terminal event and exact usage evidence must be compared on replay; absence of an active reservation alone is not proof of successful settlement.

Before implementation, add schema-compatibility checks against the existing token ledger tables, indexes, and triggers. Tests must cover same-attempt replay before dispatch, after dispatch intent, after settlement, and after an unknown outcome; a conflicting token ceiling for the same attempt; policy changes racing reservation; daily budget contention across independent connections; and rollback when any token-event trigger rejects the transaction. Existing non-coordinator gateway callers must remain compatible.

## Concurrent terminal replay coverage

The SQLite coordinator test suite now includes two independent connections racing to finalize the same dispatched attempt with the same exact provider outcome. Both callers must observe the same durable result while exactly one metered usage event and one terminal reservation event are committed. This verifies database-serialized idempotent terminal replay; it does not establish PostgreSQL parity or parent-runtime integration.

## Invocation envelope version 2

The standalone `ProviderInvocationRequest` and `ProviderInvocationResult` use schema version 2. Both bind phase, request revision, and execution ID in addition to task, worker, lease generation, attempt, and request digest. A result with any mismatched phase/revision/execution identity is rejected before parent-side acceptance. Schema version 1 is intentionally rejected rather than silently defaulting missing identity fields. This is still a protocol primitive only; it is not wired into the trusted child runtime.

## Required next implementation

Before Worker Fleet integration, add a durable attempt coordinator with a caller-supplied stable attempt ID and atomic idempotency guarantees. It must coordinate queue-claim fencing, attempt/journal creation, daily request quota reservation, token reservation, dispatch-intent commit, terminal result, and token settlement.

- PostgreSQL: provide a transaction-scoped repository/session used by queue fencing and every provider-accounting write in the attempt transition. Use row locks and/or a stable advisory lock keyed by attempt ID. Do not call existing adapters that open independent connections inside that transaction.
- SQLite: provide a transaction-scoped repository on one connection to the same database file as the queue. Use BEGIN IMMEDIATE and validate task status, worker ID, generation, and unexpired lease within that transaction before the attempt transition. Separate adapter connections are not sufficient.
- In both backends, make repeated prepare return the same attempt and reservation identities; make terminal result and settlement replay-safe by comparing exact persisted payload/digest; reject conflicting replay; preserve ambiguous post-dispatch attempts without automatic retry.
- Keep provider network I/O outside the database transaction. Commit dispatch_intent before launching the child; after the response, start a new transaction, revalidate the live fenced claim, and persist the exact terminal outcome once. If lease is lost, preserve the provider outcome as recoverable evidence but do not continue sandbox or terminal queue operations under a stale claim.
- Migrate existing data without weakening current append-only, unique-event, budget, or fail-closed constraints. Maintain backward compatibility for existing ProviderGateway callers until the new coordinator is fully tested and explicitly adopted.

Add crash-injection and concurrency tests for every boundary: before and after each reservation; before and after dispatch-intent commit; provider response received but parent dies before journal/settlement; repeated parent preparation with the same attempt ID; duplicate child result delivery; conflicting duplicate result; stale generation attempting to start or settle; lease loss while the provider child is still running; and simultaneous prepare calls from separate connections.

A stale or ambiguous attempt must fail closed. No Docker mutation or terminal queue transition may occur unless the parent still owns the live fenced claim and has confirmed heartbeat shutdown.


## PostgreSQL coordinator implementation plan — 2026-12-27

The PostgreSQL adapters already expose the primitives needed for a shared transaction, but their public methods are not composable inside one transaction: `PostgreSQLProviderUsageLedger`, `PostgreSQLDailyUsageLedger`, and `PostgreSQLDailyTokenUsageLedger` each obtain and commit their own connection. The new coordinator must therefore issue transaction-scoped SQL directly through one caller-owned DB-API connection; it must not call those adapter methods while a coordinator transaction is open.

### Durable coordinator state

Add a migration-owned mutable `provider_attempts` state row keyed by caller-supplied `attempt_id`, plus a request-reservation identity row. The attempt row retains immutable request identity (task, worker, lease generation, provider, model, role, phase, request digest, UTC accounting date, daily request count, token reservation ID and ceiling) and a constrained lifecycle state (`prepared`, `dispatch_intent`, `success`, `failure`, `unknown`, `not_sent`). Terminal rows retain exact token counts and an outcome digest so a duplicate result can be compared byte-for-byte at the semantic payload level.

The append-only journals remain authoritative evidence, not mutable state: `provider_request_events` records start/terminal events, `provider_token_reservation_events` records reserved/dispatch/terminal events, and `provider_daily_token_events` stores exact usage. Add uniqueness/FK constraints only after migration preflight verifies existing data can satisfy them. Do not rewrite or weaken existing append-only triggers.

### Transaction boundaries

1. **Prepare:** begin one transaction; acquire a transaction-scoped advisory lock for the attempt ID; return the existing attempt only if every immutable identity and reservation policy field matches. Otherwise lock the queue row `FOR UPDATE`, validate status/worker/generation and PostgreSQL `clock_timestamp()` lease expiry, serialize the provider/model token budget using the existing `provider_token_budget_guard` row, then reserve request quota, token capacity, create the attempt state row, and append both `started` and `reserved` evidence before one commit.
2. **Dispatch intent:** lock the attempt row and queue row in a consistent order, revalidate the exact live fenced claim against database time, append exactly one token `dispatch_intent` event, change attempt state, and commit before any provider process/network invocation. Replays must not authorize another invocation.
3. **Terminal evidence:** acquire the attempt advisory/row lock; compare any already-terminal attempt against the exact outcome and token counts. For a first result, append exact usage evidence, append the matching token terminal event, delete only the active reservation after the existing trigger accepts that terminal evidence, append the provider request terminal event, and persist the attempt terminal state in one transaction. Duplicate identical deliveries return the same durable result; conflicting duplicates fail closed.
4. **Lease loss:** recording a provider result as immutable recoverable evidence is distinct from mutating authoritative task state. If the task lease has been superseded, preserve the provider outcome and accounting evidence, but do not continue sandbox work or perform queue completion/block/retry transitions under the stale claim. A separate fenced queue transition must revalidate the live claim.
5. **Recovery:** prepared attempts with no dispatch marker may be safely classified/released as not sent only when the parent can prove dispatch never began. A durable dispatch marker without a terminal result is ambiguous; retain reservation and require reconciliation/recovery, never auto-dispatch a second provider call.

### Lock ordering and failure policy

The implemented operations currently use distinct, explicit lock paths rather than one universal order: prepare takes the attempt advisory lock, then the queue row, then the provider/model budget guard before creating the attempt; dispatch locks the attempt row, then the queue row and optional reservation; terminal finalization locks the attempt row, then the provider/model budget guard and optional reservation. Preserve these operation-specific orders and review any future recovery path against token-ledger trigger row locks before implementation; do not introduce a cycle by acquiring a later lock before an earlier lock in the same path. Database network I/O to the provider is always outside the transaction. Connections must have finite driver connect/statement/lock timeouts. Any schema mismatch, stale claim at dispatch, missing journal evidence, conflicting replay, or uncertain dispatch state fails closed.

### Required PostgreSQL acceptance tests

- Real PostgreSQL 15, 16, 17, and 18 tests for two independent connections racing the same prepare, different attempts contending for the last request slot, and different attempts contending for the last token capacity.
- Same-attempt replay before and after dispatch, after exact settlement, and after unknown outcome; reject changed digest, claim generation, token ceiling, outcome, or usage.
- Inject failures after request quota reservation, after token reservation, after provider-start journal insertion, after dispatch marker insertion, and before terminal reservation deletion; each transaction must roll back every write in its boundary.
- Duplicate identical child result delivery commits one usage event and one terminal token event; conflicting duplicate delivery commits nothing.
- Parent crash after dispatch intent remains ambiguous and never becomes an automatic retry. Lease reclaim during provider execution still permits durable result evidence recording but forbids stale queue transitions and sandbox continuation.
- Migration preflight tests reject conflicting pre-existing attempt/reservation identities and verify append-only triggers, unique indexes, and FK enforcement remain active.

Implementation status: design only. No PostgreSQL coordinator code or migration is claimed by this section. The current SQLite coordinator remains standalone, and the trusted child runtime has not adopted either coordinator.


## PostgreSQL provider attempt state migration 0016

Migration `0016_durable_provider_attempt_state.sql` introduces a lockable mutable state projection keyed by `attempt_id`, while retaining the existing request and token journals as append-only evidence. It binds task/worker/lease generation, provider/model/role/phase, request digest, UTC quota date, request limit, token reservation identity, and reserved token ceiling.

Allowed transitions are deliberately narrow: `prepared -> dispatch_intent` or `prepared -> not_sent`; after dispatch, `dispatch_intent -> success|failure|unknown`. Terminal state and request/reservation identity are immutable. An append-only per-attempt transition event table records one digest per transition type. Migration preflight rejects duplicate active reservation attempt IDs before adding a unique partial index.

This is schema groundwork only. It does not yet implement the PostgreSQL coordinator, atomically reserve request/token quotas, write the transition events, validate a live lease, or reconcile ambiguous dispatched attempts. The migration contract test is added, but migration application and PostgreSQL 15–18 execution still require CI confirmation.


### PostgreSQL coordinator transaction constraints — 2026-12-27

A closer adapter/schema review established two compatibility requirements for the forthcoming coordinator:

- Token-budget reservation is optional in the existing SQLite coordinator. Migration 0016 therefore permits both `token_reservation_id` and `reserved_tokens` to be NULL together, or present together; a token reservation must not be fabricated when token budgeting is disabled. The optional request `phase` is likewise nullable.
- PostgreSQL request quota is represented by `provider_daily_usage(provider_id, utc_date, requests)`. The existing adapter consumes one request slot with a conditional upsert and does not refund it on a later `not_sent` outcome. The coordinator must perform that same upsert inside its own preparation transaction and persist the returned daily count on the attempt. It must not attempt to decrement the counter during release/finalization.

The migration was tightened accordingly: it stores `daily_request_count`, makes token reservation identity optional as an all-or-nothing pair, and validates each transition-event insert against the current attempt state and expected request/terminal digest. Contract tests were extended for these invariants.

Implementation remains intentionally pending until the coordinator can use one caller-owned DB-API connection for queue fencing, request quota, token budget guard/reservation, provider journals, and attempt state. Calling existing adapters from inside that flow is not atomic because they each open and commit their own connection.


### PostgreSQL coordinator: atomic preparation implemented — 2026-12-27

Added `orchestrator/postgresql_provider_attempt_coordinator.py` with the first executable PostgreSQL coordinator operation, `prepare_attempt`. It owns one DB-API connection and one transaction, and intentionally does not call the existing request/token ledger adapters.

Preparation takes an attempt-scoped advisory transaction lock, locks and validates the exact claimed queue row and live lease generation, reserves the daily request slot through the existing conditional upsert, optionally locks the provider/model token-budget guard and reserves token capacity, then writes the attempt projection, its `prepared` transition evidence, and the immutable `started` provider-request event before one commit. A failed stage rolls the entire transaction back. Token quota remains optional, matching SQLite behavior. The configured token daily limit is now part of the immutable PostgreSQL attempt identity.

A source-contract test specifies the one-connection transaction, lock order, quota upsert, optional token guard/reservation, and replay identity checks. This is not yet a full parity implementation: dispatch-intent, terminal outcome recording, lease-loss evidence handling, recovery, and live PostgreSQL integration/concurrency tests remain outstanding. The new Python source and contract test have not yet been executed in CI.


### PostgreSQL coordinator: durable dispatch marker — 2026-12-27

Added `mark_dispatch_intent(attempt_id)`. It locks the durable attempt, checks the exact queue worker/generation and live lease under a queue-row lock, verifies the active optional token reservation identity, and in one transaction writes the token-reservation `dispatch_intent` event (when enabled), advances the attempt projection, and appends the matching immutable attempt-state event. The caller must wait for this method to commit successfully before starting provider I/O.

The method fails closed on replay: an already-marked attempt verifies its immutable state event and, when applicable, token-reservation marker, then raises an ambiguity error. It never returns a success-shaped value that could be mistaken for permission to repeat provider I/O. A stale/expired lease is rejected and no dispatch marker is committed. This deliberately does not write a second `provider_request_events` row: that journal's established contract records request start and terminal provider outcomes, while the new attempt-state journal records the dispatch boundary.

The source-contract suite now covers the fencing check, both durable markers, transaction commit, and replay evidence. No live PostgreSQL test or successful CI result is claimed yet. Terminal outcome finalization and recovery remain outstanding.


### PostgreSQL coordinator: terminal outcome finalization — 2026-12-27

Added `finalize_attempt(attempt_id, outcome, input_tokens, output_tokens)` to the PostgreSQL coordinator. It uses one DB-API transaction to lock the attempt, validate the prior durable lifecycle and provider-request start evidence, and persist the terminal attempt projection plus append-only transition and provider-request events.

For an enabled token reservation, the same transaction locks the provider/model budget guard, verifies the active reservation and dispatch evidence, writes exact metered usage (or an explicit unmetered/unknown usage row), writes the linked terminal reservation event, and deletes the active reservation only after that terminal evidence is accepted. A `not_sent` result is accepted only from `prepared` with no dispatch marker; it writes no usage row and releases only through a `not_sent` reservation event. Token budgeting remains optional.

Terminal replay checks the original outcome, digest, token counts, provider-request journal, attempt-state journal, and token terminal evidence before returning. Conflicting replay fails closed. Provider-result evidence is deliberately accepted without checking the current queue lease: the provider may have completed after lease loss. This method never mutates `queued_tasks`; sandbox continuation and queue completion/retry must be separately fenced against the current claim.

This is an implementation milestone, not proof of end-to-end integration. The coordinator is not yet wired into the trusted child runtime, and recovery/reconciliation remain outstanding. Real PostgreSQL integration coverage has been added for concurrent identical success finalization across two connections, conflicting terminal replay, lease loss/reclaim before recording the provider result, unknown metering, and pre-dispatch not-sent release. These cases are not considered validated until the PostgreSQL 15–18 CI matrix completes successfully; CI validation is pending for the commits that introduced this coverage.


### PostgreSQL coordinator: attempt-to-usage evidence — 2026-12-27

Migration `0017_provider_attempt_usage_evidence.sql` adds a restrictive foreign-key link from each metered or unknown terminal attempt to its immutable `provider_daily_token_events` row. A database trigger verifies provider, model, UTC date, exact input/output counts for metered outcomes, and the unmetered/null-token shape for unknown outcomes. The migration fails closed if terminal attempts already exist without a usage link.

The coordinator now records token usage for every provider outcome except `not_sent`, regardless of whether a token-budget reservation was enabled. It serializes this write with the provider/model budget guard, stores the returned usage-event ID on the attempt projection, and checks that exact link on replay. Optional reservation settlement reuses the same event ID; it does not create a second usage row. Integration coverage includes the no-reservation path.

## PostgreSQL pre-dispatch recovery boundary

The PostgreSQL coordinator exposes `recover_pre_dispatch_attempt(attempt_id)` as a narrow recovery operation. It delegates to the row-locked terminal finalizer with `not_sent`; that transaction accepts only a `prepared` attempt with intact preparation evidence and no dispatch-intent evidence in either the attempt journal or optional token-reservation journal. A durable dispatch marker is never converted to `not_sent`: the attempt remains ambiguous, its reservation is retained, and provider I/O is not repeated automatically. This operation records only provider-attempt accounting evidence; it does not change queue state or revive an expired lease. This is a recovery primitive, not yet a scheduled recovery worker or Worker Fleet runtime integration.


## Provider-only invocation core prototype — 2026-12-27

A first capability-minimal execution core now exists in
`orchestrator/provider_invocation_child.py`. It accepts one schema-v2
identity-bound request and a single injected provider callable, invokes that
callable at most once, and returns a schema-v2 result bound to the exact request.

- A normal text/usage response is validated against the request's output cap
  and identity digest.
- An adapter exception is reported as `unknown`, with a fixed sanitized error
  code and no exception text. The adapter is never retried.
- An unsupported adapter return is also reported as `unknown`.
- Malformed request JSON is rejected before the adapter is invoked.
- The module imports no worker runtime, queue, database, ledger, or sandbox
  implementation.

This is an isolated execution-core prototype, **not yet an OS child entrypoint
or a complete security boundary**. The callable is supplied by trusted code;
Python-level injection cannot prove that an arbitrary callable lacks ambient
capabilities. Still outstanding: fixed provider adapter construction from
trusted configuration, bounded process/IPC launcher integration, secret
provisioning without database credentials, cancellation/deadline propagation,
and parent-side lease/attempt finalization. Do not route production tasks
through this prototype yet.

Focused tests were added for one-call success, ambiguous exception handling,
invalid adapter output, malformed request rejection, and missing adapter
rejection. CI must validate the exact feature-branch head before this
prototype is treated as a verified milestone.


## Fixed provider child IPC prototype — 2026-12-27

A separate one-request process entry point now exists:

- `orchestrator.provider_invocation_child_entry` is a fixed OpenRouter-only
  entry point. It accepts only `provider_id=openrouter` and model IDs ending
  in `:free`; it reads only `OPENROUTER_API_KEY` from its explicit child
  environment and does not receive a database URL.
- `orchestrator.provider_invocation_process` implements a single bounded,
  length-prefixed request frame and exactly one bounded identity-bound result
  frame. Truncated frames, zero/oversized frames, and trailing data are rejected.
- The process entry point installs the existing Linux parent-death/process-group
  guard before importing the provider adapter. It emits no diagnostic text to
  stdout or stderr and returns a non-zero exit code on bootstrap/protocol errors.
- The adapter performs one OpenRouter request with a 90-second cooperative
  deadline, no retry, no redirect, and no provider fallback.

This is still a prototype, not a production dispatch path. The parent-side
launcher for this provider-only entry point is not yet integrated with
`PostgreSQLProviderAttemptCoordinator`; no production task should use it yet.
The next required work is a parent launcher with an explicit one-key environment,
a hard wall-clock timeout/output cap, dispatch-intent persistence before process
creation, and terminal result validation/finalization against the exact task,
worker, lease generation, attempt and request digest. A process crash after
dispatch intent remains ambiguous and must never trigger automatic replay.



## Provider-only parent launcher prototype — 2026-12-27

A dedicated parent-side launcher now exists in
`orchestrator/provider_invocation_client.py`. It is intentionally separate
from the legacy `worker_process_client`, whose response decoder and worker
spec belong to the full worker-child protocol.

The new launcher:
- accepts only the schema-v2 provider request and the fixed OpenRouter
  `:free` profile;
- starts the fixed `orchestrator.provider_invocation_child_entry` module,
  never a caller-selected executable or adapter path;
- passes an explicit minimal environment containing the provider key and,
  on Linux, the parent-death identity tokens; it does not pass a database DSN;
- sends one length-prefixed request and closes stdin;
- supervises the complete process group with a 90-second wall-clock deadline
  and a bounded aggregate output cap;
- accepts only one bounded response frame, validates its schema and every
  request identity field, and never retries a failed or ambiguous invocation.

The launcher is deliberately accounting-agnostic. Its caller must first
commit the coordinator's durable `dispatch_intent`; after any timeout, child
crash, cancellation, or malformed response, the caller must preserve the
attempt as ambiguous/unknown and must not automatically relaunch it. The
launcher does not prepare/finalize PostgreSQL attempts, heartbeat leases, or
perform queue transitions. The new focused tests cover the minimal environment,
fixed entry point, request framing, identity-bound response validation, and
rejection of a non-allowlisted provider. These tests and the existing
PostgreSQL 15–18 matrix must pass on the exact feature-branch head before this
prototype is treated as verified. It is not yet a production dispatch path.


## Provider-only parent launcher hardening — 2026-12-27

A source review found that the generic POSIX launcher originally capped stdin writes at 16 KiB while the provider IPC envelope allows 1 MiB plus its four-byte frame header. That mismatch would reject valid larger prompts before the child could parse them. The launcher now has a shared bounded stdin ceiling of 1,048,580 bytes, validates caller-supplied limits against that ceiling, and the focused test sends a full-size 1 MiB payload through the supervised pipe.

The one-shot stdin writer now loops over partial writes until the entire frame has been accepted by the pipe. A failed or zero-length write remains an ambiguous delivery failure; the one-shot capability is consumed before writing, so the caller cannot send a second frame as a recovery attempt. A focused fake-stream test covers partial writes. A client test also asserts that supervisor cancellation propagates without relaunching the child.

These are source and test additions; no local test execution is claimed. The latest observed GitHub Actions run at the time of this note was still pending with no jobs published, and earlier runs for intermediate heads were cancelled. CI must validate the exact final feature-branch HEAD.

## Current integration boundary after launcher hardening

The PostgreSQL coordinator now exposes preparation, durable dispatch intent, terminal finalization, and pre-dispatch recovery primitives. The provider-only parent launcher exposes one bounded child invocation. They are still separate components: no parent orchestration service currently composes these calls into a single task-phase lifecycle.

The live PostgreSQL worker iteration still invokes the legacy `resume_claimed_task(..., gateway, ...)` path. That path continues to use `ProviderGateway` for provider execution and its existing request/quota ledgers. The provider-only child is not called by the live runtime, and the PostgreSQL coordinator is not yet called by that runtime. Do not mark the parent-owned provider boundary as integrated or production-ready.

The next safe integration unit is a dedicated parent-owned invocation service with injected dependencies and no implicit global state. Its contract must be:

1. Build one immutable schema-v2 request from the current phase and exact `LeaseClaim`; derive and persist a stable attempt ID before preparation. Bind the request digest to task, worker, lease generation, phase, request revision and execution ID.
2. Call `prepare_attempt` with that exact identity and quota policy. A repeated preparation may return the same prepared attempt, but must reject changed identity or token policy.
3. Call `mark_dispatch_intent` and wait for its transaction commit. Only that fresh transition authorizes a single child launch.
4. Invoke `launch_provider_invocation` exactly once. On normal response, validate the full envelope identity and call `finalize_attempt` with exact outcome and token counts. On timeout, cancellation, child crash, output overflow or malformed response after dispatch intent, record `unknown` when the parent can establish the terminal failure evidence; otherwise leave the durable dispatch state ambiguous. Never retry automatically.
5. Revalidate the live queue claim and heartbeat before any subsequent sandbox, persistence or queue transition. A stale lease may still allow immutable provider-outcome evidence to be recorded, but never stale queue mutation or sandbox continuation.
6. Keep the existing `ProviderGateway` path available until the new invocation service passes unit, crash-injection, and real PostgreSQL 15–18 integration tests. Switch the live runtime only in a separate reviewed change after the acceptance matrix is green.

Before implementation, add tests for deterministic attempt-ID derivation, exact request construction from a phase, dispatch authorization exactly once, child cancellation and malformed frames, finalize success/failure/unknown, duplicate result replay, lease loss during child execution, and proof that no sandbox or queue operation occurs after lease loss.


## Worker Fleet integration audit — 2026-12-27 (follow-up)

The current feature-branch implementation was re-read against the runtime and controller call graph. The standalone service and PostgreSQL coordinator are real, tested primitives, but the normal Worker Fleet execution path still does not invoke them.

### Confirmed runtime facts

- `resume_claimed_task()` renews the exact incoming `LeaseClaim`, creates one `FencedLeaseHeartbeat`, and passes its cancellation event plus a live-claim guard into `execute_current_phase()`. It does not currently pass the heartbeat object itself.
- `execute_current_phase()` still calls `execute_current_role()`, which builds the role prompt and invokes `ProviderGateway.generate()`.
- `run_trusted_postgresql_worker_runtime()` still constructs the regular `ProviderGateway` with PostgreSQL daily request quota, provider telemetry, and free-tier registry adapters, then starts `run_postgresql_worker_loop()`.
- `ParentOwnedProviderInvocationService.invoke()` independently requires a fully formed v2 request envelope, provider credential, trusted package-root cwd, live lease object, and explicit daily/token limits. It performs prepare, dispatch-intent commit, one child launch, terminal settlement, and a final live-lease check.
- The service deliberately does not own the role prompt, gateway character budgets, free-tier registry lookup, queue transitions, or engine result conversion. Those responsibilities must be connected explicitly by the caller.

### Integration obligations before enabling the new path

1. Add an explicit invocation-executor seam to the engine/controller. Preserve the existing `ProviderGateway.generate()` route for non-PostgreSQL and legacy callers; do not silently switch all gateway users.
2. Pass the live `FencedLeaseHeartbeat` (or a narrow lease protocol backed by it) into the PostgreSQL invocation executor. The executor must use the heartbeat's latest claim and cancellation state, not a stale initial claim or a second heartbeat.
3. Define deterministic `request_revision` and `execution_id` construction from durable task/phase/role execution state. The same logical attempt must reconstruct the same identity after a parent-side preparation retry; a changed prompt or execution scope must produce a different identity. Do not generate a fresh random ID on every call.
4. Split gateway preflight from legacy accounting. Preserve provider/model identity checks, verified-free-tier checks, prompt/output/total-character budgets, and configured request caps while ensuring the old daily request ledger, provider telemetry ledger, and token ledger are not also mutated for a parent-owned invocation.
5. Convert a finalized success into the engine's `GenerationResult` only after exact metering and durable PostgreSQL finalization. A failure may be retryable only if the child protocol can prove a provider rejection and expose the existing narrow safe-retry classification; transport errors, timeouts, missing usage, and unknown outcomes must remain blocked for reconciliation.
6. Add tests through the actual `resume_claimed_task → execute_current_phase → execute_current_role → invocation executor` route. Cover prompt identity stability, heartbeat renewal/loss while the child runs, exactly one request-quota reservation, exactly one token reservation/settlement, old-ledger non-use, finalization-before-engine-acceptance, and ambiguous-outcome blocking.
7. Keep the PostgreSQL 15/16/17/18 coordinator integration suite and existing legacy gateway suite green. The passing coordinator test with a fake launcher is not by itself proof that the supervised Worker Fleet runtime is integrated.

### Current test evidence and status

The PostgreSQL parent-owned integration test file currently contains two tests: a real PostgreSQL queue/lease/coordinator success-and-replay test using a fake launcher, and a UTC-midnight preparation replay test. The separate service unit suite covers pre-dispatch lease loss, post-finalization lease loss, dispatch replay, launch ambiguity, missing token usage, and identity mismatch. These are useful primitive-level checks, but they do not yet exercise the complete Worker Fleet controller/engine integration route described above.

The CI run for HEAD `c14afc530a4910ac0caf01a8d5128ec911662aec` completed successfully with all eight jobs, including PostgreSQL 15–18. This validates the current branch snapshot; it does not change the integration status stated at the top of this document.
