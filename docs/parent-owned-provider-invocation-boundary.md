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
