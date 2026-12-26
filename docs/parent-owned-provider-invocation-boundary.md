# Parent-owned provider invocation boundary

Status: design contract; Worker Fleet integration is not complete.

## Required ownership split

The parent dispatcher owns the task's generation-fenced queue claim and ParentOwnedTaskLease heartbeat for the complete operation. The child receives one immutable ProviderInvocationRequest and performs only the bounded provider operation. It receives no queue, quota-ledger, telemetry-ledger, approval, sandbox, Docker, or shared-database authority.

The parent validates the returned ProviderInvocationResult against the exact request identity and digest, verifies that its lease is still live, then records provider accounting and continues with approval/request loading, staging, sandbox execution, output audit, durable result persistence, and fenced queue transition.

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
- PostgreSQLProviderUsageLedger.begin_request_fenced() checks the exact live queue generation in the same transaction as the journal start, but also generates its own attempt ID. The SQLite implementation does not currently provide the equivalent fenced method.
- DailyUsageLedger.reserve() increments the daily request count for each call; it has no attempt-idempotency key.
- SQLite and PostgreSQL token quota reserve() generate a new reservation ID on each call. The optional attempt_id is recorded, but the inspected schema does not enforce it as a unique reservation key.
- Token settle() consumes a live reservation and appends a usage event. A repeated settlement cannot safely be treated as an idempotent replay after the reservation has been deleted.
- Provider telemetry record_attempt() appends a new row and is not keyed by the invocation attempt ID.

Consequently, a retry around the current gateway can double-reserve daily request quota or create duplicate token reservations/usage records. Do not reuse these methods from a new parent dispatcher and assume retries are safe.

## Required next implementation

Before Worker Fleet integration, add a durable attempt coordinator with a caller-supplied stable attempt ID and atomic idempotency guarantees. It must coordinate request-journal creation, request quota reservation, token reservation, dispatch-intent commit, terminal result, and token settlement. For PostgreSQL, use one transaction and appropriate row/advisory locks. For SQLite, use BEGIN IMMEDIATE and equivalent generation fencing against the queue database; do not claim parity until the queue and journal transaction boundaries are proven.

Add crash-injection tests for every boundary: before and after each reservation; before and after dispatch-intent commit; provider response received but parent dies before journal/settlement; repeated parent preparation with the same attempt ID; duplicate child result delivery; stale generation attempting to start or settle; lease loss while the provider child is still running.

A stale or ambiguous attempt must fail closed. No Docker mutation or terminal queue transition may occur unless the parent still owns the live fenced claim and has confirmed heartbeat shutdown.