# Parent-owned task lease protocol

Status: design contract; staged implementation in progress. The first parent-side
lease primitive is implemented in `orchestrator/parent_owned_task_lease.py` with
focused fake-based and SQLite tests. It is not yet wired into Worker Fleet,
controller provider execution, or sandbox dispatch. This does not enable sandbox
dispatch.

## Verified current boundary

- `run_supervised_worker_fleet` reserves and heartbeats a process-capacity slot,
  launches a child, and supervises its OS process lifetime.
- The trusted child runtime calls the existing SQLite or PostgreSQL worker
  polling loop. That loop claims a task and invokes
  `resume_claimed_task(..., lease_claim=claim)`.
- `resume_claimed_task` renews the exact generation-bearing claim, starts
  `FencedLeaseHeartbeat`, checks the live claim around provider execution, and
  exits the heartbeat context when the provider phase returns.
- The parent receives a bounded process response and process metadata. It does
  not receive the original task claim, the latest renewed claim, or a
  parent-controlled provider-phase transaction boundary.
- PostgreSQL process-slot reservations and worker-presence heartbeats are not
  task queue leases and must never be treated as task ownership.
- The approved sandbox executor accepts an original `LeaseClaim` plus a
  SQLite create-intent journal, but those inputs identify an attempt; they do
  not independently prove that the queue still grants live ownership.
- `ParentOwnedTaskLease` now provides a parent-side single-claim coordinator:
  synchronous initial renewal, generation-preserving heartbeat, live-claim
  assertions, confirmed heartbeat shutdown, and fenced complete/block methods.
  No production dispatcher calls it yet; current child runtime behavior is
  unchanged.

## Invariants

1. **One task-lease owner.** The parent dispatcher owns the original
   generation-bearing `LeaseClaim` from successful claim until a fenced
   terminal/continuation transition or explicit relinquishment. The child
   never claims, renews, releases, blocks, retries, or completes that task.
2. **Continuous fencing.** A parent-owned `FencedLeaseHeartbeat` remains live
   across provider execution, result validation, approval/request revalidation,
   staging, sandbox execution, output audit, and durable result persistence.
   Every queue mutation uses the latest claim returned by that heartbeat.
3. **No authority by serialization.** A task ID, execution ID, old claim, child
   exit code, process-slot lease, or successful provider response is not proof
   of current queue ownership.
4. **Last responsible check.** The parent calls both
   `heartbeat.require_live()` and `queue.assert_claim(heartbeat.current_claim)`
   immediately before any sandbox create-intent is written and before Docker
   create is permitted. The final gate also rechecks the exact request revision
   and latest non-revoked human approval for the exact manifest fingerprint.
5. **No child Docker authority.** Docker socket paths, daemon endpoints,
   Docker credentials, backend handles, lifecycle callbacks, and create-intent
   journal handles are parent-only. The child cannot create, start, stop,
   inspect, or remove containers.
6. **Fail closed on uncertainty.** A lost heartbeat, superseded generation,
   expired lease, revoked approval, changed request revision, ambiguous provider
   outcome, ambiguous Docker create, or failed durable write prevents further
   mutation and enters a bounded recovery/manual-review path.
7. **Separate resource leases.** Process-slot reservations bound concurrent OS
   children. They do not replace, extend, or fence task queue claims.

## Target execution sequence

1. Parent validates runtime configuration and reserves a process slot.
2. Parent performs recovery/journal inspection, then calls
   `claim_next_fenced` itself and retains the returned original claim.
3. Parent constructs and starts `FencedLeaseHeartbeat`; startup must establish
   a successful initial renewal before child launch.
4. Parent loads the saved task, exact request revision, required approval
   evidence, and bounded phase input. It checks the claim again before dispatch.
5. Parent launches a child for one bounded provider phase only. The child gets
   the minimum immutable phase input and provider credential required for that
   call. It does not get task-queue claim authority or a Docker interface.
6. Child returns a strictly framed, size-limited provider result and bounded
   metadata. Timeout, crash, malformed output, or uncertain provider outcome
   is not interpreted as a successful phase.
7. Parent checks heartbeat health and current claim, validates the response
   against the task and phase contract, rechecks request revision and approval,
   and persists provider usage/recovery evidence and phase output using
   generation-fenced writes.
8. If the task is explicitly sandbox-eligible, parent stages the approved
   files and prepares the manifest. Parent rechecks claim, exact request
   revision, and latest approval before the sandbox executor's final gate.
9. Parent alone invokes the approved sandbox executor. The executor writes the
   durable create intent immediately before Docker create, binds only the
   exact returned full container ID, and marks a lost create response
   ambiguous. It never blindly retries create.
10. Parent audits outputs and durably records the execution result and
    recovery evidence while the heartbeat remains live.
11. Parent stops and joins the heartbeat, verifies shutdown, then performs the
    explicit fenced queue transition using the latest claim. If heartbeat
    shutdown or the transition is uncertain, it does not report success.
12. Parent releases its process-slot reservation only after child termination
    is confirmed and the task-lease outcome has been durably classified.

## Required interfaces (proposed, not existing APIs)

- A parent-side claim coordinator that owns queue, claim, heartbeat, and
  generation-fenced transitions.
- The coordinator rejects a queue response whose `worker_id` differs from
  its configured parent worker before renewal or heartbeat startup.
- A one-phase child request/response contract that contains no queue mutation
  methods, Docker handles, or reusable lease authority.
- A provider result validator that binds output to task ID, phase, request
  revision, execution ID, and bounded response digest.
- A parent-side persistence boundary for provider usage, attempt recovery,
  phase artifacts, and final execution result. The child must not be able to
  write task status or bypass parent validation.
- A sandbox dispatch coordinator that accepts only the parent's live claim
  context and revalidates exact approval/request state at the create boundary.
- A recovery record that correlates task ID, lease generation, request revision,
  execution ID, provider attempt, create-intent ID, exact container ID (when
  known), audit outcome, and terminal queue transition.

The existing provider gateway and usage ledgers currently perform durable
writes during provider execution. The implementation must explicitly split
those writes or mediate them through a narrow parent-owned service; merely
removing the child queue loop is not sufficient. For PostgreSQL, use a
least-privilege child database role if any child-side database access remains.
For SQLite, a shared database file is not a security boundary: do not claim
that the child is unable to mutate queue tables while it can write that file.

## Failure-injection acceptance matrix

| Failure point | Required behavior |
| --- | --- |
| Claim expires before child launch | Parent refuses launch; no provider call or Docker mutation. |
| Initial heartbeat renewal fails | Parent does not launch child. |
| Generation is superseded during provider work | Parent cancels child, rejects output, performs no sandbox mutation or stale queue write. |
| Child timeout/crash or malformed frame | Parent records bounded ambiguous outcome; no blind provider retry. |
| Approval revoked or request revision changes | Parent rejects dispatch before staging/create; no Docker mutation. |
| Lease lost during staging | Parent aborts and cleans staging; no Docker mutation. |
| Lease lost immediately before create | Final gate rejects; create-intent and Docker create do not occur. |
| Create response is lost | Mark exact execution ambiguous; reconcile by daemon identity and labels; never retry create automatically. |
| Exact container ID cannot be durably bound | Do not start/stop/remove by guessed or partial ID; retain for reconciliation. |
| Output audit or result persistence fails | Do not mark task successful; preserve recovery evidence and require reconciliation. |
| Heartbeat cannot stop/join cleanly | Do not report success or perform an unfenced terminal transition. |
| Process-slot lease is lost while task lease remains live | Stop/terminate child safely; parent still classifies task lease independently. |

## Staged implementation and rollout

1. **Implemented as a standalone primitive:** add the parent-side queue/heartbeat
   coordinator and deterministic fake-based plus SQLite lifecycle tests. It is
   not connected to dispatch, and current child runtime behavior is unchanged.
2. Next: split the controller into explicit claim preparation, one-phase
   execution, and parent-side fenced persistence primitives. Preserve the
   existing synchronous API as a compatibility wrapper until parity tests pass.
3. Add a child one-phase protocol and prove that its request/response cannot
   mutate queue state or carry Docker authority. Test malformed, oversized,
   replayed, and mismatched frames.
4. Add parent-owned orchestration for SQLite and PostgreSQL independently.
   Do not assume a shared SQLite file offers child isolation.
5. Integrate the durable sandbox request store and create-intent journal only
   after lease continuity, exact approval/request revision checks, and
   generation-fenced persistence pass the complete failure matrix.
6. Keep the feature opt-in until all CI matrices pass and a read-only recovery
   review confirms no unresolved ambiguous executions. Do not auto-merge,
   deploy, or apply production migrations as part of this feature.

## Explicit non-goals

This protocol does not make provider calls exactly-once, does not auto-approve
sandbox execution, does not make Docker cleanup automatic, and does not permit
the child process to own the task lease. It does not convert process-slot
reservations into task leases.


## Parent-owned provider gateway adapter — 2026-12-27

- Added `orchestrator/parent_owned_provider_gateway.py` as a GenerationRequest-compatible adapter over `ParentOwnedProviderInvocationService`.
- The adapter binds each invocation to the exact task, worker, lease generation, phase, prompt revision, and fresh execution ID; the existing attempt ID and request digest bind the durable dispatch identity.
- It delegates request quota, token reservation, free-tier verification, dispatch-intent persistence, terminal usage, and ambiguous-outcome handling exclusively to the PostgreSQL coordinator/service. It intentionally exposes no legacy `usage_ledger` or `telemetry_ledger`.
- The controller now recognizes the explicit `accounting_mode = "parent_owned"` capability only when an invocation service is present, and forwards the exact lease claim to the adapter. Legacy gateway behavior remains unchanged.
- Added focused adapter tests for successful mapping, ambiguous outcomes, lease loss, missing claims, and single-owner accounting.
- This is an adapter/controller integration milestone only. The existing PostgreSQL worker runtime still claims tasks and runs the engine in its child process; the adapter must not be presented as a completed parent-owned Worker Fleet runtime. Parent-side queue ownership, heartbeat orchestration, runtime composition, task-level resume inspection, and full PostgreSQL failure-injection tests remain outstanding.
