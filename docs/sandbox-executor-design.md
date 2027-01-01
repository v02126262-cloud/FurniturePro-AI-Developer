# Trusted sandbox executor — implementation contract

Status: bounded process supervision, a POSIX subprocess adapter, an explicit Docker container lifecycle controller, and a read-only orphan reconciliation planner are implemented. The pinned-socket Engine API adapter now supports bounded container listing and full-ID inspection through GET-only endpoints. The Docker lifecycle uses `create → start → wait → logs → remove`; it captures and validates the container ID, stops a running container after timeout or intermediate failure, and treats removal failure as a hard execution error. Unit tests use a fake backend. The CLI backend is covered by mocked adapter tests, including `run`→`create` argument conversion and bounded partial-log handling. New containers carry application-managed, namespace, and execution-ID labels. Orphan reconciliation is currently a pure dry-run planner: it requires the pinned daemon identity, exact ownership labels, unique execution IDs, stopped state, and a stale-age threshold; it produces no delete/stop actions. The fail-closed inventory adapter now composes the Engine API probe with the dry-run orphan planner: it verifies the operator-pinned daemon ID before and after inspection, bounds the list to at most 100 records (rejecting an inventory exactly at the ceiling because truncation cannot be excluded), requires unique canonical full IDs, inspects every exact ID, and cross-checks list versus inspect identity, state, creation time, and labels. Any partial or inconsistent response discards the entire inventory. Fake-probe tests cover daemon substitution, truncation, duplicate/short IDs, inspect mismatches, malformed labels, and partial failures. This remains a read-only planner for already-stopped containers; it does not correlate records to authoritative task/Worker Fleet leases, and no real-daemon integration has been run. A separate SQLite reconciliation-audit journal provides unique idempotency keys, exclusive expiring planner reservations with generation fencing, and append-only event history; the reconciliation journal bridge records candidate and rejection evidence with a stable plan fingerprint, and replays are skipped after terminal audit. These planner reservations are not the Worker Fleet/task-execution lease and do not prove that the corresponding workload is stopped or no longer owned. A `completed` journal record means only that audit evidence was persisted; it does not mean the container execution completed or was cleaned up. Event payloads are capped at 16 KiB. A separate read-only verifier checks SQLite integrity, generation fencing history, terminal-state evidence, event identities, JSON payloads, and bounded row counts; it reports corruption without attempting repair. A read-only crash recovery coordinator now verifies the journal before and after inspection, classifies active/expired leases and terminal executions, and emits bounded operator recommendations; it fails closed on corruption or concurrent journal changes and never resumes work or calls Docker. A separate read-only task-queue recovery inspector validates SQLite integrity, task contracts, lease/status coherence, bounded event history, and orphan events; it classifies pending, active, expired, and terminal tasks without claiming or dispatching them. A deterministic retry-policy module now classifies transient failures, applies bounded exponential backoff with task-scoped stable jitter, and stops at a configured attempt limit; validation, security, approval, budget, and unknown failures route to manual review. Retry decisions are recommendations only and do not enqueue or dispatch work. The SQLite task queue now persists retry deadlines transactionally under the exact live lease claim, emits an append-only retry_scheduled event, excludes not-yet-due tasks from claims, and blocks exhausted or manual-review failures. Queue recovery inspection reports scheduled_wait separately. A retry never executes immediately or bypasses lease-generation fencing. The queue accepts typed provider failures through a dedicated adapter: only an explicit HTTP 429 rejection marked safe-to-retry can schedule another attempt. The bounded worker loop now routes typed provider failures through that queue adapter and reports scheduled retries separately from blocked tasks; ambiguous outcomes remain blocked for operator reconciliation. The persisted retry deadline is never earlier than the provider's Retry-After hint; if that hint exceeds the configured retry cap, the task is blocked for operator review. Timeouts, 5xx responses, and all untyped/ambiguous provider failures are converted to unknown/manual-review and cannot enter automatic retry. The run store additionally enforces unique task/role/artifact-kind identity and append-only artifact rows with SQLite constraints and UPDATE/DELETE rejection triggers; identical replays remain idempotent while conflicting writes fail closed.

## Mandatory caller-side gates

The lifecycle controller is an execution primitive, not an authorization engine. Before calling it, a trusted caller must revalidate the exact staged file-content digest, rebuild the canonical Docker argv, verify the latest non-revoked human approval against the manifest fingerprint, and repeat rootless daemon identity plus immutable preloaded image preflight. A boolean supplied by a model is not an approval. No agent may call the lifecycle controller directly.

## Lifecycle

1. **PREPARE** — copy only `TaskSpec.allowed_paths` into a private temporary directory. Reject symlinks, hard links, special files, unlisted files, path traversal, and source mutation during copying.
2. **MANIFEST** — build canonical Docker argv and content fingerprint from staged files. Present the command, image digest, writable paths, and limits to the reviewer.
3. **APPROVE** — persist an append-only human decision bound to the exact manifest fingerprint. A rejection supersedes an earlier approval.
4. **HOST PREFLIGHT** — revalidate staged content, rebuild argv, and verify latest approval immediately before launch.
5. **DAEMON PREFLIGHT** — require the operator-pinned rootless Docker daemon and exact immutable image digest already present locally. Never pull images.
6. **CREATE** — convert the canonical `docker run` argv to `docker create`, omitting auto-remove so the controller retains the container ID.
7. **START / WAIT** — start the exact ID and wait only within the remaining approved wall-clock budget. No retries.
8. **TIMEOUT / FAILURE** — stop the container when it may still be running. A timeout is a failed run, never a successful partial result.
9. **LOGS** — collect logs only after wait has confirmed container exit, with a strict output ceiling.
10. **REMOVE** — force-remove the exact captured container ID in every post-create path. Failure to confirm removal raises a hard cleanup error and blocks acceptance.
11. **AUDIT** — verify the original file set, reject symlinks/hard links/special files and oversized files, and accept only approved writable file changes.
12. **CLEANUP** — remove the private staging directory on every success, failure, timeout, cancellation, and exception path.

## Runtime hardening

The invocation builder enforces network disabled, read-only root filesystem, dropped capabilities, no-new-privileges, non-root UID, CPU/memory/PID/file-size/file-descriptor limits, no image pulls, and individually approved writable file mounts. Host process launch uses argument arrays, `shell=False`, minimal environment, `stdin=DEVNULL`, closed descriptors, and a new process session. The Docker daemon remains in the trusted computing base; never mount its socket into the workload.

**Abrupt host-supervisor death is a separate, unresolved containment case.** A POSIX process session/process group supports explicit terminate/kill escalation while its supervisor is alive, but the kernel does not automatically kill that group when the parent process exits unexpectedly. The regression test `test_process_group_survives_unexpected_supervisor_parent_exit` records this behavior. Therefore the current POSIX adapter does not provide kill-on-parent-death semantics. Do not treat process groups, worker heartbeat leases, or the read-only orphan planner as a substitute for an OS-owned service/cgroup/job supervisor. A production host launcher must add and test an independently owned reaper/containment boundary before it can safely run untrusted or long-lived workloads. Docker containers also need a restart-time orphan cleanup workflow: current inventory/reconciliation is dry-run only and does not stop or remove candidates automatically. More importantly, the planner accepts only stale `exited`/`dead` containers and rejects `running`, `paused`, and `restarting` states as `container_not_stopped`; therefore a container that keeps running after its host supervisor dies is not currently surfaced as an orphan candidate. Recovery must correlate exact container/execution identity with an expired recovery lease and present a separately approved stop/remove action, while refusing ambiguous or still-owned executions.

## Remaining production gates

The CLI lifecycle adapter still requires integration testing against a real, operator-controlled rootless Docker daemon. Before enabling agent-triggered execution, add and verify the full approval/session/audit orchestration, daemon identity recheck immediately before create, a separately approved cleanup workflow built on the dry-run reconciliation plan, cancellation handling, and cleanup confirmation. Add OS-owned parent-death containment and restart-time process/container reconciliation; prove that abrupt supervisor termination cannot leave an executing workload untracked. Recovery journal data must be included in the future shared transactional persistence boundary before multi-runner deployment. CI does not launch Docker or execute model-generated code.

No automatic Git commit, push, pull request, merge, or deployment is permitted. Real Docker execution remains disabled by default until the operator explicitly enables it on a trusted host.

## Generation-bound Docker execution identity

The Docker command builder can optionally attach a typed execution identity containing the task ID, worker ID, task lease generation, and Worker Fleet registration generation. The identity factory first verifies the exact live `LeaseClaim` and `WorkerRegistration` against the shared SQLite database in one read transaction. The generated labels and sandbox fingerprint bind an invocation to those generations, so a reclaimed task or restarted worker produces a different identity. These labels are evidence for reconciliation, not authorization: a future trusted launcher must revalidate both fences immediately before container creation/start. The builder remains non-executing, and legacy invocations without an identity remain possible for compatibility; recovery must reject containers that lack all generation labels. No container cleanup or recovery action is implemented by this identity layer.

## Read-only Docker-to-queue ownership reconciliation

A separate read-only reconciliation layer now correlates only already-stopped Docker planner candidates with the authoritative `queued_tasks` row and `worker_presence` row from one SQLite read snapshot. It requires all four generation labels, exact task/execution ID agreement, existing task and worker rows, and container generations that do not exceed current database generations. A still-live exact task lease is rejected; an expired or superseded stopped attempt may be surfaced as a dry-run candidate with daemon ID, full container ID, creation age, task/worker IDs, both container generations, current generations, worker state/freshness evidence, and a stable plan fingerprint. Missing rows, malformed labels/timestamps, future generations, inconsistent owners, and active leases fail closed. This layer has no Docker mutation path and does not authorize cleanup.


## Durable audit for queue-correlated Docker plans

Queue-correlated dry-run plans can be persisted through a separate journal bridge. Candidate audit execution keys are derived from task ID, worker ID, task lease generation, and Worker Fleet registration generation, so separate attempts for the same task cannot collide. The append-only journal records the exact daemon/container identity, creation age, both observed generations, current database generations, worker-state/freshness evidence, reason, and stable plan fingerprint. Rejections are also recorded with deterministic synthetic audit identities. Journal reservation generations remain audit-only and are not task leases or Worker Fleet registrations; a terminal journal record means only that the evidence was persisted. No Docker action is invoked.


## Live-container recovery assessment (no actions)

A separate read-only assessment now classifies `created`, `running`, `paused`, and `restarting` app-owned containers against task and Worker Fleet generations. An exact, unexpired task lease plus the exact active/fresh worker registration is reported as currently owned. Expired, superseded, or stale fences are surfaced only as `approval_required` recommendations with exact daemon/container identity, both observed generations, current database generations, state, heartbeat evidence, and a stable fingerprint. Missing rows, malformed or future generations, inconsistent owners, and future timestamps fail closed. The plan always carries `requires_explicit_approval`, contains no actions, and never invokes Docker. This is not a stop/remove implementation or approval token.


## Exact-target Docker recovery approval ledger

A separate append-only approval ledger can record a human decision for one `stop_remove` scope. The scope digest binds the pinned daemon ID, full container ID, task ID, worker ID, both execution generations, live container state, and the complete dry-run plan fingerprint. Approval expires after a bounded interval (30–900 seconds); a later rejection supersedes an earlier approval, and any changed target or generation produces a different digest. The ledger only records and verifies decisions. It does not revalidate live queue ownership, issue a Docker command, or authorize a caller to skip the mandatory final revalidation immediately before a future mutation.


The approval ledger also supports a single-use consumption reservation. Consumption is atomic against the latest approval, rejects expired/rejected/already-consumed decisions, and is itself append-only. A later fresh human approval can be consumed independently. A crash after consumption intentionally burns that approval and requires a new decision. This remains a reservation primitive only; the future action path must still revalidate the daemon, exact container state/labels, task lease, and Worker Fleet registration immediately before any mutation.


## Final read-only Docker recovery preflight

Before a future separately approved recovery action, the preflight bridge re-reads the pinned daemon identity and inspects the exact full container ID. It verifies the immutable creation timestamp, current live state, application namespace/ownership labels, task/worker IDs, and both generation labels against the approved assessment. It then obtains a fresh task+Worker Fleet ownership snapshot from SQLite, rejecting missing rows, generation/state/freshness drift, a renewed same-generation lease, ambiguous ownership, and malformed timestamps. Only after these checks does it consume the exact single-use approval. The result is an immutable evidence record with no Docker actions.

This preflight does not create an atomic transaction across Docker Engine, the task queue, and the approval ledger. Queue ownership or container state can change immediately after the read. Therefore the result is not a reusable authorization token and cannot be treated as permission to mutate. Any future stop/remove path must perform a new final daemon/container/label/queue/worker/approval revalidation immediately before its Docker mutation, with the approval consumption bound to that exact attempt. No such mutation path is implemented here.


## Durable preflight attempt audit

The audited preflight wrapper appends both successful and rejected attempts to a separate SQLite journal. Each event binds the attempt ID to the exact recovery scope digest, pinned daemon, full container ID, task/worker identities, both execution generations, plan fingerprint, and outcome. Successful events also record the consumed approval ID and observed current generations/state; rejected events retain a bounded failure reason without consuming the approval when rejection occurs before consumption. Events are immutable. The low-level append operation is idempotent only when the same attempt ID has an identical evidence digest; the audited preflight wrapper rejects a previously recorded attempt ID before making another Docker probe or consuming another approval. If the journal cannot persist a successful preflight, the approval remains consumed and the caller must obtain a fresh human decision; no Docker action is attempted.


## Durable Docker create intent journal and recovery

The SQLite create-attempt journal persists a unique attempt ID, pinned daemon ID, task/worker identities, both lease generations, and the canonical invocation fingerprint before a caller attempts Docker create. The attempt ID is bound into the generated Docker invocation as a dedicated application label. A later read-only resolver may persist a single exact full container ID only when the inventory is complete and the observed daemon ID still matches the pinned daemon. Partial inventory, daemon substitution, or multiple candidates are recorded as ambiguous; an empty complete inventory is recorded as not found. Intent and resolution records are immutable and exact replays are idempotent.

The invocation builder now binds the attempt ID into the immutable Docker labels and sandbox fingerprint. When an attempt-bearing invocation is executed, `execute_docker_container()` requires a matching typed intent and journal, validates the task/worker lease generations and exact canonical invocation fingerprint against the invocation, and commits the intent before calling the backend's `create()`. A regression test proves that a create timeout leaves the durable intent and does not guess a container ID for cleanup. A separate `resolve_docker_create_attempt()` read-only recovery entry point now composes the pinned-daemon inventory adapter with the durable journal. It accepts a match only when exactly one full-ID container carries the attempt label, task/worker identities and both generation labels match the persisted intent, creation time is not earlier than intent, list and inspect agree, inventory is below the truncation ceiling, and the daemon ID is unchanged before and after inspection. Missing labels in a complete inventory are recorded as not found; multiple matches, daemon substitution, inventory truncation, inspect failures, or ownership/generation mismatches are persisted as ambiguous. This resolver can be called after a process restart using the durable attempt ID. `execute_docker_container()` can also invoke it immediately after an ambiguous create timeout when the caller supplies the pinned read-only probe and observation epoch; the raised recovery-required error carries the persisted evidence. This path never starts, stops, removes, retries, or cleans up the discovered container. The hook remains optional and is not yet wired by a production Worker Fleet supervisor call site. Issue #224 remains open pending full end-to-end failure-injection CI and a separate independent safety review.


## Worker Fleet execution-backend integration boundary (design gate)

The current Worker Fleet path is a provider-workflow runner: the registered worker claims a generation-bearing queue lease and calls `resume_claimed_task()`, which enters `execute_current_phase()`. It does not construct a staged sandbox, verify a sandbox-execution approval, create a Docker invocation, or call `execute_docker_container()`. The Docker lifecycle and prepared-command runner therefore remain separate primitives; their existence does not mean queued tasks execute in Docker.

A future integration must introduce an explicit trusted execution-backend boundary rather than adding a Docker call directly to the generic worker loop. The boundary must accept a typed, immutable execution request produced from a validated task phase and return a bounded execution result plus an immutable evidence record. It must not accept arbitrary model-authored argv, caller-supplied booleans for approval, or reconstructed lease identities.

Minimum launch contract, in order:

1. Resolve an explicit task phase/role that is eligible for sandbox execution; provider-only phases must remain on the existing provider path.
2. Stage only the exact approved workspace files into a private workspace and bind the staged content digests to the manifest.
3. Rebuild the canonical Docker invocation from the validated plan; verify the latest non-revoked sandbox-execution approval against the exact manifest/runtime fingerprint.
4. Require the original live generation-bearing `LeaseClaim` and current `WorkerRegistration`; verify both from one authoritative snapshot immediately before launch. Never reconstruct either from task/worker IDs or Docker labels.
5. Persist the unique create intent, pinned daemon identity, attempt ID, both generations, and canonical invocation fingerprint before `create()`. The attempt label is discovery evidence only, not authorization.
6. Recheck daemon identity and ownership fences at the launch boundary. If the boundary cannot prove the required snapshot/fencing semantics, fail closed before Docker mutation.
7. On ambiguous create timeout, invoke only the read-only attempt resolver. Preserve ambiguous/not-found evidence and block the task for operator reconciliation; do not retry create or start/stop/remove a candidate.
8. Persist the execution result only while the same queue claim and worker registration remain live. A stale generation must not publish artifacts or complete the task.
9. Audit the staged workspace after exit and clean up only the private host staging directory. Container cleanup remains a separate, explicitly approved recovery workflow until a race-safe Docker mutation boundary exists.

The existing queue and run store share a SQLite database for fenced run persistence, but the Docker attempt journal, approval ledger, Worker Fleet registration, and Docker daemon do not currently participate in one atomic transaction. A production backend must not describe a sequence of independent reads as an atomic cross-system fence. It must define and test the narrow launch-time race boundary, crash semantics, and restart reconciliation before enabling execution. Required tests include stale lease before launch, worker-registration replacement, approval revocation, daemon substitution, crash after create before start, timeout after daemon-side create, supervisor death while container is running, and stale-claim rejection before result persistence.

Until these conditions are implemented and independently reviewed, the Worker Fleet dispatcher must not invoke the Docker lifecycle. Docker execution remains opt-in and disabled in the production worker path.


## Docker launch fencing protocol (design proposal)

This section defines a conservative protocol for a future Worker Fleet adapter. It is a design contract, not an authorization to enable Docker execution. The existing combined `execute_docker_container()` helper is not a suitable launch coordinator: it performs create, start, wait, log collection, and exception cleanup in one call.

### Required state machine

The coordinator must persist and expose these states as monotonic, auditable transitions:

- `PREPARED`: immutable request, exact staged-manifest digest, approval reference/revision, original `LeaseClaim`, original `WorkerRegistration`, pinned daemon identity, and invocation fingerprint have been validated.
- `CREATE_INTENT_COMMITTED`: unique attempt ID and immutable intent are durable before the daemon request.
- `CREATE_OUTCOME_UNKNOWN`: create timed out or the caller lost its response. No retry or lifecycle mutation is permitted. Resolve only through the read-only attempt journal/inventory protocol.
- `CREATED_UNSTARTED`: exactly one canonical container ID is bound to the attempt, and daemon/list/inspect evidence is complete and consistent. This state is not permission to start.
- `START_INTENT_COMMITTED`: a unique start request and the exact authorization evidence are durably recorded before issuing the Docker start request. This is not proof that Docker accepted the request.
- `START_OUTCOME_UNKNOWN`: the start request timed out or the caller lost its response. Do not retry start and do not infer that the container is running; inspect read-only and reconcile the outcome.
- `START_ACCEPTED`: enter only when the daemon response and subsequent read-only inspection provide consistent evidence that this exact container entered the running state under the pinned daemon identity.
- `EXITED`, `RESULT_COMMITTED`: each transition records bounded evidence and is fenced against the same task claim and worker registration.
- `RECONCILIATION_REQUIRED`: any ambiguity, stale generation, process death, daemon substitution, or evidence mismatch. This state is terminal for automatic progress; operator reconciliation is required.

No transition may move backward. Replays must be idempotent and reject a different payload for an existing attempt ID.

### Allowed transition edges

The coordinator must enforce an explicit transition table rather than accepting arbitrary state updates:

- `PREPARED -> CREATE_INTENT_COMMITTED`.
- `CREATE_INTENT_COMMITTED -> CREATED_UNSTARTED` only with a validated successful create response and matching daemon/container evidence; otherwise `CREATE_OUTCOME_UNKNOWN` or `RECONCILIATION_REQUIRED`.
- `CREATE_OUTCOME_UNKNOWN -> CREATED_UNSTARTED` only when read-only reconciliation proves exactly one matching container; unresolved or conflicting evidence goes to `RECONCILIATION_REQUIRED`.
- `CREATED_UNSTARTED -> START_INTENT_COMMITTED` only after a fresh start authorization check and durable start intent.
- `START_INTENT_COMMITTED -> START_ACCEPTED` only with confirmed daemon response plus consistent inspection; a lost response goes to `START_OUTCOME_UNKNOWN`.
- `START_OUTCOME_UNKNOWN -> RECONCILIATION_REQUIRED` by default. A separate, reviewed reconciliation operation may record a proven running or non-running observation, but it must not issue another start request.
- `START_ACCEPTED -> EXITED -> RESULT_COMMITTED` only with bounded wait/exit evidence and current ownership checks before result publication.
- Any state may transition to `RECONCILIATION_REQUIRED` on stale ownership, approval revocation, daemon identity change, evidence mismatch, or an unrecoverable process boundary.

No transition from `CREATE_OUTCOME_UNKNOWN`, `START_OUTCOME_UNKNOWN`, or `RECONCILIATION_REQUIRED` may automatically invoke create, start, stop, or remove. A later operator-approved recovery is a distinct workflow with its own authorization and audit record.


### Create-only boundary

The create-only adapter must be a narrow operation that:
1. Accepts only a validated immutable launch request and the durable create intent.
2. Calls Docker create once with the canonical invocation and attempt label.
3. Returns only a validated full container ID plus daemon evidence.
4. Never calls start, wait, logs, stop, remove, retry, or cleanup.
5. On timeout or process death, leaves the attempt unresolved for read-only reconciliation.

The existing `execute_docker_container()` must not be used for this transition because its control flow automatically advances to start and its `finally` block may stop/remove a known container.

### Start authorization boundary

A separate start operation must require:
- The exact original claim and registration tokens, not reconstructed IDs.
- A live task lease and matching worker-registration generation.
- The latest approval record, with no revocation and exact manifest/runtime fingerprint match.
- A complete, consistent read-only inspection that binds the exact container ID to the durable attempt and pinned daemon.
- A durable start-authorization record tied to the above evidence.

A check followed by an unprotected Docker call still has a time-of-check/time-of-use race. The implementation must explicitly define how a concurrent lease expiry, claim replacement, worker registration replacement, or approval revocation is serialized against daemon acceptance. SQLite snapshot reads alone do not provide this guarantee. Holding a SQLite write transaction over Docker I/O is not presumed safe: it can block heartbeats and queue progress and requires measured deadlines, crash recovery, lock-contention tests, and a proven expiry policy. If a serialization/fencing mechanism cannot be demonstrated, the start operation must fail closed and remain disabled.

### Failure and crash rules

- Crash before create: retain the intent; no container is assumed to exist.
- Create accepted but response lost: mark outcome unknown; read-only resolver only.
- Create confirmed, process dies before start: retain the unstarted container as evidence; never auto-start or auto-remove it.
- Start request accepted but response lost, or process dies during start: mark start outcome unknown; never blindly retry start. Use read-only inspection to distinguish running, not-running, and ambiguous states; require operator reconciliation when evidence is incomplete.
- Ownership or approval changes before start: reject start and require reconciliation.
- Worker dies while running: do not infer that the container is safe to stop/remove; use a separately reviewed recovery procedure.
- Stale worker attempts to publish output: reject artifact/result persistence and task completion using the original generation-bearing tokens.
- Any partial inventory, daemon mismatch, multiple candidates, inspect/list disagreement, or expired ownership: preserve evidence and require operator action.

### Required deterministic tests before implementation approval

1. Replace the worker registration after preparation but immediately before create.
2. Expire/replace the lease while create is blocked at a controllable backend barrier.
3. Accept create at the fake daemon and then simulate caller timeout and process death.
4. Kill the coordinator after confirmed create and before start; assert no start/stop/remove call occurs during recovery.
5. Revoke or supersede approval between preparation and start.
6. Replace the worker registration or lease immediately before start.
7. Substitute the daemon between create resolution and start.
8. Race lease expiry and heartbeat renewal against the proposed serialization mechanism; assert bounded lock waits and no heartbeat starvation.
9. Kill the supervisor while the container is running; assert no implicit cleanup or result publication.
10. Attempt stale-generation artifact publication and task completion; assert both are rejected.
11. Replay every transition and assert exact idempotency; altered replay payloads must fail.
12. Exercise partial inventory, multiple candidates, list/inspect disagreement, and daemon identity changes.

### Acceptance gate

This proposal does not claim that a safe cross-system fence already exists. Before production enablement, implementation must provide a reviewed serialization argument for the exact Docker acceptance boundary, deterministic failure-injection tests, read-only restart reconciliation, separate explicit cleanup authorization, real-daemon integration evidence, and an independent safety review. Until all gates pass, Worker Fleet remains provider-only and Docker execution remains disabled.


### Repository implementation audit: current approval and ownership primitives

The current code confirms that the above protocol is not yet implemented as a cross-system launch fence:

- `SQLiteApprovalLedger.record_decision()` appends an immutable approval event. A later negative decision supersedes an earlier positive decision because `latest()` selects the highest `approval_id`; this is the current revocation mechanism.
- `require_approved()` performs a read of the latest event and returns the record. It does not reserve that approval revision, hold a transaction through a Docker request, or prevent a later negative decision from being committed before daemon acceptance.
- `SQLiteTaskQueue.assert_fenced_claim()` opens a read transaction, checks the exact lease and worker generations, then commits before returning. It is a point-in-time assertion, not a held lock.
- `SQLiteTaskQueue.renew_claim()`, `finish_claim()`, and `SQLiteWorkerFleet.register()/heartbeat()/stop()` use SQLite write transactions to serialize their own database updates. Those transactions end before any external Docker API request in the current architecture.
- The combined Docker lifecycle still invokes create and start consecutively and can stop/remove in its cleanup path; it does not accept a start authorization token tied to an approval revision and queue/worker generations.

Therefore, the current building blocks provide durable evidence and transactional fencing for individual SQLite updates, but not a linearizable authorization decision at Docker daemon acceptance.

### Recovery journal limitation: immutable first resolution

The current `SQLiteDockerCreateAttemptJournal` stores at most one immutable resolution row per create attempt. Exact replay of the same evidence is idempotent, while any changed evidence for that attempt is rejected. This is conservative against silently rewriting history, but it also means a first observation recorded as `ambiguous` (for example, because inventory was incomplete or the daemon was temporarily unavailable) cannot later be upgraded in place when a subsequent read-only inventory becomes complete. The same limitation applies to a first `not_found` observation if later evidence changes.

A supplemental append-only observation journal has now been implemented in a separate SQLite database. It preserves the original one-shot resolution and appends independently identified observations with timestamps, daemon identity, inventory completeness, candidate set, source classification, bounded reason, and evidence digest. It does not yet bridge resolver output automatically or provide cross-database atomicity; those remain explicit integration blockers.

### Recovery resolver limitation: a match does not prove an unstarted container

The resolver now explicitly requires the uniquely matched candidate to be in Docker's `created` state before it records a `matched` resolution. Running, exited, paused, restarting, and other non-`created` states are recorded as ambiguous; deterministic tests cover the non-created-state rejection. This closes the earlier implementation gap in which a matching attempt label alone could be mistaken for an unstarted container.

Even with this guard, `matched` is only evidence that one exact container was observed in the initial `created` state during that read-only inspection. It is not a reusable authorization token and does not prove that the state or ownership remains unchanged later. Any future start operation must independently re-inspect the exact container and revalidate the original claim, worker registration, latest approval revision, and pinned daemon immediately before the start boundary. It must remain disabled until a reviewed serialization mechanism closes the race against daemon acceptance.

The journal intentionally permits only one immutable resolution per create attempt. Therefore an initial `ambiguous` or `not_found` observation cannot be overwritten by a later observation. A supplemental append-only observation history and restart/replay tests now exist in a separate SQLite database. They preserve later observations without rewriting the first resolution. Because the two databases do not share a transaction, a crash can leave one journal updated while the other is not; neither journal may be treated as proof that the other write occurred. Both SQLite journal constructors now run `PRAGMA integrity_check` before schema initialization or accepting new records; any result other than the single `ok` row fails closed. They also use the same bounded retry policy for transient SQLite `busy`/`locked` responses while enabling WAL mode, and verify that the persisted immutable UPDATE/DELETE trigger definitions still contain the required table/event and abort behavior; reusing an expected trigger name with a no-op body is rejected. Startup tests cover malformed non-SQLite files and replaced no-op immutability triggers for both journals. Recovery must still reopen and integrity-check both journals, correlate every observation with its immutable base intent, flag observations with missing intents or timestamps predating intent, and report base resolutions with no corresponding observation as an audit gap rather than silently synthesizing evidence. Replaying a known observation must use the exact same observation ID and payload; a conflicting replay fails closed. This audit is diagnostic only and must not authorize Docker lifecycle actions. Until a separately reviewed bridge protocol with deterministic crash/concurrency tests is implemented, attempts remain blocked from automatic Docker progress and require a separately reviewed operator workflow.

Append-only approval history, generation-bearing claim objects, and a single-snapshot read are necessary evidence, not sufficient serialization. A future implementation must either introduce a proven launch gate that serializes revocation, lease/registration replacement, and daemon acceptance, or keep the production start operation disabled. Do not treat a new journal state named `START_AUTHORIZED` as proof that the daemon accepted the request under that authorization.


### Supplemental append-only create-recovery observations

A separate SQLite observation journal now provides an append-only history alongside the original one-shot create-attempt resolution. Each observation has its own caller-supplied unique observation ID, attempt ID, timestamp, daemon identity, inventory-completeness flag, bounded candidate set, source classification, reason, and canonical SHA-256 evidence digest. Rows reject UPDATE and DELETE; exact replay of the same observation ID and evidence is idempotent, while reuse of an ID with changed evidence fails closed.

This supplemental journal can preserve an initial `ambiguous` or `not_found` observation and append a later independent observation without rewriting the original resolution. A later `matched` observation still means only that the recorded read-only evidence met the journal's conservative completeness/daemon/candidate rules. It is not proof of a currently unstarted container, approval, lease ownership, or permission to start. Callers must continue to apply the resolver's `created`-state check and all separate launch authorization gates.

The new journal is deliberately not wired into the production resolver, Worker Fleet, Docker lifecycle, or any mutation path. Its current tests use temporary SQLite files and synthetic evidence only. Before integration, add an audited bridge that persists each resolver observation, define recovery behavior for crashes between the base journal and supplemental journal writes, and verify ordering/replay under concurrent writers. The two journals are separate SQLite databases and do not provide a cross-database atomic transaction.


### Cross-journal bridge failure matrix (not implemented)

The base create-attempt journal and supplemental observation journal are independent SQLite databases. There is currently no production bridge, shared transaction, durable outbox, or automatic repair worker. The diagnostic comparator detects some structural gaps, but it does not establish that a base resolution and a supplemental observation describe the same resolver event.

Any future bridge must define a stable event identity and a replayable evidence mapping before it is wired into recovery. It must not rely on an in-memory callback completing both commits, nor infer that one database write implies the other. At minimum, deterministic failure-injection tests must cover:

- Base resolution commits, then the process exits before the supplemental observation commits. The comparator must report the missing-observation audit gap; restart reconciliation must be able to append the exact corresponding observation without changing the immutable base resolution.
- Supplemental observation commits, then the process exits before any base-resolution update. The observation remains historical evidence; restart logic must not silently convert it into authorization or overwrite a conflicting immutable resolution.
- Either database is busy, locked, unavailable, corrupt, or rejects a commit. The bridge must preserve the first committed record, fail closed, and make retries deterministic.
- Two bridge workers replay the same event concurrently. Exact replay must converge to one immutable observation; conflicting event payloads for the same stable identity must be rejected.
- A later observation differs from the original base resolution. The audit must retain both histories and report the semantic discrepancy without rewriting either record.

The current comparator reports missing observations, orphan observations, invalid payloads, and pre-intent timestamps. It does not yet compare the semantic fields of a base resolution with a particular supplemental observation, and it cannot identify which observation is the one corresponding to the one-shot resolution. A design-only stable event/outbox contract is now documented in `docs/docker-recovery-outbox-protocol.md` and `docs/docker-create-attempt-outbox-migration-plan.md`: protocol v1 uses immutable paired journal identities, a deterministic namespaced event ID, reciprocal topology validation, and versioned supplemental evidence digests. This is not implemented in the runtime, schema, resolver, or comparator, and it does not change current audit findings. Until the migration, bridge, semantic comparator, and deterministic failure/concurrency tests are implemented and pass, the two journals remain diagnostic evidence stores only; neither their independent commits nor a clean structural audit prove an atomic recovery event.

### Read-only cross-journal diagnostic audit

A diagnostic-only comparator now reads the base create-attempt journal and supplemental observation journal independently. It reports invalid base intents/resolutions, orphan observations, observations predating their intent, and corrupt observation payloads/digests. A base resolution without a supplemental observation is reported as an audit gap only, because it may predate the supplemental journal's introduction. The comparator requires exclusive use of both caller-owned connections for the full duration of the audit and requires them to be idle before starting; it rejects pre-existing transactions without rolling them back. The idle preflight is not a cross-thread lock, so callers must prevent concurrent use of either connection while the audit temporarily changes connection-wide `query_only` settings and opens read transactions. Each journal now owns its read-only snapshot lifecycle through a public `audit_snapshot()` context manager: it rejects a pre-existing transaction, captures and enables `PRAGMA query_only`, begins its own read transaction, rolls back only that transaction, and restores the caller's prior setting even when the audit body fails. The comparator enters both contexts through `contextlib.ExitStack`, so failure while opening the second snapshot still closes the first, and cleanup is attempted for both contexts. Each journal owns its connection-level transaction and `query_only` lifecycle; the auditor uses only the public `audit_snapshot()` context and public read methods, without accessing journal `_db` fields. If rollback itself fails, restoration of `query_only` is still attempted, but the connection may remain in a transaction; callers must treat that connection as unusable and close/discard it rather than reuse it. Tests verify the setting restoration and transaction cleanup after successful reads and injected query failure; row contents are compared before and after the audit. It does not repair, rewrite, delete, synthesize, or authorize anything. The two independent SQLite read transactions do not form one atomic cross-database snapshot; results are diagnostic evidence, not a consistent distributed transaction view. The comparator obtains intent/resolution keys and validated observation entries through public journal read methods; persisted observation-row decoding remains encapsulated by the observation journal. Both connection-level transaction and `query_only` lifecycles are owned by the journals' public `audit_snapshot()` context managers; the comparator does not access internal SQLite connections. The comparator is not wired into production recovery or Worker Fleet. Its diagnostic test suite now also injects invalid persisted base intent and resolution records and verifies that they are reported as `corrupt_intent` / `corrupt_resolution` without modifying either journal; the tests also verify both read transactions are closed.

### Docker CLI versus pinned Engine API daemon identity (integration blocker)

A shared endpoint value is now implemented in `orchestrator/docker_endpoint.py` as immutable `DockerDaemonEndpoint`. It accepts only absolute, normalized POSIX paths, rejects dot segments and existing symlink aliases, and derives the exact `DOCKER_HOST=unix:///...` value. It deliberately does not require the daemon to be running when configuration is created.

`DockerEngineAPIProbe` accepts this endpoint object (and exposes it as `.endpoint`). `PosixSubprocessLauncher` can receive the same object and then sets `DOCKER_HOST` itself; a conflicting caller-supplied value is rejected. Generic subprocess uses may still omit a Docker endpoint, but `DockerCliBackend` now fails closed unless its launcher has a validated endpoint and the supplied read-only probe exposes an equal endpoint. This moves the missing-endpoint and CLI/probe-path-mismatch checks to backend construction, before any CLI process can be launched.

Unit tests cover canonical path validation, symlink-alias rejection, exact DOCKER_HOST derivation, conflicting environment rejection, endpoint retention by the Engine API probe, missing CLI endpoint rejection, and CLI/probe endpoint mismatch. These are mocked/unit-level checks; no live daemon was contacted.

This establishes configuration-level socket-path agreement, not a proof of daemon identity at the daemon's mutation-acceptance boundary. The socket pathname can potentially be replaced after preflight, and a CLI subprocess connecting later does not expose a cryptographic or linearizable proof that the daemon accepting the mutation is still the daemon observed by the probe. Path canonicalization also does not pin the socket inode or daemon process lifetime. A successful preflight remains insufficient to authorize create/start by itself.

Before any create-only or start-only runtime is considered, the remaining work is to close this time-of-check/time-of-use gap. The preferred design is a mutation adapter using the same trusted Engine API transport and pinned connection identity as inspection, or another mechanism that proves the daemon identity at request acceptance. Tests must inject daemon/socket substitution between preflight and mutation acceptance and prove that no mutation is issued when the binding cannot be maintained. Until this is independently implemented and reviewed, Docker lifecycle execution remains disconnected from Worker Fleet and production start remains disabled.


### Unix-socket replacement race: required transport boundary

The endpoint object currently validates a pathname, not a live socket identity. In particular, `os.path.realpath()` does not pin an inode, prove that the path currently names a Unix socket, or prevent replacement after validation. A later `connect(path)` resolves the pathname again. A pre-connect `lstat()` check can reject an absent path, symlink, or non-socket at that instant, but it cannot close the race between the check and `connect()`; checking the pathname again after connect is useful diagnostics, not proof of which listener accepted the connection.

Do not treat device/inode snapshots, repeated `lstat()`, or a matching `DOCKER_HOST` string as a daemon-acceptance fence. They may be defense-in-depth checks, but they are not a linearizable binding between the earlier read-only probe and a later CLI mutation. Likewise, checking daemon ID in a separate Engine API request does not prove that a different CLI process later reached the same daemon.

The safer architectural direction is to remove the separate CLI transport from the privileged mutation boundary: implement create-only and start-only operations through one trusted Engine API transport abstraction, with endpoint configuration, request construction, daemon identity verification, and mutation submission owned by that adapter. If the transport uses a persistent connection, its lifecycle and reconnect behavior must be explicit; reconnecting must re-establish and re-verify the pinned daemon before any mutation. If the Docker API cannot provide a sufficiently strong daemon-acceptance fence for the threat model, keep mutations disabled rather than claiming the race is solved.

Required deterministic tests before reconsidering the gate:

- Socket path absent, replaced by a regular file, replaced by a symlink, or replaced by a different socket between validation and connect: reject or prove the connected peer identity; never fall back to another endpoint.
- A transport disconnects after daemon verification and reconnects to a substituted daemon: the mutation must be blocked until identity is re-established.
- A daemon identity changes between read-only preflight and mutation submission: no create/start request is sent to the new daemon.
- A mocked mutation transport records every request; all failure injections must assert that the mutation request count remains zero.
- The CLI path, if retained for non-privileged diagnostics, cannot be used as a fallback for create/start when the trusted Engine API transport is unavailable.

This section records a design constraint, not an implemented mitigation. No socket inode pinning, live daemon validation, mutation transport, or Docker operation is introduced by this documentation change. Worker Fleet integration and production Docker start remain blocked.


### Worker Fleet integration audit: current call graph

A branch-level source audit checked `orchestrator/worker.py`, `orchestrator/worker_dispatcher.py`, `orchestrator/controller.py`, and `orchestrator/engine.py`. None references `execute_docker_container`, `DockerCliBackend`, `build_docker_invocation`, `execute_prepared_docker_command`, or the Docker endpoint. The Docker lifecycle remains isolated from the current Worker Fleet claim/execute path; the existence of fenced task identity and Docker sandbox helpers does not mean a worker invokes them.

The lifecycle implementation itself still exposes one integrated `execute_docker_container()` flow that creates, starts, waits, collects logs, and performs cleanup. The CLI backend has separate low-level `create()` and `start()` methods, but that does not create independent durable authorization boundaries at the public lifecycle layer. The separate `docker_execution.py` wrapper supervises a prepared process command and does not provide the durable create-attempt recovery contract.

This audit is a source-level call-graph check, not runtime proof. Before Worker Fleet integration, add an explicit worker-owned execution interface with durable claim/registration fencing, approval and manifest binding, create-only persistence, read-only reconciliation, and a separately authorized start transition. Until then, do not infer Docker execution capability from the existing worker or sandbox modules, and keep Docker production mutations disabled.


### Worker-owned execution interface: integration contract

The existing worker runtime already provides several prerequisites: `run_registered_worker_loop()` requires queue, run store, approval ledger, and Worker Fleet to share one durable file-backed SQLite database; task claims carry a lease generation; `queue.assert_fenced_claim()` checks the exact task claim and worker-registration generation in one SQLite snapshot; task lease renewal and Worker Fleet process heartbeats are separate mechanisms. The approval ledger exposes the latest decision for a task/stage/scope digest.

These primitives are not yet a Docker execution contract. The worker's current task path proceeds through provider/model execution, and the worker/controller/engine call graph does not invoke Docker lifecycle code. A worker presence heartbeat is not a task lease, and neither heartbeat alone authorizes a Docker mutation. The approval lookup is a separate read and is not atomic with daemon acceptance; do not hold a SQLite write transaction open across Docker network I/O in an attempt to simulate that guarantee.

A future worker-owned interface should be injected explicitly into the registered worker runtime and should be absent/disabled by default. It must not be a generic callback with ambient Docker access. Its phases should be independently callable and auditable:

1. **Prepare** — validate the exact task payload, sandbox manifest, immutable image digest, execution identity, pinned daemon trust anchor, and stage-specific human approval. No Docker mutation.
2. **Authorize create** — revalidate the exact `LeaseClaim` and `WorkerRegistration` generations, current approval scope digest, manifest/runtime fingerprint, and daemon transport binding. Persist a create intent and unique attempt ID before making a single create request.
3. **Create-only** — issue only the create request through the trusted transport. Persist the full returned container ID and daemon evidence. Never start, wait, collect logs, stop, remove, retry, or perform cleanup in this phase.
4. **Reconcile** — after timeout/restart, use bounded complete read-only inventory and exact attempt/daemon/ownership evidence. Ambiguous, incomplete, duplicate, changed-generation, or changed-daemon evidence remains blocked. Reconciliation never starts or deletes a container.
5. **Authorize start** — require a fresh exact-claim and registration check, latest non-revoked start approval, matching immutable manifest/runtime fingerprint, durable create result, and complete inspection of the exact full container ID on the pinned daemon. Persist a distinct start authorization before mutation.
6. **Start-only** — issue only start for that exact ID through the same trusted transport binding. Persist the outcome. A timeout is `START_OUTCOME_UNKNOWN`, not permission to retry.

The lease and registration checks are snapshots, not linearizable locks held through daemon acceptance. The interface must therefore define a short-lived, durable authorization token with exact generation, approval, manifest, attempt, and daemon binding; it must define what happens if a lease is superseded after authorization but before the daemon accepts the request. If that race cannot be fenced at the transport/daemon boundary, the adapter must refuse mutation. A local database recheck immediately before a network call narrows but does not eliminate the race.

Required tests include: worker runtime without an executor remains provider-only; executor injection is explicit; stale task lease blocks create and start; superseded worker registration blocks create and start; revoked or changed-scope approval blocks start; manifest/runtime digest mismatch blocks both; crash after intent and after daemon create are resumable only through read-only reconciliation; crash after start request remains unknown; duplicate concurrent authorization cannot issue duplicate mutations; database busy/corrupt and transport reconnect fail closed; every blocked path asserts zero mutation requests. Add integration tests for concurrent worker generation replacement and task lease reclamation while create/start authorization is in flight.

No worker executor, durable authorization token, create-only/start-only transport, or Docker mutation path is implemented by this section. It is an integration contract for a later independently tested change. Worker Fleet Docker execution remains disabled.


### Create-only prototype gate: successful outcome is not journaled yet

A targeted source inspection of `SQLiteDockerCreateAttemptJournal` found that its current durable schema contains immutable create intents and immutable read-only discovery resolutions (`matched`, `not_found`, `ambiguous`). It has no durable successful-create outcome record for a direct, non-timeout response from Docker create. The existing lifecycle records the intent before create, but on a successful create it proceeds into start/wait/logs/cleanup; it does not persist the returned full container ID as a distinct create-only outcome.

Therefore the existing journal and `execute_docker_container()` must not be presented as a completed create-only primitive. A safe prototype requires a separately versioned schema extension or new append-only event ledger that records a validated successful create result (attempt ID, full container ID, pinned daemon identity/evidence, invocation fingerprint, and observation time), validates immutable replay, and rejects conflict between direct create result and later read-only reconciliation. The record must not itself authorize start.

Before implementing even a fake-backend-only create-only controller, add migration/compatibility tests for the new event schema, append-only trigger and readback validation, idempotent exact replay, conflicting replay, crash immediately after daemon success but before outcome commit, and timeout reconciliation followed by a late direct response. The late-response conflict must become blocked/ambiguous rather than overwrite existing evidence. The controller's backend protocol must expose only `create`; tests must assert that start/wait/logs/stop/remove are not reachable from this interface. A fake backend proves controller call boundaries only; it does not prove daemon fencing or authorize a real Docker transport.

Until these persistence and race semantics are implemented and reviewed, do not add a nominal create-only function that merely wraps `backend.create()` and returns an ID. That would create an apparent safety boundary without durable outcome semantics. No runtime code or SQLite schema was changed by this audit.


### Proposed create-outcome event ledger: schema and transition invariants

The next implementation should extend the existing create-attempt journal in place only through an explicit, versioned migration. Do not silently add tables to the current exact-schema validator: it intentionally rejects unknown schema objects, and an older database must not be mistaken for a fully upgraded one. The migration must preserve all existing intent and resolution rows and validate the complete post-migration schema before it becomes writable.

Proposed append-only event record (names are design-level, not implemented):

- `event_id`: stable 32-character lowercase hex idempotency key, unique globally.
- `attempt_id`: foreign key to the immutable create intent.
- `event_type`: closed enum such as `create_response_received`, `create_response_invalid`, `create_response_unknown`, `reconciliation_observed`.
- `payload_json`: canonical, bounded JSON containing only event-specific evidence; no credentials, environment values, or arbitrary CLI output.
- `payload_sha256`: digest of the canonical payload and event type.
- `observed_at`: non-negative SQLite integer timestamp.
- `schema_version`: explicit event payload version.

The event table needs immutable update/delete triggers, exact column/constraint/foreign-key validation, bounded payload sizes, strict canonical serialization, and readback verification. Exact replay of the same event ID and digest is a no-op; reuse of an event ID with a different digest is a hard conflict. A second distinct create-response event for the same attempt must be retained as evidence and force the derived attempt state to `RECONCILIATION_REQUIRED`; it must never overwrite or silently prefer one response.

A `create_response_received` event may be recorded only after validating a canonical full 64-character container ID and the request's exact attempt, daemon, and invocation fingerprint. It is evidence that the client received a response, not proof that the daemon still hosts that container or that it is safe to start. A `create_response_invalid` event preserves malformed-response evidence without storing unsafe command material. If the daemon may have accepted create but the client cannot establish the outcome, record `create_response_unknown` and reconcile read-only. Reconciliation evidence must include completeness, daemon identity, bounded candidate full IDs, exact labels/state/creation metadata and inspection outcome; an incomplete or conflicting observation remains blocked.

Derived state is a deterministic projection over immutable intent, event history, and validated reconciliation evidence:

| Evidence | Derived state | Permitted action |
| --- | --- | --- |
| Intent only | `CREATE_REQUEST_PENDING` | No automatic retry; read-only reconcile if request may have been sent |
| One valid create response, no conflict | `CREATED_UNVERIFIED` | Read-only exact inspect only |
| One complete exact inspect matching daemon, attempt, labels, fingerprint and `created` state | `CREATED_UNSTARTED` | May proceed to a separate start-authorization gate; not itself authorization |
| Timeout/unknown outcome, incomplete inventory, daemon mismatch, duplicate candidates, conflicting response, or malformed evidence | `RECONCILIATION_REQUIRED` | Read-only investigation only |
| No candidate in one complete inventory | `CREATE_NOT_FOUND_OBSERVED` | No retry without a new attempt and fresh authorization |

A process crash after daemon acceptance but before event commit leaves only the durable intent; recovery must discover the exact attempt read-only. If a delayed response arrives after reconciliation has already recorded a different observation, append both observations and derive a blocked state. Never rewrite a prior immutable resolution or event to make the history look consistent. If SQLite is busy, corrupt, unavailable, or schema migration is incomplete, no Docker mutation is allowed.

The event projection must be tested against permutations and crash points, not only happy-path calls: duplicate exact event; event ID collision; two distinct valid IDs for one attempt; response after `not_found`; response after `matched`; daemon swap; incomplete inventory; process exit after daemon success and before commit; process exit after event commit; and replay after restart. Each test must assert deterministic state and zero start/stop/remove calls. The event ledger is evidence storage only and cannot solve the daemon-acceptance lease race described above.


### Supplemental journal boundary: cross-database correlation is diagnostic only

A follow-up audit of `SQLiteDockerCreateAttemptJournal`, `SQLiteDockerCreateObservationJournal`, and `audit_docker_recovery_journals()` confirms that the supplemental observation journal is a separate SQLite database with its own connection, schema, WAL, and transaction. Its append operation checks that the base intent exists, but that check and the observation insert are not one atomic transaction. The audit opens independent read snapshots and deliberately emits `cross_database_snapshot_inconclusive`; it cannot establish a single point-in-time view across both files. A matching `attempt_id` is not a stable event correlation, and the base resolution has no observation/event reference.

Consequences:

- The supplemental observation journal is useful for immutable diagnostic history, but it is not the create-outcome ledger and cannot be treated as an atomic extension of the base journal.
- An observation can be committed while a related base-journal write is absent, delayed, or independently changed. Conversely, a base resolution can exist without a correlated observation.
- An auditor may report orphan records, corrupt evidence, timestamps before intent, and missing semantic correlation. Even a clean audit must retain the cross-database-inconclusive finding; it must not return a green consistency verdict.
- Independent read transactions do not create a cross-database snapshot, and a caller's exclusive use of two connection objects does not prevent another process from writing either file.

The create-outcome implementation must therefore use one authoritative SQLite database and one transaction boundary for intent, create-response events, and reconciliation events. The preferred path is a versioned migration of the existing base journal: preserve its current intent and resolution rows, add a versioned append-only event table with a foreign key to the intent table, install immutable triggers, validate the exact complete schema, and commit the migration atomically. Do not attach the supplemental database and do not rely on best-effort dual writes or a post-hoc cross-database audit as a substitute for atomicity.

Before the migration is accepted, tests must cover: migration from every supported historical base-journal schema; rollback when any DDL, copy, validation, or trigger creation step fails; preservation of all existing rows; exact schema/fingerprint validation after migration; foreign-key enforcement; event append and projection in one transaction; crash/rollback before commit; restart/readback after commit; and rejection of the old schema in writable mode until migration succeeds. If the supplemental journal remains for diagnostics, its records must be explicitly classified as non-authoritative and must never override the authoritative event stream.

This section narrows the earlier event-ledger proposal: its event table belongs in the existing authoritative create-attempt database, not in the separate supplemental observations database. No migration, event table, or runtime behavior is implemented by this documentation change.


### Historical base-journal inventory: migration must be explicit

The repository's historical-fixture builder currently describes two primary-journal snapshots:

- `primary_p0`: the two base tables and resolution immutability triggers exist, but the two intent immutability triggers are absent.
- `primary_p1`: the same two tables plus all four intent/resolution immutability triggers expected by the current journal validator.
- Both fixtures contain a representative immutable intent and resolution row and have fixture-only SHA-256 fingerprints. Those fingerprints detect test-fixture drift; they are not production migration allowlists and do not establish that either schema was deployed.

The current `SQLiteDockerCreateAttemptJournal` constructor has no explicit schema-version metadata or migration path. It creates a fresh schema when empty and otherwise requires the exact current object set. Consequently, it cannot safely distinguish a known historical P0/P1 database from a partially initialized, corrupted, or unknown database that happens to contain some familiar object names. It must not be changed to auto-upgrade merely because a subset of expected objects is present.

Before coding the event-ledger migration, define a migration preflight that classifies databases using the complete structural descriptor: exact table SQL/columns/constraints, exact trigger SQL, foreign keys, indexes, views, and unexpected objects. Historical fixture hashes remain regression checks only. An unknown or mixed schema must be rejected without writes. A P0 migration may add only the missing intent immutability triggers as part of the same atomic upgrade; P1 must validate all existing triggers before proceeding. Both paths must preserve intent/resolution rows and then install the event ledger and explicit schema-version marker in one transaction.

The migration must be idempotent after a successful commit, but a second invocation must not treat a partially applied or unversioned intermediate state as a successful upgrade. Inject failures after each DDL/data step and prove rollback leaves the original database byte-for-byte/schema-and-row equivalent (accounting for SQLite journal sidecars), with no writable journal object returned. A successful upgrade must be reopened through the normal journal constructor in strict writable and read-only modes and pass exact post-migration schema validation.

This inventory does not establish a production migration allowlist or modify runtime behavior. The historical fixture script remains a test tool only; it does not inspect or mutate user databases.
