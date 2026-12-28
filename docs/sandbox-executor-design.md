# Trusted sandbox executor — implementation contract

Status: bounded process supervision, a POSIX subprocess adapter, an explicit Docker container lifecycle controller, and a read-only orphan reconciliation planner are implemented. The pinned-socket Engine API adapter now supports bounded container listing and full-ID inspection through GET-only endpoints. The Docker lifecycle uses `create → start → wait → logs → remove`; it captures and validates the container ID, stops a running container after timeout or intermediate failure, and treats removal failure as a hard execution error. Unit tests use a fake backend. The CLI backend is covered by mocked adapter tests, including `run`→`create` argument conversion and bounded partial-log handling. New containers carry application-managed, namespace, and execution-ID labels. `build_worker_execution_id(task_id, lease_generation)` derives a bounded attempt identity from the PostgreSQL fencing generation; callers pass it through `prepare_sandbox_session(..., execution_id=...)`, and the manifest, approval fingerprint, Docker label, and execution result retain the same value. Legacy callers that omit it still fall back to task ID and must not be used for retryable worker attempts. Orphan reconciliation is currently a pure dry-run planner: it requires the pinned daemon identity, exact ownership labels, unique execution IDs, stopped state, and a stale-age threshold; it produces no delete/stop actions. The live inventory-to-plan-journal adapter (`build_inventory_plan_and_journal`) reads the daemon ID, lists at most 100 containers, inspects each exact full ID, rechecks daemon identity, and persists the resulting dry-run plan. Candidate age is measured from inspect `State.FinishedAt`, never the older `Created` timestamp; malformed or mismatched responses abort the plan. It has not been exercised against a real Docker daemon in CI or on an operator host; current integration tests use a fake Engine API probe. A separate SQLite recovery journal now provides unique idempotency keys, exclusive expiring reservations with generation fencing, and append-only event history; the reconciliation journal bridge records candidate and rejection evidence with a stable plan fingerprint, and replays are skipped after terminal audit. A completed journal record means audit persistence only, never cleanup. A separate backend-neutral orphan cleanup executor now accepts only exact container IDs selected from a dry-run plan, rechecks daemon identity and fresh full-ID inventory, requires a caller-supplied per-container approval/recovery gate immediately before removal, uses non-force removal by contract, and confirms absence with a second inspection. The concrete `DockerEngineOrphanCleanupBackend` binds the read-only Engine probe and CLI launcher to the same pinned Unix socket, pins the daemon ID at initialization, rechecks that identity at the removal boundary, inspects exact full IDs, and invokes `docker rm` without `--force` under bounded process supervision. A mandatory post-removal callback must durably record the confirmed result; if that audit write fails, the report distinguishes a physically removed container from an unconfirmed audit record. It does not discover containers, create approvals, or run automatically; no real Docker daemon is invoked by CI. The provided recovery-journal gate verifies the journal integrity, exact plan fingerprint, daemon identity, container/execution binding, and completed audit evidence before delegating to a separate human-approval check; it fails closed on missing or inconsistent evidence. Event payloads are capped at 16 KiB. A separate read-only verifier checks SQLite integrity, generation fencing history, terminal-state evidence, event identities, JSON payloads, and bounded row counts; it reports corruption without attempting repair. A read-only crash recovery coordinator now verifies the journal before and after inspection, classifies active/expired leases and terminal executions, and emits bounded operator recommendations; it fails closed on corruption or concurrent journal changes and never resumes work or calls Docker. A separate read-only task-queue recovery inspector validates SQLite integrity, task contracts, lease/status coherence, bounded event history, and orphan events; it classifies pending, active, expired, and terminal tasks without claiming or dispatching them. A deterministic retry-policy module now classifies transient failures, applies bounded exponential backoff with task-scoped stable jitter, and stops at a configured attempt limit; validation, security, approval, budget, and unknown failures route to manual review. Retry decisions are recommendations only and do not enqueue or dispatch work. The SQLite task queue now persists retry deadlines transactionally under the exact live lease claim, emits an append-only retry_scheduled event, excludes not-yet-due tasks from claims, and blocks exhausted or manual-review failures. Queue recovery inspection reports scheduled_wait separately. A retry never executes immediately or bypasses lease-generation fencing. The queue accepts typed provider failures through a dedicated adapter: only an explicit HTTP 429 rejection marked safe-to-retry can schedule another attempt. The bounded worker loop now routes typed provider failures through that queue adapter and reports scheduled retries separately from blocked tasks; ambiguous outcomes remain blocked for operator reconciliation. The persisted retry deadline is never earlier than the provider's Retry-After hint; if that hint exceeds the configured retry cap, the task is blocked for operator review. Timeouts, 5xx responses, and all untyped/ambiguous provider failures are converted to unknown/manual-review and cannot enter automatic retry. The run store additionally enforces unique task/role/artifact-kind identity and append-only artifact rows with SQLite constraints and UPDATE/DELETE rejection triggers; identical replays remain idempotent while conflicting writes fail closed.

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
10. **REMOVE** — remove only the exact captured container ID without force semantics. If a required stop is not confirmed, skip removal and retain the container for later explicit audited reconciliation. Failure to confirm non-force removal raises a hard cleanup error and blocks acceptance.
11. **AUDIT** — verify the original file set, reject symlinks/hard links/special files and oversized files, and accept only approved writable file changes.
12. **CLEANUP** — remove the private staging directory on every success, failure, timeout, cancellation, and exception path.

## Runtime hardening

The invocation builder enforces network disabled, read-only root filesystem, dropped capabilities, no-new-privileges, non-root UID, CPU/memory/PID/file-size/file-descriptor limits, no image pulls, and individually approved writable file mounts. Execution entry points also reject hand-constructed invocation records: only objects returned by the canonical builder carry the in-process builder seal. This seal is a construction-integrity check, not an approval token or a defense against arbitrary code already executing inside the trusted orchestrator process; exact human approval, staged-content verification, and daemon preflight remain mandatory. Host process launch uses argument arrays, `shell=False`, minimal environment, `stdin=DEVNULL`, closed descriptors, and a new process session. The Docker daemon remains in the trusted computing base; never mount its socket into the workload.

## Authorized execution composition

`orchestrator.approved_sandbox_execution.execute_approved_sandbox_session`
now composes the prepared session, backend-neutral `ApprovalStore`, pinned
rootless-daemon/image preflight, bounded container lifecycle, and post-run
workspace audit. It rechecks the exact staged-content approval and daemon
trust anchor in a `before_create` gate immediately before the first Docker
mutation. Both SQLite and PostgreSQL approval adapters implement the same
contract. The function consumes the prepared session and removes its private
staging directory on success and failure. A successful zero exit plus complete
logs and confirmed container removal is only an execution result; it is not
human final acceptance of the task.

The probe and CLI lifecycle now must expose the same explicit operator-pinned
local Unix socket endpoint. The launcher passes that exact DOCKER_HOST value
to every Docker CLI process; the high-level gate compares the probe, backend,
and operator pin before preflight and again immediately before create. Missing,
remote, malformed, or mismatched endpoints fail closed. This binds the two
adapters to one configured socket path; production still requires a trusted
probe implementation that actually connects to that path and host-level
protection against socket-path replacement.

This composition is covered by fake-backend tests, including missing approval,
staged-content tampering, final-gate tampering, and mismatched socket identity.
CI does not start a real Docker daemon. Real rootless Docker integration,
worker-supervisor cancellation, and operator-controlled production enablement
remain required before production use.

## Remaining production gates

The high-level approval/session/audit orchestration and immediate pre-create daemon/approval rechecks are implemented and covered by fake-backend tests; cooperative supervisor cancellation now terminates the complete host process group, escalates to kill when needed, and causes the Docker lifecycle to stop and remove the exact container. The create command is deliberately not interrupted after daemon mutation may have begun: it completes to capture the container ID, after which cancellation is honored before start or during wait/log collection. Cleanup stop/remove commands are cancellation-exempt so a cancellation request cannot disable cleanup. These paths are not yet production-validated. Remaining gates are integration testing against a real, operator-controlled rootless Docker daemon, a trusted Engine API probe bound to the pinned socket path, host-level protection against socket-path replacement, real-host validation of the separately approved cleanup executor built on the dry-run reconciliation plan, worker-supervisor cancellation handling, and cleanup confirmation under host failure. Recovery journal data must be included in the future shared transactional persistence boundary before multi-runner deployment. CI does not launch Docker or execute model-generated code.

No automatic Git commit, push, pull request, merge, or deployment is permitted. Real Docker execution remains disabled by default until the operator explicitly enables it on a trusted host.


### Durable Docker create intent journal

`SQLiteDockerCreateIntentJournal` records a daemon-pinned create intent before a
Docker mutation, without requiring a container ID to exist yet. It uses SQLite
WAL with FULL synchronous durability, an append-only event table, unique
idempotency keys, and an atomically updated projection. A later exact full
container ID can be bound once, with evidence classified as either the direct
Docker create response or a daemon-pinned label reconciliation result.

If the create response is lost, the intent can be marked `ambiguous` and
survives process restart. Binding after reconciliation is only safe when the
caller has independently verified the same daemon ID, exactly one full-ID
container match, and the expected execution label. A label by itself is not
authorization to stop or remove anything. The journal is now connected to the approved Docker lifecycle through
optional callbacks when the caller supplies the original lease claim and this
journal together. It remains a local SQLite persistence boundary and does not
renew or validate live task-queue ownership; parent-owned lease orchestration
and shared durable recovery remain separate integration requirements.


#### Lifecycle callback protocol

`execute_docker_container` now accepts three optional callbacks:
`before_create`, `after_create(container_id)`, and
`on_create_uncertain(reason)`. A journal-backed caller must persist the
intent in `before_create`, bind the exact full ID in `after_create`, and mark
the intent ambiguous in `on_create_uncertain` when the Docker create request
fails after dispatch. The callback set should be composed with the existing
authorization/preflight gate by the trusted caller.

If the create response is lost, the lifecycle does not retry the create. If
binding the returned full ID fails, the container is not started, stopped, or
removed; it is left untouched for explicit reconciliation. Existing create
intents reject every subsequent create attempt until reconciled. This closes
the blind-retry path, but it does not itself implement daemon inventory
reconciliation or Worker Fleet lease orchestration.


#### Read-only create-intent reconciliation

`reconcile_docker_create_intent` now performs the recovery lookup without
mutating Docker. It requires the daemon ID stored in the intent to match both
the pre-inventory and post-inventory daemon reads, inspects each canonical
full container ID, validates the inspect identity and string labels, and
matches the exact execution-ID label. An inventory that reaches its configured
bound is rejected because completeness cannot be established.

Exactly one match may be bound to the intent. Zero matches remain pending or
ambiguous; multiple matches are returned for manual review and are never bound.
Malformed inventory, duplicate IDs, inspect mismatches, malformed labels, or
daemon changes abort without changing the journal. Already-bound intents are
returned without probing. This path does not start, stop, remove, or authorize
cleanup of any container. It remains a standalone recovery primitive: wiring
it to the Worker Fleet lease/retry path and shared durable persistence is still
required before production use.


#### Lease-claim-bound sandbox session identity

The sandbox builder now exposes `build_worker_execution_id_from_claim`,
which accepts the original immutable `LeaseClaim` and derives the execution
identity from its task ID and positive lease generation. The session-preparation
API accepts that claim directly via `lease_claim=`; callers cannot provide both
a claim and a manually supplied execution ID in the same call. The generated
identity is stored in the manifest and therefore participates in the existing
approval fingerprint and Docker execution label.

This makes the identity handoff less error-prone for a future trusted worker
caller, but does not mean the Worker Fleet currently invokes the Docker Sandbox.
The provider worker runtime still calls `resume_claimed_task` directly and
does not construct or execute sandbox sessions. End-to-end worker-to-sandbox
orchestration, approval UX, and journal callbacks must be integrated and tested
before this path is considered production-ready.


#### Approved execution with durable create-intent callbacks

`execute_approved_sandbox_session` can now accept the original `LeaseClaim`
together with a `SQLiteDockerCreateIntentJournal`. It verifies that the claim
task and generation-derived execution ID match the prepared manifest. The
final approval/preflight gate runs first; the durable create intent is then
written immediately before Docker create. A valid create response is bound to
its exact full ID before start. A lost create response is marked ambiguous.
If binding fails, the lifecycle preserves the created container untouched for
reconciliation; if intent persistence fails, Docker create is never called.

This is now a connected, tested approved-sandbox lifecycle path when explicitly
invoked with the journal and original claim. The Worker Fleet provider runtime
still does not call this approved sandbox executor, so the end-to-end worker
dispatch integration remains open.



#### Worker Fleet integration boundary

The trusted Docker executor must remain a parent-orchestrator capability. The
supervised child process receives only the validated provider/database
resources described by `WorkerProcessSpec`; it must not receive a Docker
socket, Docker endpoint, daemon identity, Engine API credentials, or a
container backend. A worker child must never gain container lifecycle
authority merely because it processes a queued task.

A future integration must therefore be an explicit parent-side dispatch stage,
not an implicit Docker call inside `run_trusted_sqlite_worker_runtime` or
`run_trusted_postgresql_worker_runtime`. The stage must receive the original
generation-bearing `LeaseClaim` from the trusted queue operation; it must
never reconstruct a claim from a queue row. It must keep that exact claim
renewed and fenced for the complete sandbox lifecycle, and stop before any
Docker mutation if renewal or claim validation fails.

Before preparing or executing a session, the parent-side stage must load a
durable, task-scoped execution request and independently verify:
- the queued task and saved workflow still have the same validated
  `TaskSpec` and allowed-path scope;
- a current human `SANDBOX_EXECUTION` approval exists for the exact
  manifest fingerprint, command, image digest, resource limits, and staged
  content;
- the operator-pinned Docker endpoint and daemon identity are available only
  from trusted host configuration and match the probe and backend;
- the per-attempt execution ID is derived from the original claim generation;
- the create-intent journal and recovery path are available before create.

The execution request, review manifest, approval decision, lease generation,
create-intent events, and final execution/audit result need a durable linkage.
A local SQLite create-intent journal alone is not a shared transactional
boundary for multiple parent runners. Until a shared persistence design and
lease-to-container recovery protocol exist, concurrent or multi-host
Worker-to-Sandbox dispatch must remain disabled.

The integration must not automatically convert provider output into an
approved command, auto-record human approval, auto-accept sandbox output, or
retry an ambiguous Docker create. A lost lease, missing approval, stale
manifest, daemon mismatch, unavailable journal, or ambiguous create outcome
must fail closed and preserve evidence for explicit reconciliation.

Required tests for the future adapter include stale-generation rejection
before Docker calls, lease loss during preparation and execution, approval
revocation or scope change immediately before create, daemon/endpoint mismatch,
intent persistence failure, create-response loss, exact-ID binding failure,
and restart recovery. Fake backends can prove orchestration behavior; they do
not replace controlled real-host rootless-Docker validation.

## Parent-owned worker-to-sandbox dispatch: required architecture

The current supervised worker fleet is **not** a safe host for Docker execution.
Its trusted child runtime claims queue work and calls `resume_claimed_task`
inside the child process. The generation-bearing claim and its heartbeat remain
inside that call; `FencedLeaseHeartbeat` exits when the provider phase returns.
The parent dispatcher currently sees only a process result and process-slot
reservation. It does not receive the original `LeaseClaim`, current renewed
claim, task specification, or a durable sandbox request. A process-slot lease
is not a task-queue lease and cannot fence task writes.

Consequently, do not add a Docker callback to `run_trusted_worker_runtime`,
do not pass a Docker socket or endpoint into the child, and do not start a
sandbox after the child returns while assuming the task lease is still live.
That would cross the trust boundary and leave a lease-expiry/reclaim race.

### Durable request input: implemented, dispatch linkage still open

A durable, revisioned task-scoped sandbox execution request store now exists:
`SQLiteSandboxExecutionRequestStore` for single-host persistence and
`PostgreSQLSandboxExecutionRequestStore` for shared database persistence,
with PostgreSQL migration `0015_durable_sandbox_execution_requests.sql`.
The request records the validated task-scope digest, plan, source revision,
immutable image digest, command, resource limits, writable paths, canonical
request digest, and append-only lifecycle evidence. The PostgreSQL adapter is
covered by integration tests across the supported PostgreSQL matrix.

This closes the earlier missing-request-store prerequisite, but it does not
close the Worker Fleet integration gap. The request store is not yet wired into
the parent dispatcher or `execute_approved_sandbox_session`; the caller must
still independently load and validate the latest request revision and exact
human approval. Provider output or an artifact must never be deserialized
directly into an approved `SandboxPlan`.

Approval remains a separate human `SANDBOX_EXECUTION` decision over the exact
manifest fingerprint. A request state field is never itself proof of approval.
The request store does not own the queue lease, renew a claim, invoke Docker,
or authorize automatic execution.

### Required parent-side sequence

A future parent-owned dispatcher must own the complete task lease lifecycle.
The safe sequence is:

1. Parent claims the task using `claim_next_fenced` and retains the original
   generation-bearing `LeaseClaim`; never reconstruct it from a queue row.
2. Parent starts a fenced heartbeat and verifies the claim is live. The
   heartbeat must cover provider work, approval/request loading, staging,
   sandbox execution, output audit, and durable result recording.
3. Parent starts a restricted provider child for one bounded phase. The child
   receives only the phase input and bounded output channel; it receives no
   queue-claim authority, approval-ledger write authority, Docker endpoint,
   Docker socket, or database credentials beyond the minimum needed for its
   assigned operation.
4. Parent validates and durably records the child's result. It does not treat
   arbitrary provider output as an execution request or approval.
5. If a separate human-approved sandbox request exists, parent reloads the
   latest request revision, exact `TaskSpec`, source revision, and current
   approval. It prepares the session from trusted inputs and derives the
   execution ID from the retained original claim generation.
6. Immediately before Docker create, parent verifies the same live claim,
   exact current approval, staged-content digest, pinned endpoint and daemon,
   immutable image, and durable create-intent journal. Lease loss at any point
   before create prevents mutation. Lease loss after create does not authorize
   blind retry or cleanup; the intent/container binding must be reconciled.
7. Parent audits output and durably records the result against the same task,
   request revision, claim generation, execution ID, and container ID.
8. Parent stops and confirms heartbeat shutdown, then performs an explicit
   fenced queue transition. It must not auto-complete a task merely because a
   sandbox command exited successfully.

A provider child may be restarted only under the existing provider-request
reconciliation rules. A sandbox create with an uncertain outcome is never
retried automatically. If heartbeat shutdown, claim ownership, request state,
approval, intent journal, or result persistence cannot be confirmed, fail
closed and preserve recovery evidence.

### Integration prerequisites and tests

The current child-owned queue loop cannot provide this parent-owned sequence
without a protocol change. Choose and implement one explicit design before
wiring Docker: either move claim/heartbeat/queue transitions into the parent
and make child execution a bounded phase RPC, or introduce a narrowly scoped,
authenticated parent-child protocol that transfers phase results while the
parent retains lease ownership. Do not send a live claim object or Docker
authority to an untrusted/model-facing child.

Required tests include parent heartbeat continuity across a slow child phase
and sandbox execution; expiry before dispatch; generation superseded during
provider work; lease loss during staging and immediately before create;
approval revocation and request revision change; child timeout/crash with
ambiguous provider outcome; create response loss and exact-ID reconciliation;
result persistence failure; heartbeat shutdown failure; and proof that no
Docker mutation occurs when any pre-create gate fails.

The durable request contract now exists, but until it is integrated with
the parent-owned lease protocol and recovery boundary, Worker Fleet and Sandbox
Executor must remain separate opt-in capabilities. Fake backend tests do not
establish production readiness.

## Durable sandbox execution request store

A revisioned request store now records the proposed sandbox input separately from
human approval and execution authority. The SQLite implementation is
`SQLiteSandboxExecutionRequestStore`; the shared database adapter is
`PostgreSQLSandboxExecutionRequestStore`, backed by migration
`0015_durable_sandbox_execution_requests.sql`. Both store a canonical JSON
request, SHA-256 request digest, task-scope digest, immutable request revision,
current lifecycle projection, and append-only transition events.

A request must include the TaskSpec scope digest, plan, source revision,
immutable image digest, command, resource limits, and writable paths. Revisions
are sequential and never overwritten. The SQLite implementation uses WAL,
FULL synchronous durability, transactional writes, content-immutability and
append-only triggers. PostgreSQL uses a revision primary key, transactional
event insertion, an advisory lock for revision allocation, immutable content
guards, and append-only update/delete/truncate protection.

Approval is not a request-store boolean. Linking an approval requires the
actual approval event to exist in the same database, belong to the same task,
be a `sandbox_execution` decision, match the exact scope digest, be approved,
and remain the latest decision for that task. Both adapters recheck the latest
approval before entering `executing`; PostgreSQL also enforces this in its
database trigger. An approval binding cannot be silently replaced. A later
rejection or scope change blocks the execution transition.

The request store is a persistence primitive, not the parent dispatcher. It
does not stage files, derive an execution ID, own a task lease, heartbeat a
claim, invoke Docker, or accept provider output as approval. It is not yet
wired into Worker Fleet or `execute_approved_sandbox_session`. The PostgreSQL
migration has been added but has not been applied to any operator database.
Production use still requires migration rollout, adapter integration tests
against supported PostgreSQL versions, and the parent-owned lease protocol
described above.
