# Worker Fleet Acceptance Audit

**Audit date:** 2026-12-29  
**Audited revision:** `cfb0a7af7845b8487b6c57cdbc17d1708e8732c4`  
**Validation:** AI Developer Foundation CI #4039 — SUCCESS; 877 unit tests passed in 6.681s.  
**Disposition:** implementation-level acceptance evidence is strong; production/integration acceptance remains open.

## Scope and evidence

| Area | Verified implementation | Test evidence | Assessment |
|---|---|---|---|
| Queue ownership | Atomic SQLite claims, lease expiry/reclaim, monotonically increasing lease generation, generation-fenced renew/finish/block operations | `test_task_queue.py`, `test_task_queue_recovery.py`, `test_controller.py` | Pass |
| Run persistence | Queue and run store must share one SQLite file; run/artifact writes revalidate the exact claim inside the persistence transaction | `test_controller.py`, `test_sqlite_execution_store.py` | Pass |
| Worker presence | Separate durable registration generation and heartbeat; registration is checked in the same transaction as claim; stale registrations cannot replace or stop a newer generation | `test_worker_fleet.py`, `test_registered_worker_loop.py` (including real registration-generation takeover before claim and event-driven heartbeat takeover verification) | Pass |
| Worker loop | Bounded iterations, graceful stop between iterations, capped idle backoff with jitter, explicit retry classification; ambiguous provider failures block rather than retry | `test_worker.py`, `test_retry_queue_integration.py` | Pass |
| Dispatcher | Bounded concurrency, per-worker connection ownership, deterministic result ordering, per-worker failure isolation, independent cleanup error reporting | `test_worker_dispatcher.py` | Pass |
| Crash/restart | Dispatcher process crash leaves a durable claim; replacement waits for expiry, reclaims with a higher lease generation, and stale claim mutations are rejected | `test_worker_dispatcher.py` | Pass |
| Provider identity | Original claim, execution ID, request revision and one attempt ID flow through the gateway, invocation journal and child envelope | `test_provider_dispatch.py`, `test_provider_dispatch_runner.py`, `test_isolated_provider_adapter.py` | Pass |
| Provider recovery | Legacy usage ledger and isolated invocation journal are cross-checked; terminal mismatches and contradictory `confirmed_not_received` attestations fail closed | `test_task_resume_coordinator.py`, PR #93 | Pass |
| Child-process containment | Linux parent-death signal, verified parent-thread identity, process-group descendant cleanup, seccomp denial of `setpgid`/`setsid`, bounded stdin/stdout/stderr, timeout and cancellation escalation | `test_worker_parent_death.py`, `test_subprocess_launcher.py`, `test_process_supervisor.py`, PR #94 | Pass on supported Linux |
| Startup acknowledgement | Durable `child_started` acknowledgement precedes request bytes; failure terminates the real child process group without handing off the request | `test_provider_invocation_client.py`, CI #4019 | Pass |
| Human control | Exact-scope durable approval is required before provider work; queue completion requires workflow gates and final human acceptance | `test_controller.py`, `test_queue_acceptance.py` | Pass |

## Platform and deployment boundaries

1. **Linux only for isolated provider child execution.** The current backend is supported only on Linux architectures covered by the seccomp guard (`x86_64`, `amd64`, `aarch64`, `arm64`). The parent process and child entry point both fail closed elsewhere.
2. **Windows and macOS are not supported for isolated provider dispatch.** Windows Job Objects and a separately verified macOS parent-death/descendant-containment backend are future work. The platform rejection tests use mocked platform identifiers; they are not native Windows/macOS CI runs.
3. **Single-host storage only.** Worker Fleet coordination uses SQLite and is not a distributed multi-host semaphore. Queue and run-store state must share one SQLite file. PostgreSQL and cross-host coordination remain unimplemented.
4. **No persistent service deployment.** The dispatcher is bounded and returns; OS service supervision, deployment, backup/restore drills and production operations are outside this acceptance run.
5. **No live provider validation.** CI uses offline fixtures and mocked adapters. No real OpenRouter/provider API calls were made.
6. **Ambiguous provider outcomes require reconciliation.** Timeouts, process death after dispatch, missing/invalid child results and cross-store disagreement do not trigger automatic retries.

## Stacked integration state

At the time of this audit, PRs **#79–#95** are all open, Draft, unmerged, and reported mergeable. PR #95 is linearly based on the exact current PR #94 head, so its diff contains only this audit document; it does not reintroduce the test changes already present in PR #94.

The full ancestry audit also found PR #85 had diverged from PR #84. PR #85 was rebased onto the exact PR #84 head, then PRs #86–#95 were replayed sequentially onto their updated parents. For each adjacent transition from PR #84 through PR #94, the verified compare result is one commit ahead and zero commits behind; each implementation PR diff contains only its own scoped files. PR #95 is directly based on the exact PR #94 head and its diff contains only this audit document (two documentation-only commits). All resulting implementation CI runs #4030–#4039 passed. The latest verified Foundation CI run for each implementation PR is successful:

- PRs #79–#84: CI #3987, #3990, #3991, #3997, #3998, and #4002 — all SUCCESS.
- PRs #85–#95 after linear rebase: CI #4030–#4040 — all SUCCESS; test counts were 842, 845, 848, 854, 857, 864, 865, 866, 870, 877, and 877 respectively.
- PR #94 exact rebased head: CI #4039 — SUCCESS, 877 tests.
- PR #95 rebased audit revision: CI #4041 — SUCCESS, 877 tests. The immediately preceding documentation revision also passed CI #4040.

CI #4023 failed because a lease-heartbeat test relied on a fixed sleep and sometimes observed zero renewals before the assertion. The test now waits for an actual renewal event and for the expected takeover failure, both with bounded deadlines; the corrected revision passed in CI #4024–#4041.

## Final disposition

- **Code/test acceptance on the audited stacked revision:** PASS for the covered single-host Linux implementation and its fail-closed boundaries.
- **Production acceptance:** NOT COMPLETE. It requires the stacked PR series to be integrated through the project's normal review process, a post-integration CI run, and separate operational validation for the intended deployment environment.
- **No merge or deployment was performed.** `main` was not modified by this audit.

## Addendum: SQLite lock contention and dispatcher/provider replay audit

**Addendum date:** 2026-12-29  
**Audited code ancestry:** PR #96 → PR #97 → PR #98, stacked on this document's PR #95 revision.  
**Latest verified evidence:** PR #98 CI #4047 — SUCCESS; 881 unit tests passed in 4.891s.

### SQLite contention and fail-closed behavior

| Scenario | Evidence | Assessment |
|---|---|---|
| Two queue claimers contend for one pending task | `test_concurrent_claimers_cannot_both_acquire_one_task`, `test_two_queue_instances_cannot_claim_same_live_task` | Pass |
| Lease heartbeat races with expiry/reclaim | `test_expired_claim_cannot_race_reclaim_with_heartbeat_renewal`, `test_claim_waits_for_inflight_lease_renewal_before_reclaiming` | Pass |
| SQLite writer lock prevents queue reclaim | `test_busy_timeout_failure_rolls_back_claim_without_partial_journal` | Pass; lock failure does not append a false claim/reclaim event |
| RunStore write fails while SQLite is locked | PR #97; typed error and rollback path | Pass in CI #4044 |
| Provider invocation journal is locked before dispatch commit | PR #98; `test_sqlite_writer_lock_prevents_dispatch_commit_and_child_launch` | Pass in CI #4047; launcher is not called and no journal event is persisted |

The queue, RunStore and provider invocation journal use separate SQLite connections and, in some configurations, separate database files. Their operations are not one cross-database atomic transaction. Safety therefore depends on explicit fail-closed recovery and reconciliation, not on pretending these stores commit atomically together. The provider dispatch runner commits the immutable dispatch identity before child launch; failure to commit prevents launch. Ambiguous post-start outcomes remain non-retryable until reconciled.

### Dispatcher restart and duplicate provider invocation

The reviewed code and tests establish these safeguards:

- `claim_next` serializes competing claimers with a write transaction; a live task lease cannot be claimed by a second Worker.
- Lease generation increments on reclaim and fences stale Worker writes and completion attempts.
- Dispatcher process-crash tests verify that replacement waits for task-lease expiry, reclaims with a higher generation, and does not execute the still-live reclaimed task again.
- Worker recovery inspects the durable provider request ledger and isolated invocation journal before claiming work, and rechecks after acquiring the exact claim.
- An unresolved provider request or an isolated child-start without a trusted terminal result blocks the task for manual reconciliation; it does not issue another provider request.
- A persisted response without its matching saved artifact is also blocked rather than regenerated.

Relevant tests include `test_dispatcher_process_crash_restarts_with_durable_queue_and_fenced_reclaim`, `test_worker_crash_after_isolated_child_start_is_blocked_without_reissue`, `test_worker_crash_after_isolated_response_receipt_is_blocked_without_reissue`, and registered-worker restart variants in `test_worker.py`.

### Remaining boundaries

- This is implementation and deterministic fixture evidence, not a production load test or multi-host SQLite guarantee.
- SQLite busy timeouts are finite; sustained lock contention can stop a Worker iteration. The safety contract is fail-closed, not guaranteed availability under indefinite contention.
- Queue, RunStore, legacy provider usage ledger and isolated invocation journal do not form a distributed transaction. Cross-store recovery remains an explicit inspection/reconciliation protocol.
- The isolated provider child containment backend remains Linux-only. Windows/macOS support has not been demonstrated.
- No real provider API calls were made; tests use local SQLite fixtures and mocked/offline adapters.
- PRs #96–#98 remain Draft and unmerged pending the normal integration/review sequence. No changes to `main` or deployment were made.

### Updated disposition

**Covered single-host concurrency, lock-failure and restart/replay safeguards:** PASS for the tested paths and supported Linux isolated-dispatch environment.  
**Production acceptance:** NOT COMPLETE. Native platform validation, sustained contention/load tests, operational backup/restore drills and post-integration CI remain outstanding.


## Addendum: artifact integrity and partial-result recovery audit

**Addendum date:** 2026-12-29  
**Audited code ancestry:** PR #100 → PR #101, stacked on PR #99.  
**Latest verified evidence:** PR #101 CI #4050 — SUCCESS; 883 unit tests passed in 9.426s.

### Artifact persistence and integrity

| Scenario | Evidence | Assessment |
|---|---|---|
| Run state, execution identity and artifacts are committed transactionally | `test_identity_insert_failure_rolls_back_new_task_run`, `test_abrupt_process_exit_rolls_back_partial_run_and_artifact_save` | Pass |
| Existing artifact content cannot be changed or removed through the RunStore API | `test_existing_artifacts_cannot_be_changed_or_removed`, `test_database_triggers_prevent_artifact_update_and_delete` | Pass |
| Duplicate task/role/kind artifacts are rejected | `test_unique_task_role_kind_rejects_duplicate_result_identity` | Pass |
| Handoff journal binds artifact identity and content using SHA-256 digests | `_ensure_role_handoff` recomputes canonical artifact digests and compares them with the durable handoff event | Pass for recorded handoffs |
| Resume rejects artifact content changed after the handoff was recorded | PR #100; `test_resume_rejects_artifact_content_tampering_against_handoff_digest` | Pass in CI #4049 |
| Process death after artifact commit but before handoff append | `test_process_crash_after_artifact_commit_before_handoff_journal_is_reconciled` | Pass; saved work is reconciled without regenerating the completed role |

### Missing-journal recovery gap closed

The audit found that the Worker entry path already rejected existing artifacts when the handoff journal table was absent, but direct `resume_task()` / `execute_current_phase()` could initialize a new journal and then treat those legacy artifacts as trusted. That created an inconsistent safety boundary between Worker-driven and direct resume.

PR #101 adds a read-only preflight in the controller: if persisted artifact rows exist but the handoff journal table does not, resume now fails closed before a provider call. An empty run store may still initialize its journal normally. The supported crash-recovery case remains available when the journal table exists but the expected event has not yet been appended; the controller can then reconcile the saved artifact against a new idempotent event.

Regression test: `test_resume_blocks_existing_artifacts_when_handoff_journal_is_missing`. CI #4050 passed with 883 tests.

### Provider result identity and replay boundary

The provider envelope validates that a result matches its originating request across task ID, worker ID, lease generation, attempt ID, phase, request revision, execution ID and request digest. A provider response recorded without its corresponding saved artifact remains a manual-reconciliation condition; it is not regenerated automatically.

### Remaining integrity limits

- The handoff journal is a local append-only SHA-256 hash chain, not a keyed signature. It detects ordinary content/journal inconsistency, but an actor able to rewrite the SQLite database and recompute the full chain is outside this protection boundary.
- The artifact and handoff writes are sequential commits. The supported crash window is reconciled because the journal table already exists before provider execution; if the journal table itself is absent while artifacts exist, resume now blocks.
- These results are deterministic offline tests, not production load testing, external immutable backup validation, or a guarantee against privileged database tampering.
- No live provider API calls were made.

### Updated disposition

**Artifact immutability, recorded-handoff verification and partial-result recovery:** PASS for the tested local SQLite paths.  
**Missing-journal direct-resume inconsistency:** CLOSED by PR #101, pending integration.  
**Production acceptance:** NOT COMPLETE. External backup/restore drills, privileged-tampering controls, sustained contention/load tests and post-integration CI remain outstanding. PRs #100–#101 remain Draft and unmerged; no changes to `main` or deployment were made.


## Addendum: provider-request provenance carried by artifacts

**Addendum date:** 2026-12-29  
**Implementation:** PR #103, stacked on PR #102.  
**Latest verified evidence:** PR #103 corrected head `c3d4861`, CI #4053 — SUCCESS; 887 unit tests passed in 5.188s.

### Provenance chain

Newly generated artifacts now persist the following provenance fields alongside the immutable artifact content:

- `execution_id`: the durable identity of the task execution.
- `request_revision`: the canonical SHA-256 revision of the semantic provider request.
- `attempt_id`: the durable provider attempt ID when the gateway's request telemetry ledger issued one.
- `provider_id` and `model_id`: the explicit provider/model selection.

The RunStore schema advances from v3 to v4 with nullable provenance columns. Historical artifacts are deliberately left unprovenanced; migration does not fabricate an attempt or request identity. Newly produced artifacts created with an execution identity carry the request revision and provider/model metadata. When durable request telemetry is configured, the attempt ID is carried through as well.

The controller's handoff digest now covers the provenance fields in addition to artifact ID, task, role, kind, phase and content. Thus, changing a saved request revision or attempt reference after handoff is detected during resume just like content tampering. RunStore immutable comparisons also include the provenance columns.

### Regression evidence

| Scenario | Test | Result |
|---|---|---|
| Provider request lineage is attached to generated artifacts | `test_provider_request_provenance_is_attached_to_generated_artifacts` | Pass |
| Durable provider attempt ID and execution/request revision are preserved | `test_artifacts_retain_provider_attempt_and_request_lineage` | Pass |
| Provenance survives RunStore round-trip and cannot be changed by a later save | `test_artifact_provider_provenance_round_trips_immutably` | Pass |
| Request revision tampering is detected before resume/provider work | `test_resume_rejects_artifact_request_revision_tampering_against_handoff_digest` | Pass |
| Schema v3→v4 migration preserves existing rows without inventing lineage | v1/v2 legacy migration tests plus fresh-schema test | Pass in CI #4053 |

### Remaining boundaries

- Legacy artifacts remain without provenance and must not be retroactively presented as linked to a provider attempt.
- The `attempt_id` is present when durable request telemetry issues it; test/offline adapters without such a ledger may produce artifacts with execution/request revision and provider/model metadata but no attempt ID.
- The local handoff journal remains a SHA-256 hash chain, not a keyed signature. Privileged database rewrite/recomputation remains outside its protection boundary.
- No live provider API calls were made. PR #103 remains Draft and unmerged; no changes to `main` or deployment were made.

### Updated disposition

**New artifact-to-request lineage for execution-identified runs:** PASS for the tested paths.  
**Historical artifact provenance:** explicitly unknown, not reconstructed.  
**Production acceptance:** NOT COMPLETE pending stacked PR integration, post-integration CI and operational validation.


## Addendum: read-only cross-store verification of artifact provenance

**Addendum date:** 2026-12-29  
**Implementation:** PR #105, stacked on PR #104.  
**Latest verified evidence:** corrected PR #105 head `3c681da`, CI #4056 — SUCCESS; 890 unit tests passed in 7.356s.

### Recovery inspector checks

For RunStore schema v4, the read-only recovery inspector now validates each provenance-bearing artifact against the durable execution identity and provider history:

- Artifact `execution_id` must match the immutable execution identity for its task.
- Artifact `request_revision` must be a lowercase SHA-256 digest.
- When `attempt_id` is present, the provider usage ledger must contain that attempt with matching task, phase, role, provider and model context, and a `response_received` receipt.
- When the same attempt also has an isolated invocation dispatch record, the inspector additionally compares execution ID, request revision, phase, role, provider and model.
- Legacy artifacts whose provenance columns are all NULL remain explicitly unprovenanced. The inspector does not invent an attempt link for them.
- Inspection remains read-only: it does not claim queue work, mutate artifacts, repair journals, resume tasks or retry providers.

### Regression evidence

| Scenario | Test | Result |
|---|---|---|
| Matching artifact, provider ledger and isolated invocation lineage | `test_artifact_provenance_is_cross_checked_against_provider_and_invocation` | Pass |
| Artifact request revision differs from committed invocation | `test_artifact_request_revision_must_match_invocation_dispatch` | Pass; inspection fails closed |
| Artifact references a missing provider attempt | `test_artifact_attempt_must_exist_in_provider_ledger` | Pass; inspection fails closed |
| Legacy artifact without provenance remains readable | Existing saved-artifact and legacy fixture tests | Pass |

CI #4056 passed all 890 tests. The initial CI #4055 failure was limited to legacy test fixture inserts still assuming the pre-v4 five-column artifact table and an eager assertion message; those fixtures were corrected and the full suite passed on the updated head.

### Remaining boundaries

- This cross-store check is available when the read-only inspector is given the relevant provider stores. It does not convert the separate SQLite databases into one atomic transaction.
- Legacy artifacts remain historically unlinked. Their provenance is unknown and cannot be reconstructed from a content digest alone.
- Provider telemetry is content-free; the inspector verifies identity and receipt metadata, not semantic correctness of the provider's text.
- The local SHA-256 handoff chain is not a keyed signature. Privileged database rewrite/recomputation remains outside the protection boundary.
- No live provider API calls were made. PR #105 remains Draft and unmerged; no changes to `main` or deployment were made.

### Updated disposition

**Artifact-to-provider lineage validation:** PASS for the tested schema-v4 and invocation-journal paths.  
**Legacy provenance:** explicitly unknown.  
**Production acceptance:** NOT COMPLETE pending stacked PR integration, post-integration CI and operational validation.

## Addendum: fenced lease, heartbeat, retry and completion race audit

**Addendum date:** 2026-12-29  
**Implementation:** PRs #114–#116 and #119–#121, stacked after the provider-failure/lease-expiry regressions.  
**Latest verified evidence:** PR #121 Foundation CI #4078 — SUCCESS; 907 unit tests passed in 5.629s.

### Concurrent transaction outcomes

| Race ordering | Regression evidence | Expected/verified outcome |
|---|---|---|
| Reclaim commits before old heartbeat renewal | PR #114; test_stale_worker_heartbeat_cannot_renew_reclaimed_lease; PR #115; test_concurrent_reclaim_commits_before_stale_heartbeat_renewal | Old generation is rejected as superseded; replacement lease and journal remain unchanged |
| Live heartbeat renewal commits before expiry reclaim | PR #116; test_inflight_fenced_heartbeat_renewal_prevents_stale_expiry_reclaim | Reclaim waits for the writer transaction, then observes the extended lease and does not steal it |
| Safe provider retry commits before reclaim | PR #119; test_provider_retry_commit_prevents_reclaim_during_retry_delay | Reclaim waits, then respects next_attempt_at; task remains pending and is not claimed early |
| Reclaim commits before stale provider failure | PR #120; test_concurrent_reclaim_fences_stale_provider_failure | Old claim is rejected; no retry timestamp or retry event is written |
| Fenced completion commits before expiry reclaim | PR #121; test_inflight_fenced_completion_prevents_expired_lease_reclaim | Reclaim observes the terminal completed state and cannot reacquire the task |

These tests deliberately pause the first operation after its in-transaction state/event update while it still owns SQLite's writer lock. The competing operation starts against the opposite wall-clock condition and must wait for commit before evaluating the authoritative row. This covers both relevant lock orderings for heartbeat/reclaim, plus provider retry/reclaim and completion/reclaim.

### CI evidence and correction

- PR #114 Foundation CI #4071 — SUCCESS.
- PR #115 Foundation CI #4072 — SUCCESS.
- PR #116 Foundation CI #4073 — SUCCESS.
- An initial provider-retry race fixture in PR #117 failed CI #4074 because it attempted to schedule a retry after the original lease had already expired. The fixture violated the production lease contract; it was not treated as a production-code defect.
- PR #117 was closed as superseded. The test was corrected in PR #119: provider failure is recorded while the lease is live (+20s), reclaim checks after the old expiry (+31s), and the retry remains delayed until at least +65s. Corrected CI #4076 — SUCCESS; 905 tests passed.
- PR #118 was closed as superseded by the equivalent regression recreated on the corrected ancestry in PR #120. CI #4077 — SUCCESS; 906 tests passed.
- PR #121 CI #4078 — SUCCESS; 907 tests passed.

All regression cases use local SQLite fixtures and typed local provider-failure values; no live provider API calls are made. Each active PR in this addendum is a one-commit, one-file test change, stacked on the immediately preceding branch. PRs remain Draft and unmerged.

### Updated disposition

**Fenced single-host lease/heartbeat/retry/completion race coverage:** PASS for the tested transaction orderings and deterministic SQLite fixtures.  
**Production acceptance:** NOT COMPLETE. This evidence does not establish multi-host SQLite safety, sustained contention/load behavior, or platform-native process containment outside the documented Linux boundary. Stacked PR review/integration, post-integration CI, operational backup/restore drills and deployment-environment validation remain outstanding. No changes to main or deployment were made.

## Addendum: Worker Fleet presence lifecycle and persisted-row integrity

**Addendum date:** 2026-12-30  
**Implementation:** PRs #186–#190, stacked on the Worker Fleet heartbeat/lifecycle branch.  
**Latest verified evidence:** PR #190 head `b04922d`, CI run `52856685202` — SUCCESS; 929 unit tests passed in 10.295s.

### Lifecycle and fencing hardening

The recent changes strengthen several failure boundaries in the process-presence registry:

- Heartbeat shutdown now reports a SQLite connection-close failure instead of silently treating cleanup as successful. A prior heartbeat error remains the primary failure.
- Registration tokens reject malformed worker IDs, booleans, non-integer or out-of-range generations, and invalid timezone offsets.
- Registry initialization closes an opened SQLite connection when schema setup or validation fails.
- Existing `worker_presence` schemas are checked against the exact required table definition; unexpected user-created indexes and triggers fail closed.
- Persisted presence rows are validated before they influence registration, capacity, heartbeat, stop, stale marking, or listing. Fractional/corrupted generations are rejected rather than coerced with `int()`.
- Row validation is independent of the connection's default `sqlite3.Row` factory; the regression suite also exercises a tuple-returning connection.

### Regression evidence

| Scenario | Evidence | Result |
|---|---|---|
| Heartbeat connection-close failure is surfaced | PR #186 lifecycle regression | Pass |
| Registration token validation and generation exhaustion | PR #187 | Pass |
| Initialization failure closes the opened connection | PR #188 | Pass |
| Altered schema and unexpected mutation trigger are rejected | PR #189 | Pass |
| Corrupted persisted generation fails closed across read/write paths | PR #190 | Pass |
| Connection row-factory change does not break registry transitions | PR #190 | Pass |

PR #190 initially exposed a row-shape assumption in the validation helper: a tuple-returning connection caused lookups by column name to fail. The helper was corrected to normalize the fixed `SELECT *` column order before applying validation. The updated head passed the complete 929-test suite.

### Remaining boundaries

- This is deterministic local SQLite evidence, not a multi-host coordination guarantee or sustained production contention/load test.
- Worker presence remains distinct from task lease ownership; queue lease generation remains authoritative for task claims and writes.
- The registry schema is intentionally strict. Existing registries with a different schema require an explicit migration plan; this change does not silently rewrite them.
- Production acceptance still requires full stacked-PR integration, post-integration CI, operational backup/restore drills, and deployment-environment validation.
- PRs #186–#190 remain Draft and unmerged. No `main` changes or deployment were performed.

