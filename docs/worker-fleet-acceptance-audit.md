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
