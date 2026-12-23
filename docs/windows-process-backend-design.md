# Windows supervised-process backend design

## Status

Implemented as an opt-in backend. The platform-neutral argument builder, injectable suspended-launch transaction, concrete ctypes Win32 process/Job Object adapter, and Windows ProcessHandle-compatible launcher are implemented. The adapter uses explicit child-handle inheritance, bounded pipe reads, asynchronous one-shot stdin writes, Job Object lifecycle operations, and independent process/job waits. Cleanup after parent-endpoint inheritance setup failure attempts both pipe handles exactly once and preserves the original error. The latest completed GitHub Actions push run for commit `ad8eb2c3fabfb52cb762c3339111cc6a79e72809` (run 51431898050) passed all seven jobs: unit tests, rootless-Docker integration, Windows platform baseline, and PostgreSQL 15–18. Windows tests now include native `CreatePipe`/`CloseHandle` failure injection through the adapter's result-checking boundary, in addition to cross-platform helper tests. Cross-platform fake-API tests cover blocked stdin writes, cleanup ordering, stdout/stderr reader failures, and the `SetHandleInformation` failure cleanup path (including a secondary `CloseHandle` failure). The backend remains opt-in pending an explicit nested Job Object compatibility test/review and a final resource-lifecycle/security review. The existing real-child Windows smoke test proves suspended creation, Job Object assignment, resume, process exit, and job-empty wait on the CI runner, but does not independently assert whether the runner itself is already inside an outer Job Object. The POSIX backend remains unchanged.

## Goals

Provide a Windows implementation of the existing `ProcessHandle` contract without weakening the supervisor's lifecycle guarantees:

- launch a fixed, trusted executable with an explicit argument vector and no command shell;
- deliver at most one bounded request over stdin, then close the channel;
- drain stdout and stderr concurrently with bounded buffering;
- enforce wall-clock deadlines, cancellation, aggregate output limits, and bounded termination grace;
- ensure the direct child and its contained descendants are stopped before reporting cleanup complete;
- expose a confirmed exit code and close all owned handles.

The backend is process lifecycle containment, not a security sandbox. It does not isolate a same-user process from secrets, files, IPC objects, or other resources available to that user.

## Required launch sequence

1. Validate all arguments, executable path, working directory, environment entries, and configured limits before creating OS resources. Reject NULs, malformed environment names, relative executable paths, and unsupported options.
2. Build a correctly quoted Windows command-line string from the validated argument vector using a tested Windows argument-quoting routine. Do not invoke `cmd.exe`, PowerShell, or another shell. Keep the executable application name explicit rather than relying on command-line executable discovery.
3. Create inheritable child-side stdin/stdout/stderr pipe handles and non-inheritable parent-side handles. Use an explicit process attribute list / handle allowlist so unrelated parent handles are not inherited.
4. Create the process suspended with `CreateProcessW`. Use a new process group only if required for console-control semantics; it is not the containment boundary.
5. Create a Job Object and configure `JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE`. Do not enable breakaway or silent-breakaway flags. Apply any additional limits only when their semantics and compatibility have been tested.
6. Assign the still-suspended process to the Job Object using `AssignProcessToJobObject`. If assignment fails, terminate the suspended process, wait for it, close all handles, and fail closed. Never resume a process that was not successfully assigned.
7. Resume the primary thread only after successful job assignment. If resume fails, terminate the job, wait for process termination, close handles, and return a sanitized launcher error.
8. Close the parent copies of child-side pipe handles immediately after successful setup. Retain only the parent pipe ends, process handle, primary-thread handle as needed, and Job Object handle.

The suspended-create / assign / resume sequence prevents the child from creating descendants before job assignment. A process created by a restricted host or already inside another job may encounter assignment restrictions; the backend must report this as a hard launch failure rather than silently falling back to an uncontained process.

## I/O and bounded memory

- Use dedicated reader threads or overlapped I/O for stdout and stderr. Both streams must be drained concurrently to avoid pipe deadlock.
- Bound every in-memory queue and every read request. The supervisor remains responsible for aggregate output accounting; the adapter must not accumulate unbounded output internally.
- Preserve stream identity and EOF independently for stdout and stderr. EOF is complete only after both streams have closed.
- The one-shot stdin writer must validate bytes and the configured maximum before writing. Consume the one-shot capability before the write so a partial or ambiguous write cannot be retried. The Windows adapter performs the bounded write on a dedicated worker thread so a blocked anonymous-pipe write cannot block the supervisor's timeout loop; the requested CreatePipe buffer size is advisory, not a blocking guarantee.
- Close the parent's stdin write handle after the request frame has been delivered.
- Reader failures must be surfaced as adapter failures; they must not be mistaken for EOF or successful completion.
- Closing the adapter must unblock or safely finish readers, close every pipe/process/thread/job handle exactly once, and join only threads that were actually started.

## Stop, wait, and cleanup contract

- `terminate_group()` maps to a graceful termination request for the Job Object's processes, using a documented policy. Console control events are not reliable for GUI processes, detached children, or processes without a shared console, so they cannot be the only stop mechanism.
- `wait_group(timeout)` must establish that no active process remains in the job, not merely that the original process exited. Use Job Object accounting/notification mechanisms with a bounded wait; do not infer completion from the parent process handle alone.
- After the grace period, `kill_group()` must use `TerminateJobObject` and the backend must wait again for confirmed termination.
- If the job cannot be confirmed empty, raise a sanitized supervision error. Do not return a successful result or claim cleanup completed.
- The Job Object handle must remain owned by the supervisor until cleanup is complete. Closing it with kill-on-close enabled is a final fail-safe, not a substitute for checking termination and collecting the direct child's exit code.
- Record the direct child's exit code only after its process handle is signaled and `GetExitCodeProcess` succeeds. Do not confuse an active-process sentinel with a real exit code.
- All error paths after process creation must run deterministic cleanup. Preserve the primary launch/supervision exception; cleanup failures may be attached as causes or reported separately but must not silently replace the primary failure.

## API and implementation boundaries

- Implement a Windows-specific launcher and handle behind the same narrow protocol used by `supervise_process`. Do not add platform branching throughout the supervisor.
- Keep the existing POSIX launcher unchanged. Select a backend explicitly in a trusted platform factory; never select an unsafe fallback.
- The Windows convenience worker runtime must remain disabled until the backend passes Windows CI and the parent/child protocol tests.
- Keep executable, working directory, and explicit environment under trusted operator control. Do not accept arbitrary caller-provided environment inheritance or executable lookup through PATH.
- Use standard-library or narrowly scoped, reviewed Win32 bindings. Keep Win32 calls behind a small injectable API facade so failure paths can be tested without invoking real processes.
- Do not claim that a Job Object prevents same-user access to secrets, filesystem paths, network resources, or IPC. It is not a sandbox and does not replace a low-privilege account, restricted token, ACLs, AppContainer, or a separately hardened execution boundary.

## Test plan

### Deterministic API-facade tests

The launch-transaction tests verify process creation before job creation, kill-on-close configuration, assignment before resume, fail-closed rollback, cleanup attempts after injected failures, and rejection of invalid input before OS calls. Cross-platform helper tests verify both pipe endpoints are closed after a setup failure, cleanup failures do not mask the primary error, and failed handle closes are never retried. Windows-only integration tests exercise concrete pipe creation, a real suspended child assigned to a Job Object, supervisor-driven stdout/stderr draining, output-limit enforcement, timeout cleanup, and descendant termination. Cross-platform fake-API tests exercise blocked stdin writes and handle cleanup ordering. Cross-platform fake-API tests verify that injected stdout and stderr reader failures are surfaced as supervision errors rather than EOF. Helper-level failure-injection tests verify that a SetHandleInformation failure attempts to close both pipe endpoints and that a secondary CloseHandle failure does not mask the primary setup error. This helper-level test does not replace a native Win32 failure-injection test; nested Job Object compatibility remains a review item.

The remaining facade suite must verify:

- invalid input is rejected before OS resources are allocated;
- every child pipe handle is explicitly allowlisted and unrelated handles are not inherited;
- process creation requests suspended startup;
- Job Object limits are configured before assignment;
- assignment occurs before resume;
- assignment failure terminates and reaps the suspended process and never resumes it;
- resume failure terminates the job and closes every acquired handle;
- each partial failure during pipe creation, attribute-list setup, process creation, job creation, configuration, assignment, resume, reader startup, and handle close is cleaned up;
- stdout and stderr are drained concurrently with bounded queues and independent EOF;
- stdin is one-shot and bounded, including ambiguous partial-write failures;
- timeout, cancellation, graceful termination, forced job termination, and failed wait all produce the documented outcomes;
- direct-child exit code and job-empty state are checked independently;
- cleanup is idempotent and preserves the primary exception.

### Real Windows integration tests

Run on a supported Windows GitHub Actions runner. Exercise a real child that writes to both streams, consumes one request and EOF, exits with success/failure, starts a descendant, times out, is cancelled, exceeds the output cap, and leaves inherited pipe handles open in a descendant. Assert the descendant is terminated with the job, all reader threads finish, and no process/handle leaks remain.

Include a compatibility test for execution inside the CI runner's existing job/container environment. If nested-job assignment is unavailable, the test must confirm fail-closed behavior; it must not skip containment or silently run the process outside a Job Object.

## Acceptance criteria

The backend is not production-ready until all of the following hold:

1. The deterministic facade suite passes for every documented failure point.
2. Real Windows integration tests pass on the project's supported Windows runner.
3. The generic supervisor suite passes unchanged against both POSIX and Windows handles.
4. The child protocol tests pass end-to-end on Windows.
5. Resource-leak checks show no surviving descendants, reader threads, or owned handles after success, timeout, cancellation, and injected failures.
6. Security documentation continues to describe Job Objects as lifecycle containment rather than a sandbox.
7. The Windows worker runtime remains opt-in until a separate review explicitly approves enabling it.

