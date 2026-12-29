# Worker fleet dispatcher

`orchestrator.worker_dispatcher.run_worker_fleet_dispatch` starts a bounded
worker loop for each configured worker ID and caps simultaneous workers with
`max_parallel_workers`. Each runtime is constructed inside its worker thread
and must own separate SQLite queue, run-store, approval-ledger, and fleet
connections. All runtimes may point to the same local durable SQLite database;
connection objects must never be shared across threads.

The dispatcher returns a deterministic report in the caller's worker-ID order,
including worker-level failures by exception class, total iterations, executed
phases, idle polls, and blocked tasks. `workers_started` counts runtimes that
passed validation and entered the registered worker-loop call, including loops
that then fail; `workers_succeeded` excludes execution and cleanup failures,
while `workers_failed` counts each worker once even when both occur. Per-worker
results retain execution and cleanup error codes independently. It does not
expose prompts, task content, provider credentials, or exception messages.

This is a bounded single-host dispatcher, not a persistent service. Queue
claim leases remain the source of truth for task ownership. It never advances
workflow phases, completes tasks, changes approvals, executes generated code,
merges pull requests, or deploys software. Cross-host dispatch requires a
transactional server database and a separate deployment design.

## Crash and restart recovery

An abrupt dispatcher-process termination does not produce a final dispatch
report and cannot run Python cleanup callbacks. SQLite closes the process'
database handles at OS process exit, while queued tasks and lifecycle events
remain durable. A task claimed before the crash stays claimed until its lease
expires; a replacement must not execute it early.

Worker presence and task ownership have separate expiry clocks. After the
Worker Fleet stale timeout, the same worker ID may register as a new generation.
After the task lease expires, the replacement may reclaim the task, incrementing
the lease generation. All later lease mutations require the current claim
generation, so the old process cannot complete or overwrite the replacement's
claim. Restarting the dispatcher alone does not bypass either timeout.

## Task priority

Task requests may include an integer `priority` from `-1000` to `1000`;
the default is `0`. The queue claims the highest-priority eligible pending
(or expired-lease) task first. Tasks with equal priority retain FIFO order by
creation timestamp, with task ID as a deterministic final tie-breaker.
Capability and role requirements are still enforced before a task can be
claimed, so priority never bypasses worker eligibility. Older persisted task
records without a priority field are treated as priority zero.
