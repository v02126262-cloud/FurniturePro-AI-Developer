# Worker fleet dispatcher

`orchestrator.worker_dispatcher.run_worker_fleet_dispatch` starts a bounded
worker loop for each configured worker ID and caps simultaneous workers with
`max_parallel_workers`. Each runtime is constructed inside its worker thread
and must own separate SQLite queue, run-store, approval-ledger, and fleet
connections. All runtimes may point to the same local durable SQLite database;
connection objects must never be shared across threads.

The dispatcher returns a deterministic report in the caller's worker-ID order,
including worker-level failures by exception class, total iterations, executed
phases, idle polls, and blocked tasks. It does not expose prompts, task content,
provider credentials, or exception messages.

This is a bounded single-host dispatcher, not a persistent service. Queue
claim leases remain the source of truth for task ownership. It never advances
workflow phases, completes tasks, changes approvals, executes generated code,
merges pull requests, or deploys software. Cross-host dispatch requires a
transactional server database and a separate deployment design.
