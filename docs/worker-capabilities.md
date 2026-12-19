# Worker capability matching

`rank_workers_for_task` is a deterministic, side-effect-free routing preflight.
A task can request capability labels (for example `python`, `kotlin`,
`testing`, `security`) and role labels (for example `engineer`, `qa`,
`reviewer`). A profile is eligible only when it contains every requested
label. Eligible workers are ranked by descending configured priority, then
worker ID.

Labels are restricted to lowercase ASCII tokens. Duplicate worker IDs,
malformed labels, oversized collections, and invalid priorities are rejected.
An empty result means no configured worker is compatible; callers must not
silently assign the task to an incompatible worker.

This module does not claim queue leases or start workers. Existing atomic
SQLite queue claims and lease-generation fencing remain authoritative. The
result is a routing hint until an explicitly integrated scheduler consumes it
at claim time.
