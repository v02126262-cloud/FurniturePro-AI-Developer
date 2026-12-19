# Worker fleet presence registry

`orchestrator.worker_fleet.SQLiteWorkerFleet` adds a durable presence registry
for multiple worker processes. Each registry instance owns its own SQLite
connection. Registration generations fence off old processes after a stale
worker ID is reclaimed. Heartbeats update process presence only; they do not
renew queue task leases, approve work, or prove that a provider call is healthy.

The registry exposes register, heartbeat, stop, read-only listing with derived
stale status, and explicit stale marking. The queue's generation-fenced lease
continues to be the authority for task ownership. Run multiple workers only on
a supported single host with a local durable SQLite database; cross-host
coordination requires a transactional server database backend.
