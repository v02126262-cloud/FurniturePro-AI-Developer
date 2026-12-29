# Registered worker loop

Use `run_registered_worker_loop` to combine the bounded worker loop with a
durable process-presence registration. It registers a worker ID, starts a
background heartbeat using a separate SQLite connection (so long provider
calls do not suppress presence updates), runs the bounded loop, then stops the
registration in a finally block.

The heartbeat registry is deliberately separate from task ownership. Queue
lease renewal and fencing remain controlled by the queue/controller. The exact
process registration generation is also passed as a live guard into each worker
iteration and the controller's provider/persistence guard. If that generation
is superseded or its heartbeat is lost, the old process must stop before a new
provider call or result persistence. The registration generation is revalidated
inside the same `BEGIN IMMEDIATE` transaction that claims a task, closing the
check-to-claim race. A queue lease alone does not authorize an old process
incarnation to continue. The old process must never stop or mutate the
replacement registration.
Each process must create its own SQLite queue, run-store, approval-ledger, and
fleet connections. Use one local durable SQLite database file for this
single-host deployment; do not treat SQLite as a cross-host coordination
service.

## Global active-worker capacity

Pass `max_active_workers` to `run_registered_worker_loop` or `run_worker_fleet_dispatch` to enforce a shared active-worker ceiling across independent dispatcher instances using the same SQLite registry. Capacity is checked inside the same `BEGIN IMMEDIATE` transaction as registration, so competing local processes cannot both consume the final slot. Stale heartbeat records do not consume capacity; active fresh registrations do. This remains single-host SQLite coordination, not a distributed multi-host semaphore.

## Jittered idle polling

Bounded worker loops use capped exponential idle backoff with a small random
jitter by default (10%, configurable from 0% to 50%). This spreads idle polls
from workers that start together, reducing synchronized SQLite write/read
contention and provider-queue polling bursts. The configured backoff remains
capped before jitter; jitter only changes the individual sleep around that
base delay. Tests and deterministic deployments can inject a `jitter_source`
that returns a value from 0 to 1. This is a polling-load control, not a fairness
guarantee or a replacement for the global active-worker ceiling.
