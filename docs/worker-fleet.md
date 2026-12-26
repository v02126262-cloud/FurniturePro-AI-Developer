# Registered worker loop

Use `run_registered_worker_loop` to combine the bounded worker loop with a
durable process-presence registration. It registers a worker ID, starts a
background heartbeat using a separate SQLite connection (so long provider
calls do not suppress presence updates), runs the bounded loop, then stops the
registration in a finally block.

The heartbeat registry is deliberately separate from task ownership. Queue
lease renewal and fencing remain controlled by the queue/controller. If the
presence heartbeat is lost, the registered loop fails closed; it does not
claim the task lease is still valid, and it does not complete or advance tasks.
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

## Cooperative dispatcher cancellation

`run_worker_fleet_dispatch` accepts an optional `should_stop` callback and
passes it to each registered worker loop. A shared thread-safe cancellation
source (for example, an event's `is_set` method) lets the supervisor request
that every worker stop before its next queue iteration. The callback must
return an actual boolean; invalid values fail closed. Each worker stops its
heartbeat and durable fleet registration in its existing `finally` path, and
the dispatcher closes each worker's independently owned runtime.

This is a cooperative boundary, not forced interruption of an in-flight
provider call. A process-level supervisor remains responsible for enforcing
the hard wall-clock deadline and terminating the complete worker process group.
A task interrupted mid-call retains its lease until normal expiry/reclaim; the
provider request journal and recovery inspection must be checked before any
subsequent dispatch. Cancellation never requeues an ambiguous provider request.
