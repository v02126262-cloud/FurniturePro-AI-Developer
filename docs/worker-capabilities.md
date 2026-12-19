# Worker capability matching

Tasks may optionally declare `required_capabilities` and `required_roles`.
Both fields are validated as lowercase ASCII labels and persisted with the
immutable task specification. A worker is configured with a
`WorkerCapabilityProfile`; the dispatcher's `worker_profiles` mapping must
provide exactly one profile for each worker ID.

Inside the queue's `BEGIN IMMEDIATE` transaction, eligible tasks are scanned
in FIFO order and only a task whose complete requirements are subsets of the
worker profile can be claimed. Incompatible tasks remain pending for another
worker. Tasks without requirements remain eligible to all workers.

Queue lease generations and fencing remain authoritative. Matching does not
bypass approvals, execute task content, or advance workflow phases.
