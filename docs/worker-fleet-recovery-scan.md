# Worker Fleet recovery scan

## Purpose

`inspect_worker_fleet_recovery()` is an explicit, operator-invoked, read-only
inspection primitive. It cross-checks the Docker create-intent journal, the
Docker recovery journal, and one bounded inventory from one operator-pinned
Docker daemon.

It is not a startup hook, scheduler, task resumer, or cleanup command.

## Invocation

Call the function from a trusted operator process after obtaining the exact
Docker socket path and expected daemon ID from the deployment's trusted
configuration. Do not discover the expected ID from the same untrusted socket
and then treat it as the operator's pin.

```python
import time

from orchestrator.docker_engine_probe import DockerEngineAPIProbe
from orchestrator.worker_fleet_recovery_scan import inspect_worker_fleet_recovery

# Load this exact ID from trusted operator/deployment configuration.
EXPECTED_DAEMON_ID = "replace-with-operator-pinned-daemon-id"
probe = DockerEngineAPIProbe("/run/user/1000/docker.sock")
report = inspect_worker_fleet_recovery(
    probe,
    create_intent_journal_path="/var/lib/furniturepro/create-intents.sqlite",
    recovery_journal_path="/var/lib/furniturepro/recovery.sqlite",
    expected_daemon_id=EXPECTED_DAEMON_ID,
    now_epoch=int(time.time()),
)
if report["ok"] is not True:
    raise RuntimeError(f"Recovery inspection failed: {report['reason']}")
```

The example paths and daemon ID are deployment placeholders. The caller must
supply the actual configured paths, trusted socket, pinned daemon ID, and
current UTC Unix timestamp.

## Safety contract

- Both SQLite journals are verified before inspection and re-verified after it.
- Create-intent projection reads use a separate SQLite `mode=ro` connection
  with `PRAGMA query_only=ON`.
- Journal enumeration and Docker inventory are bounded. If a bound would
  truncate the result, the scan fails closed.
- The Docker daemon ID is checked before and after the full inventory.
- Every listed container is inspected by canonical full ID.
- A container is associated with an execution only when all three labels match:
  managed marker `true`, namespace `worker-sandbox-v1`, and exact execution ID.
- The report does not bind intents, claim recovery leases, resume work, stop or
  remove containers, or authorize cleanup.
- A `bound_container_present` result means the exact ID and ownership labels
  were observed in this daemon inventory. The container state is reported
  separately; presence does not imply running, healthy, or durable liveness
  after the scan returns.

## Classifications

- `no_container_match`: pending/ambiguous intent has no matching owned container object in the daemon inventory.
- `container_present_unbound`: exactly one owned container object is present in the daemon inventory, but journal state
  remains pending/ambiguous; operator review is required.
- `multiple_containers_present`: more than one owned container object is present in the daemon inventory for the execution.
- `bound_container_present`: the recorded full ID is present in the daemon
  inventory and its ownership labels still match, regardless of its state.
- `bound_container_missing`: the recorded full ID is absent from the inventory.
- `bound_container_ownership_mismatch`: recorded ID exists but labels no longer
  prove the same application/namespace/execution ownership.
- `intent_daemon_mismatch`: journal intent is pinned to a different daemon.

Cross-journal disagreement is returned as a flag. Records present in one journal
but not the other are reported separately; absence is not automatically treated
as corruption because the journals represent different stages of the workflow.

## Remaining validation

The CI rootless Docker jobs use disposable real rootless daemons. They
exercise container create-before-journal-bind recovery,
start-before-supervisor-exit, and three concurrent create-intent workers
sharing one SQLite journal. A separate PID-limit probe checks both Docker's
stored `HostConfig.PidsLimit` and actual in-container cgroup enforcement by
observing `fork()` fail with `EAGAIN` at `pids.max=16`. If no applicable
delegated controller is exposed, the test reports `UNSUPPORTED`; that is not
evidence that PID limits are enforced.

A separate restart integration stops and restarts the isolated rootless
daemon against the same data root. It verifies stable daemon identity,
persistence of exact container IDs and ownership labels, durable reconciliation
of two pending create intents (one created, one started before restart), and
the unified read-only recovery scan's `bound_container_present` results.
Container state is reported separately; the test does not assume a running
container survives daemon restart.

Rootful-vs-rootless PID/cgroup parity, host-side cgroup placement, and strict
host process containment remain outstanding. These tests do not authorize
automatic recovery or cleanup.
