# Linux worker descendant-containment design

## Current guarantees

The fixed Linux Worker installs `PR_SET_PDEATHSIG(SIGUSR1)` before importing
its runtime. The parent PID and exact spawning-thread identity are checked
before and after `prctl`, so a parent or spawning thread that exits during
bootstrap causes the Worker to fail closed. The signal is tied to the thread
that created the Worker and is not inherited by descendants. Its handler sends
`SIGKILL` to the Worker's isolated process group, which also terminates ordinary
same-group descendants that do not deliberately escape into another session or
process group.

The POSIX launcher also creates a dedicated session/process group. While the
supervisor is alive, its timeout, cancellation, and error paths can terminate
that group. If the supervisor disappears abruptly, the kernel delivers the configured
parent-death signal to the direct Worker when its spawning thread exits. The
Worker's signal handler then kills its isolated process group, including
ordinary same-group descendants. A real Linux test verifies that both the
Worker and a same-group grandchild stop after supervisor exit. This is still
not a complete process-tree boundary: a descendant that deliberately creates
a new session or process group can escape, and descendants do not inherit the
Worker's parent-death signal themselves.

These are lifecycle controls, not a sandbox. No arbitrary code execution is
enabled by this worker profile.

## Verified limitation and cgroup preflight

The Linux test suite now includes an adversarial case in which a worker starts
a descendant in a new session before its spawning parent exits. The worker's
parent-death handler kills the worker's own process group, but the deliberately
escaped session remains alive. The test verifies that limitation and then
terminates only the exact test-owned escaped process group. This is a passing
boundary test, not a containment success.

`orchestrator.linux_cgroup_v2.inspect_delegated_cgroup_v2()` provides a
read-only capability preflight. It resolves the current unified cgroup against
the visible cgroup2 mount, inspects controller availability, subtree control,
write permissions, and `cgroup.kill`. Its `delegated_candidate` result is
only a candidate: `containment_established` is always false because the
preflight does not create an owned child cgroup, move a process, or verify
`cgroup.kill` against a real test workload. Missing or ambiguous metadata
fails closed. No process-group fallback is described as equivalent.

## Candidate designs

### A. Dedicated guardian process

A small trusted guardian becomes the direct parent of the Worker. It creates
the Worker in a separate session/process group and retains a control pipe from
the supervisor. The guardian watches both the control pipe and Worker exit:

1. Normal completion: reap the Worker and return its bounded result/status.
2. Supervisor crash: control-pipe EOF causes the guardian to send SIGTERM to
   the Worker process group, wait a bounded grace period, then send SIGKILL.
3. Worker crash: guardian reaps it and reports a non-zero outcome.
4. Guardian crash: the Worker direct-child PDEATHSIG kills the Worker itself,
   but descendants may remain. This is still not an OS-enforced tree boundary.

The guardian must remain outside the Worker process group so that its cleanup
signal does not kill the guardian. The parent-side adapter must treat guardian
EOF/exit as the cleanup protocol rather than immediately killing the guardian
process group. The guardian must not execute model-generated code or accept
untrusted commands.

Advantages: works without root when ordinary process-group operations are
available; can clean up descendants that remain in the Worker process group
after supervisor death.

Limitations: a descendant that deliberately calls setsid/setpgid can escape;
guardian failure can still orphan descendants; parent-side timeout and
shutdown semantics need a dedicated adapter and careful acknowledgement.

### B. Delegated cgroup v2 / systemd scope

A deployment manager places the Worker and all descendants in a dedicated
cgroup and owns its lifecycle. Where a delegated cgroup v2 subtree is writable,
the manager can use the kernel's cgroup process controls, including
`cgroup.kill`, to terminate the entire cgroup. A systemd-managed transient
scope can provide an external lifecycle owner where the service environment
supports it.

Advantages: stronger process-tree containment than a process group; does not
depend on every descendant remaining in one POSIX process group.

Limitations: requires cgroup v2 and delegated permissions or a cooperating
systemd manager; not portable to arbitrary CI runners, containers, or
unprivileged hosting environments. Availability must be detected explicitly;
there must be no silent fallback that claims equivalent guarantees.

## Proposed implementation order

1. Keep the current direct-worker PDEATHSIG guard and process-group cleanup.
2. Implement the guardian as an optional Linux backend with a dedicated
   protocol and explicit bounded shutdown acknowledgement.
3. Keep cgroup/systemd containment as a separate deployment backend selected
   only after a capability preflight proves that the requested cgroup is
   delegated and writable.
4. Never label process-group or guardian mode as a hostile-code sandbox.
   Require cgroup or a stronger external isolation boundary before claiming
   containment against descendants that can create new sessions.

## Required tests before enabling guardian mode

- Supervisor exits abruptly after Worker and same-group grandchild start: the
  parent-death handler must kill both; verify bounded disappearance.
- Supervisor exits before guardian starts Worker: no orphan Worker is created.
- Supervisor closes the control pipe during bootstrap: guardian fails closed.
- Worker exits normally: guardian reaps it and does not kill unrelated groups.
- Worker forks a same-group grandchild and exits: guardian still kills/reaps the
  remaining group.
- Guardian receives SIGTERM: it completes bounded group cleanup before exit.
- Guardian is killed with SIGKILL: document and test the remaining limitation;
  do not assert that guardian-mediated cleanup is automatic.
- Descendant creates a new session: demonstrate that guardian/process-group
  mode cannot contain it; this remains a cgroup requirement.
- Repeated start/stop/crash cycles: no leaked processes, descriptors, reader
  threads, or stale PID/PGID reuse.
- Exercise races between pipe EOF, normal Worker exit, and timeout escalation.

## Decision

Do not replace the current launcher with an untested guardian in this change.
The direct Worker parent-death guard is a useful, tested improvement. Guardian
mode requires a distinct adapter lifecycle and adversarial process tests; it
must be delivered as a separate feature. Cgroup mode remains optional and
deployment-dependent. Until one of these stronger boundaries is available, the supported
statement is limited to direct Worker death plus cleanup of ordinary
descendants that remain in its isolated process group. Descendants that create
a new session or process group are outside this guarantee.
