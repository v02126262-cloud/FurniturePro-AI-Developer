# Linux worker process containment

## Current guarantee

The POSIX launcher creates a new session and process group. On Linux, the
trusted child installs `PR_SET_PDEATHSIG` before importing the worker runtime.
The signal handler kills the worker's original process group, and the launcher
also performs normal TERM/KILL escalation while it remains alive.

This is best-effort cleanup, not kernel-enforced process-tree containment.
A descendant can call `setpgid()` or `setsid()` and leave the original group.
The Linux regression tests intentionally demonstrate both escape paths. Do
not describe this backend as safe against an abrupt supervisor exit when
untrusted descendants can change process-group or session membership.

## Required strict-mode contract

A strict Linux backend must not silently fall back to process groups. It may
start a worker only when a host-provided cgroup v2 (or equivalent OS-owned
process-job) boundary is available and all of the following are true:

1. The supervisor creates a unique per-invocation cgroup below a delegated
   parent it controls. It retains authority to read the cgroup's membership and
   events and to invoke the kill operation.
2. The worker is placed into the cgroup before any worker runtime, provider,
   plugin, or task-controlled code can execute. A post-`Popen` parent-side
   write to `cgroup.procs` is insufficient: the child could fork before the
   write and leave descendants behind.
3. The trusted bootstrap may receive a narrowly scoped, already-open placement
   capability for its own initial PID. It must use it immediately and close it
   before importing the worker runtime. The worker must not receive the
   supervisor's kill capability or a writable cgroup filesystem.
4. The worker cannot write to `cgroup.procs` files for an ancestor, sibling,
   or other destination cgroup. A writable delegated subtree owned by the
   worker is not, by itself, a containment boundary.
5. The supervisor kills the complete cgroup tree on timeout, cancellation,
   abnormal exit, and supervisor recovery. It confirms the cgroup is no longer
   populated before releasing its resources. Cleanup errors are surfaced and
   must not be reported as successful containment.
6. If the required cgroup v2 files, permissions, host delegation, or kill
   semantics are absent, strict mode fails closed before launching the worker.
   A separate explicitly named best-effort mode may remain available for
   trusted workloads, but it must never be reported as strict containment.

## Bootstrap ordering

The preferred Linux launch design is a minimal trusted interpreter trampoline:
start Python in isolated/no-site mode, execute only a small fixed bootstrap,
move its own PID using the supervisor-provided placement capability, close
that capability, and only then import and invoke the fixed worker entry point.
The bootstrap must not evaluate task input or import application runtime code
before placement. The exact implementation must be tested on supported Linux
hosts; this design note is not evidence that the backend already exists.

The supervisor must create and open the cgroup controls before spawning the
trampoline. It should retain the cgroup directory/control handles itself. Do
not pass a path that the worker can reopen with broader permissions. The
worker's environment and argv must not contain credentials or arbitrary
cgroup paths.

## Required integration tests

Run real Linux tests on a host with delegated cgroup v2 support. Tests must
prove that:
- the worker is in its unique cgroup before the first runtime import;
- ordinary descendants, `setpgid(0, 0)` descendants, and `setsid()`
  descendants all remain in the cgroup;
- abrupt supervisor death is recovered by an independent owner/reaper that
  kills the cgroup;
- concurrent fork during kill does not leave a live process behind;
- the worker cannot migrate itself or a descendant to an ancestor or sibling;
- missing delegation, read-only controls, unsupported `cgroup.kill`, and
  malformed host configuration all fail closed;
- cleanup waits for the cgroup's populated state to reach zero and handles
  already-exited and zombie processes correctly.

Unit tests with mocked cgroup files are useful for parsing and error paths but
cannot substitute for these kernel integration tests.

## Kernel interface notes

The cgroup v2 interface exposes process membership through `cgroup.procs`,
population state through `cgroup.events`, and recursive forced termination
through `cgroup.kill` where supported by the host kernel. Membership writes
are permission- and hierarchy-constrained; delegation intentionally grants
specific write authority. The implementation must therefore validate actual
filesystem ownership/mode and host delegation rather than infer containment
from a directory existing.

References:
- Linux kernel cgroup v2 documentation:
  https://docs.kernel.org/admin-guide/cgroup-v2.html
- Linux `cgroups(7)` manual:
  https://man7.org/linux/man-pages/man7/cgroups.7.html

Status: design contract only. The repository's current POSIX launcher does not
yet implement this strict Linux backend.
