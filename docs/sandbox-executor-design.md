# Trusted sandbox executor — implementation contract

Status: a fake-adapter-tested supervisor and a POSIX subprocess adapter now exist. The adapter launches only an exact allowlist of absolute executables, uses an argument array with `shell=False`, a minimal environment, `stdin=DEVNULL`, closed inherited descriptors, and a new process session. It drains stdout/stderr concurrently and signals the process group on timeout or output overflow. A production Docker launcher with container-ID tracking, approval-to-launch orchestration, post-run audit integration, and guaranteed container cleanup is still not implemented.

## Security objective

Generated code must never run merely because a model proposed it or because a sandbox plan validates. Execution is permitted only after an explicit human decision bound to the exact staged file contents, command, image digest, mounts, and runtime limits.

## Required lifecycle

1. **PREPARE** — copy only `TaskSpec.allowed_paths` into a private temporary directory. Reject symlinks, hard links, special files, unlisted files, path traversal, and source mutation during copying.
2. **MANIFEST** — build the canonical Docker argv and content fingerprint from the staged copy. Show the complete command, image digest, writable paths, and limits to the reviewer.
3. **APPROVE** — persist an append-only `sandbox_execution` decision. The decision must bind to the exact manifest fingerprint. A rejection supersedes an earlier approval.
4. **HOST PREFLIGHT** — immediately before launch, revalidate the staged tree, verify the exact file-content digest, rebuild the Docker argv, and verify the latest approval again.
5. **DAEMON PREFLIGHT** — require a trusted rootless Docker daemon. Verify daemon identity and rootless mode; verify the exact immutable image digest is already present locally. Never pull images during a task. Fail closed if daemon mode or image identity cannot be established.
6. **RUN** — invoke only the canonical argv with the POSIX adapter and an argument array. Use a minimal allowlisted host environment, `stdin=DEVNULL`, bounded startup/overall timeouts, and a new process session. Never pass provider keys, Git credentials, home-directory secrets, Docker socket mounts, or unrelated environment variables into the container.
7. **SUPERVISE** — drain stdout and stderr concurrently without unbounded buffering. Enforce one aggregate byte budget, terminate on timeout or output overflow, kill the complete process group, wait for termination, and collect only bounded diagnostics. Track the container ID independently so a terminated Docker client cannot leave an orphan container.
8. **AUDIT** — after the container is stopped, require the exact original file set, reject symlinks/hard links/special files and oversized files, and verify that only approved writable files changed. Record exit code, timeout/output-limit status, bounded output, changed paths, and final content digest as an immutable run artifact.
9. **CLEANUP** — remove the container and private staging directory on every success, failure, timeout, cancellation, and exception path. Cleanup failure is a blocking security error, not a successful task result.

## Hard limits

The executor must enforce all limits independently of model output:

- Wall-clock deadline from the approved plan.
- Concurrent stdout/stderr draining with a combined output-byte ceiling.
- Exact approved workspace file count and total workspace byte ceiling.
- Per-file size ceiling and total staged/output size ceiling.
- Docker CPU, memory, swap, PID, file-descriptor, and temporary-filesystem limits.
- Network disabled; read-only root filesystem; only individually approved writable file mounts.
- Non-root container user, dropped capabilities, and no-new-privileges.
- No image pull, no shell wrapper, no automatic retries, and no fallback runtime.

A shell-free host launch does not prove that code inside the container cannot spawn subprocesses. The runtime must use a trusted minimal image and document the residual child-process capability; stricter denial requires an independently verified host/runtime control.

## TOCTOU and daemon boundary

Private staging reduces source-tree races but is not sufficient if another host process can modify the staged directory. The future launcher must keep the staging parent private to the trusted process, ensure no untrusted writer has access, retain the preparation session through approval and execution, and repeat content verification immediately before launch. The Docker daemon is part of the trusted computing base: a rootful or unverified daemon is a hard stop. Never mount the daemon socket into the workload.

## Failure semantics

- Missing or stale approval: do not launch.
- Changed staged content or changed manifest: invalidate approval and do not launch.
- Unknown daemon mode, image digest mismatch, or unavailable preloaded image: do not launch.
- Timeout, output overflow, process termination failure, or cleanup failure: mark the run blocked/failed; never report success.
- Post-run audit failure: reject the produced changes and preserve only bounded diagnostic evidence.
- No automatic Git commit, push, pull request, merge, or deployment.

## Test requirements before enabling execution

The POSIX adapter is covered with real, bounded local subprocess tests for argument-array execution, separate output capture, aggregate output limits, executable allowlisting, and environment allowlisting. CI does not launch Docker or execute model-generated code. Remaining integration tests must cover approval revocation, stale fingerprints, image mismatch, daemon rootless checks, timeouts, stdout/stderr floods, child-process cleanup, orphan-container cleanup, cancellation, cleanup exceptions, file-count/size overflow, symlink/hard-link replacement, immutable-file mutation, and exact writable-file acceptance.

A real Docker executor must remain opt-in and disabled by default until every required test passes and the operator explicitly enables it on a trusted host.
