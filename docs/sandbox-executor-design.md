# Trusted sandbox executor — implementation contract

Status: bounded process supervision, a POSIX subprocess adapter, an explicit Docker container lifecycle controller, and a read-only orphan reconciliation planner are implemented. The pinned-socket Engine API adapter now supports bounded container listing and full-ID inspection through GET-only endpoints. The Docker lifecycle uses `create → start → wait → logs → remove`; it captures and validates the container ID, stops a running container after timeout or intermediate failure, and treats removal failure as a hard execution error. Unit tests use a fake backend. The CLI backend is covered by mocked adapter tests, including `run`→`create` argument conversion and bounded partial-log handling. New containers carry application-managed, namespace, and execution-ID labels. Orphan reconciliation is currently a pure dry-run planner: it requires the pinned daemon identity, exact ownership labels, unique execution IDs, stopped state, and a stale-age threshold; it produces no delete/stop actions. The live inventory-to-plan adapter now reads the daemon ID, lists at most 100 containers, inspects each exact full ID, and builds candidates from inspect labels/state/creation time; malformed or mismatched responses abort the plan. It has not been exercised against a real Docker daemon in CI or on an operator host; current integration tests use a fake Engine API probe. A separate SQLite recovery journal now provides unique idempotency keys, exclusive expiring reservations with generation fencing, and append-only event history; the reconciliation journal bridge records candidate and rejection evidence with a stable plan fingerprint, and replays are skipped after terminal audit. A completed journal record means audit persistence only, never cleanup. Event payloads are capped at 16 KiB. A separate read-only verifier checks SQLite integrity, generation fencing history, terminal-state evidence, event identities, JSON payloads, and bounded row counts; it reports corruption without attempting repair. A read-only crash recovery coordinator now verifies the journal before and after inspection, classifies active/expired leases and terminal executions, and emits bounded operator recommendations; it fails closed on corruption or concurrent journal changes and never resumes work or calls Docker. A separate read-only task-queue recovery inspector validates SQLite integrity, task contracts, lease/status coherence, bounded event history, and orphan events; it classifies pending, active, expired, and terminal tasks without claiming or dispatching them.

## Mandatory caller-side gates

The lifecycle controller is an execution primitive, not an authorization engine. Before calling it, a trusted caller must revalidate the exact staged file-content digest, rebuild the canonical Docker argv, verify the latest non-revoked human approval against the manifest fingerprint, and repeat rootless daemon identity plus immutable preloaded image preflight. A boolean supplied by a model is not an approval. No agent may call the lifecycle controller directly.

## Lifecycle

1. **PREPARE** — copy only `TaskSpec.allowed_paths` into a private temporary directory. Reject symlinks, hard links, special files, unlisted files, path traversal, and source mutation during copying.
2. **MANIFEST** — build canonical Docker argv and content fingerprint from staged files. Present the command, image digest, writable paths, and limits to the reviewer.
3. **APPROVE** — persist an append-only human decision bound to the exact manifest fingerprint. A rejection supersedes an earlier approval.
4. **HOST PREFLIGHT** — revalidate staged content, rebuild argv, and verify latest approval immediately before launch.
5. **DAEMON PREFLIGHT** — require the operator-pinned rootless Docker daemon and exact immutable image digest already present locally. Never pull images.
6. **CREATE** — convert the canonical `docker run` argv to `docker create`, omitting auto-remove so the controller retains the container ID.
7. **START / WAIT** — start the exact ID and wait only within the remaining approved wall-clock budget. No retries.
8. **TIMEOUT / FAILURE** — stop the container when it may still be running. A timeout is a failed run, never a successful partial result.
9. **LOGS** — collect logs only after wait has confirmed container exit, with a strict output ceiling.
10. **REMOVE** — force-remove the exact captured container ID in every post-create path. Failure to confirm removal raises a hard cleanup error and blocks acceptance.
11. **AUDIT** — verify the original file set, reject symlinks/hard links/special files and oversized files, and accept only approved writable file changes.
12. **CLEANUP** — remove the private staging directory on every success, failure, timeout, cancellation, and exception path.

## Runtime hardening

The invocation builder enforces network disabled, read-only root filesystem, dropped capabilities, no-new-privileges, non-root UID, CPU/memory/PID/file-size/file-descriptor limits, no image pulls, and individually approved writable file mounts. Host process launch uses argument arrays, `shell=False`, minimal environment, `stdin=DEVNULL`, closed descriptors, and a new process session. The Docker daemon remains in the trusted computing base; never mount its socket into the workload.

## Remaining production gates

The CLI lifecycle adapter still requires integration testing against a real, operator-controlled rootless Docker daemon. Before enabling agent-triggered execution, add and verify the full approval/session/audit orchestration, daemon identity recheck immediately before create, a separately approved cleanup workflow built on the dry-run reconciliation plan, cancellation handling, and cleanup confirmation. Recovery journal data must be included in the future shared transactional persistence boundary before multi-runner deployment. CI does not launch Docker or execute model-generated code.

No automatic Git commit, push, pull request, merge, or deployment is permitted. Real Docker execution remains disabled by default until the operator explicitly enables it on a trusted host.
