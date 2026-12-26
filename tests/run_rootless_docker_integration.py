"""Disposable rootless-Docker lifecycle and create-intent crash-recovery test.

This test is permitted to mutate only the isolated daemon started by this CI job.
Every created container is tracked by its exact full ID and three ownership
labels; cleanup refuses to act if daemon identity or labels differ.
"""
from __future__ import annotations

import os
import subprocess
import sys
import tempfile
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from orchestrator.docker_create_intent_journal import SQLiteDockerCreateIntentJournal
from orchestrator.docker_create_intent_reconciliation import reconcile_docker_create_intent
from orchestrator.docker_engine_probe import DockerEngineAPIProbe
from orchestrator.docker_orphan_reconciliation import (
    APP_LABEL, APP_NAMESPACE, EXECUTION_LABEL, NAMESPACE_LABEL,
)


_CRASH_AFTER_CREATE = 73
_CRASH_AFTER_START = 74


def _docker(*args: str, timeout: int = 60) -> str:
    completed = subprocess.run(
        ["docker", *args], check=True, capture_output=True, text=True, timeout=timeout,
    )
    return completed.stdout.strip()


def _crash_worker(argv: list[str]) -> int:
    mode = argv[0]
    if mode == "create":
        _, db_path, daemon_id, execution_id, image = argv
        with SQLiteDockerCreateIntentJournal(db_path) as journal:
            journal.begin_create(execution_id, daemon_id, 1, now_epoch=int(time.time()))
            container_id = _docker(
                "create",
                "--network=none",
                "--restart=no",
                "--label", f"{APP_LABEL}=true",
                "--label", f"{NAMESPACE_LABEL}={APP_NAMESPACE}",
                "--label", f"{EXECUTION_LABEL}={execution_id}",
                image,
                "sleep", "3600",
            )
        # Simulate abrupt supervisor death after Docker accepted create but
        # before the full container ID was durably bound into the journal.
        os.write(1, (container_id + "\n").encode("ascii"))
        os._exit(_CRASH_AFTER_CREATE)
    if mode == "start":
        _, container_id = argv
        _docker("start", container_id)
        # Simulate abrupt supervisor death after start; daemon-owned workload
        # must remain observable even though its initiating process is gone.
        os._exit(_CRASH_AFTER_START)
    raise SystemExit("unknown crash-worker mode")


def _run_crash_worker(*args: str, expected_exit: int) -> str:
    completed = subprocess.run(
        [sys.executable, str(Path(__file__).resolve()), *args],
        capture_output=True, text=True, timeout=90,
    )
    if completed.returncode != expected_exit:
        raise RuntimeError(
            f"Crash worker returned {completed.returncode}, expected {expected_exit}; "
            f"stdout={completed.stdout[-1000:]!r}, stderr={completed.stderr[-2000:]!r}"
        )
    return completed.stdout.strip()


def main() -> int:
    if os.name != "posix" or not hasattr(os, "getuid") or os.getuid() == 0:
        raise SystemExit("Lifecycle integration requires a non-root POSIX runner.")
    endpoint = os.environ.get("DOCKER_HOST", "")
    if not endpoint.startswith("unix:///"):
        raise SystemExit("DOCKER_HOST must identify the isolated rootless Unix socket.")
    socket_path = endpoint[len("unix://"):]
    probe = DockerEngineAPIProbe(socket_path, timeout=3.0)

    last_error = None
    for _ in range(45):
        try:
            if probe.ping() == "OK":
                break
        except Exception as exc:
            last_error = exc
            time.sleep(1)
    else:
        raise RuntimeError(f"Rootless daemon did not become ready: {last_error!r}")

    daemon_info = probe.daemon_info()
    daemon_id = daemon_info.get("ID")
    security_options = daemon_info.get("SecurityOptions", [])
    if not isinstance(daemon_id, str) or not daemon_id:
        raise RuntimeError("Rootless daemon did not provide a stable ID.")
    if not isinstance(security_options, list) or not any(
        "rootless" in str(item).lower() for item in security_options
    ):
        raise RuntimeError("The selected Docker daemon is not rootless.")

    image = "busybox:1.36"
    _docker("pull", image, timeout=180)
    execution_id = "ci-" + uuid.uuid4().hex
    owned_containers: list[tuple[str, str]] = []

    with tempfile.TemporaryDirectory(prefix="worker-fleet-rootless-") as temp_dir:
        db_path = str(Path(temp_dir) / "create-intents.sqlite")
        try:
            output = _run_crash_worker(
                "create", db_path, daemon_id, execution_id, image,
                expected_exit=_CRASH_AFTER_CREATE,
            )
            candidate = output.splitlines()[-1] if output else ""
            if len(candidate) != 64 or any(ch not in "0123456789abcdef" for ch in candidate):
                raise RuntimeError("Crash worker did not return a canonical full container ID.")
            container_id = candidate
            owned_containers.append((container_id, execution_id))

            with SQLiteDockerCreateIntentJournal(db_path) as journal:
                pending = journal.get(execution_id)
                if pending.state != "pending" or pending.container_id is not None:
                    raise RuntimeError("Create crash did not leave the expected pending intent.")
                result = reconcile_docker_create_intent(
                    probe, journal, execution_id, now_epoch=int(time.time()),
                )
                if result.status != "bound" or result.bound_container_id != container_id:
                    raise RuntimeError(f"Unique exact-label reconciliation failed: {result!r}")
                if journal.get(execution_id).state != "bound":
                    raise RuntimeError("Reconciliation did not durably bind the exact full ID.")

            _run_crash_worker("start", container_id, expected_exit=_CRASH_AFTER_START)
            inspected = probe.inspect_container(container_id)
            state = inspected.get("State")
            if not isinstance(state, dict) or state.get("Status") != "running":
                raise RuntimeError(f"Container did not remain running after supervisor exit: {state!r}")
            labels = inspected.get("Config", {}).get("Labels", {})
            expected_labels = {
                APP_LABEL: "true",
                NAMESPACE_LABEL: APP_NAMESPACE,
                EXECUTION_LABEL: execution_id,
            }
            if any(labels.get(key) != value for key, value in expected_labels.items()):
                raise RuntimeError("Post-crash container ownership labels changed.")

            # Exercise simultaneous independent supervisors sharing one durable
            # SQLite journal and one daemon. Each process writes its own intent,
            # creates one uniquely labelled container, then exits before binding.
            concurrent_execution_ids = ["ci-" + uuid.uuid4().hex for _ in range(3)]
            concurrent_results: list[tuple[str, str]] = []
            failures: list[str] = []
            with ThreadPoolExecutor(max_workers=3) as executor:
                futures = [
                    executor.submit(
                        _run_crash_worker, "create", db_path, daemon_id, concurrent_id, image,
                        expected_exit=_CRASH_AFTER_CREATE,
                    )
                    for concurrent_id in concurrent_execution_ids
                ]
                for concurrent_id, future in zip(concurrent_execution_ids, futures):
                    try:
                        output = future.result()
                        candidate = output.splitlines()[-1] if output else ""
                        if len(candidate) != 64 or any(ch not in "0123456789abcdef" for ch in candidate):
                            raise RuntimeError("Concurrent crash worker returned a non-canonical full ID.")
                        concurrent_results.append((concurrent_id, candidate))
                        owned_containers.append((candidate, concurrent_id))
                    except Exception as exc:
                        failures.append(f"{concurrent_id}: {type(exc).__name__}: {exc}")
            if failures:
                raise RuntimeError("Concurrent create workers failed: " + "; ".join(failures))
            if len({item[1] for item in concurrent_results}) != len(concurrent_results):
                raise RuntimeError("Concurrent create workers returned duplicate container IDs.")

            for concurrent_id, concurrent_container_id in concurrent_results:
                with SQLiteDockerCreateIntentJournal(db_path) as journal:
                    pending = journal.get(concurrent_id)
                    if pending.state != "pending" or pending.container_id is not None:
                        raise RuntimeError("Concurrent create crash did not leave a pending intent.")
                    result = reconcile_docker_create_intent(
                        probe, journal, concurrent_id, now_epoch=int(time.time()),
                    )
                    if (
                        result.status != "bound"
                        or result.bound_container_id != concurrent_container_id
                    ):
                        raise RuntimeError(
                            f"Concurrent exact-label reconciliation failed for {concurrent_id}: {result!r}"
                        )
                    if journal.get(concurrent_id).container_id != concurrent_container_id:
                        raise RuntimeError("Concurrent intent was bound to another worker's container.")

            # Verify actual cgroup PID enforcement, not merely Docker's stored
            # HostConfig value. Python can catch fork(EAGAIN) without the shell
            # itself terminating when the cgroup reaches its process limit.
            pids_image = "python:3.12-alpine"
            _docker("pull", pids_image, timeout=180)
            pids_execution_id = "ci-" + uuid.uuid4().hex
            pids_probe = "\n".join((
                "import errno, os, signal, time",
                "limit_path = '/sys/fs/cgroup/pids.max'",
                "current_path = '/sys/fs/cgroup/pids.current'",
                "if not os.path.isfile(limit_path) or not os.access(limit_path, os.R_OK):",
                " print('ROOTLESS_DOCKER_PIDS_LIMIT_UNSUPPORTED reason=no-readable-pids-controller'); raise SystemExit(0)",
                "with open(limit_path, encoding='ascii') as stream: raw_limit = stream.read().strip()",
                "try: limit = int(raw_limit)",
                "except ValueError:",
                " print('ROOTLESS_DOCKER_PIDS_LIMIT_UNSUPPORTED reason=unlimited-or-invalid-controller'); raise SystemExit(0)",
                "if not 1 <= limit <= 16:",
                " print(f'ROOTLESS_DOCKER_PIDS_LIMIT_UNSUPPORTED reason=effective-limit-outside-request limit={limit}'); raise SystemExit(0)",
                "children = []",
                "while len(children) < 40:",
                " try: child = os.fork()",
                " except OSError as exc:",
                "  if exc.errno == errno.EAGAIN: break",
                "  raise",
                " if child == 0:",
                "  while True: time.sleep(60)",
                " children.append(child)",
                "with open(current_path, encoding='ascii') as stream: current = int(stream.read().strip())",
                "print(f'ROOTLESS_DOCKER_PIDS_LIMIT_OBSERVED requested=16 effective={limit} spawned={len(children)} current={current}', flush=True)",
                "for child in children:",
                " try: os.kill(child, signal.SIGKILL)",
                " except ProcessLookupError: pass",
                "for child in children: os.waitpid(child, 0)",
                "if len(children) >= 40 or current != limit: raise SystemExit(3)",
            ))
            pids_container_id = _docker(
                "create",
                "--network=none",
                "--restart=no",
                "--pids-limit=16",
                "--label", f"{APP_LABEL}=true",
                "--label", f"{NAMESPACE_LABEL}={APP_NAMESPACE}",
                "--label", f"{EXECUTION_LABEL}={pids_execution_id}",
                pids_image,
                "python3", "-c", pids_probe,
            )
            if len(pids_container_id) != 64 or any(
                ch not in "0123456789abcdef" for ch in pids_container_id
            ):
                raise RuntimeError("PID-limit test did not return a canonical full container ID.")
            owned_containers.append((pids_container_id, pids_execution_id))
            pids_inspect = probe.inspect_container(pids_container_id)
            pids_host_config = pids_inspect.get("HostConfig")
            if not isinstance(pids_host_config, dict) or pids_host_config.get("PidsLimit") != 16:
                raise RuntimeError("Docker did not preserve the requested PID limit in HostConfig.")
            pids_run = subprocess.run(
                ["docker", "start", "--attach", pids_container_id],
                capture_output=True, text=True, timeout=90, check=False,
            )
            pids_output = pids_run.stdout + pids_run.stderr
            if pids_run.returncode != 0:
                raise RuntimeError(
                    f"PID-limit workload exited {pids_run.returncode}: {pids_output[-2000:]!r}"
                )
            if (
                "ROOTLESS_DOCKER_PIDS_LIMIT_OBSERVED" in pids_output
                or "ROOTLESS_DOCKER_PIDS_LIMIT_UNSUPPORTED" in pids_output
            ):
                print(pids_output.strip())
            else:
                raise RuntimeError(
                    "PID-limit workload neither demonstrated enforcement nor reported an unsupported controller: "
                    + repr(pids_output[-1000:])
                )

            print(
                "ROOTLESS_DOCKER_CRASH_RECOVERY_PASS "
                f"engine={probe.daemon_version().get('Version')} "
                "scenarios=create-before-bind,start-before-supervisor-exit,concurrent-create-3 "
                "network=none daemon=rootless"
            )
        finally:
            # Never enumerate or clean generic orphans. Only remove exact full
            # IDs created by this invocation, after daemon and all three labels
            # independently prove ownership. If proof fails, leave them untouched.
            for owned_id, owned_execution_id in reversed(owned_containers):
                current_daemon = probe.daemon_info().get("ID")
                if current_daemon != daemon_id:
                    raise RuntimeError("Refusing test cleanup: Docker daemon identity changed.")
                current = probe.inspect_container_if_present(owned_id)
                if current is not None:
                    labels = current.get("Config", {}).get("Labels", {})
                    expected_labels = {
                        APP_LABEL: "true",
                        NAMESPACE_LABEL: APP_NAMESPACE,
                        EXECUTION_LABEL: owned_execution_id,
                    }
                    if (
                        current.get("Id") != owned_id
                        or any(labels.get(key) != value for key, value in expected_labels.items())
                    ):
                        raise RuntimeError("Refusing test cleanup: exact container ownership was not proven.")
                    _docker("rm", "--force", owned_id)
                    if probe.inspect_container_if_present(owned_id) is not None:
                        raise RuntimeError("Test-owned container remained after exact-ID cleanup.")

    return 0


if __name__ == "__main__":
    if len(sys.argv) > 1 and sys.argv[1] in {"create", "start"}:
        sys.exit(_crash_worker(sys.argv[1:]))
    # The worker mode is invoked by this file itself; keeping dispatch explicit
    # prevents accidental execution of helper logic on normal CI invocation.
    sys.exit(main())
