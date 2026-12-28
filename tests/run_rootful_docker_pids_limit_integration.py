"""Verify kernel-enforced PID limits with the runner's disposable rootful Docker daemon."""
from __future__ import annotations

import json
import os
import subprocess
import sys
import uuid
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from orchestrator.docker_orphan_reconciliation import (
    APP_LABEL, APP_NAMESPACE, EXECUTION_LABEL, NAMESPACE_LABEL,
)


def _docker(*args: str, timeout: int = 60, check: bool = True) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ["docker", *args], capture_output=True, text=True, timeout=timeout, check=check,
    )


def _daemon_info() -> dict[str, object]:
    completed = _docker("info", "--format", "{{json .}}")
    try:
        info = json.loads(completed.stdout)
    except json.JSONDecodeError as exc:
        raise RuntimeError("Docker info did not return valid JSON.") from exc
    if not isinstance(info, dict):
        raise RuntimeError("Docker info response must be an object.")
    daemon_id = info.get("ID")
    security_options = info.get("SecurityOptions", [])
    if not isinstance(daemon_id, str) or not daemon_id:
        raise RuntimeError("Rootful Docker daemon did not provide a stable ID.")
    if not isinstance(security_options, list) or any(
        "rootless" in str(item).lower() for item in security_options
    ):
        raise RuntimeError("This job requires the runner's rootful Docker daemon.")
    return info


def _inspect(container_id: str) -> dict[str, object]:
    completed = _docker("inspect", container_id)
    try:
        payload = json.loads(completed.stdout)
    except json.JSONDecodeError as exc:
        raise RuntimeError("Docker inspect did not return valid JSON.") from exc
    if not isinstance(payload, list) or len(payload) != 1 or not isinstance(payload[0], dict):
        raise RuntimeError("Docker inspect did not return exactly one container object.")
    item = payload[0]
    if item.get("Id") != container_id:
        raise RuntimeError("Docker inspect returned a different container ID.")
    return item


def _assert_ownership(item: dict[str, object], container_id: str, execution_id: str) -> None:
    config = item.get("Config")
    labels = config.get("Labels") if isinstance(config, dict) else None
    expected = {
        APP_LABEL: "true",
        NAMESPACE_LABEL: APP_NAMESPACE,
        EXECUTION_LABEL: execution_id,
    }
    if not isinstance(labels, dict) or any(labels.get(key) != value for key, value in expected.items()):
        raise RuntimeError("Rootful test container ownership labels do not match.")
    if item.get("Id") != container_id:
        raise RuntimeError("Rootful test container ID changed.")


def main() -> int:
    if os.name != "posix" or not hasattr(os, "getuid") or os.getuid() == 0:
        raise SystemExit("Rootful PID-limit integration requires the non-root CI runner user.")
    initial_info = _daemon_info()
    daemon_id = str(initial_info["ID"])
    engine_version = initial_info.get("ServerVersion", "unknown")
    image = "python:3.12-alpine"
    _docker("pull", image, timeout=180)
    execution_id = "ci-" + uuid.uuid4().hex
    container_id: str | None = None

    # A finite cgroup v2 pids.max of exactly 16 plus fork(EAGAIN) at
    # pids.current=16 proves kernel enforcement, not merely HostConfig storage.
    pids_probe = "\n".join((
        "import errno, os, signal, time",
        "limit_path = '/sys/fs/cgroup/pids.max'",
        "current_path = '/sys/fs/cgroup/pids.current'",
        "if not os.path.isfile(limit_path) or not os.access(limit_path, os.R_OK):",
        " print('ROOTFUL_DOCKER_PIDS_LIMIT_UNSUPPORTED reason=no-readable-pids-controller'); raise SystemExit(4)",
        "with open(limit_path, encoding='ascii') as stream: raw_limit = stream.read().strip()",
        "try: limit = int(raw_limit)",
        "except ValueError:",
        " print('ROOTFUL_DOCKER_PIDS_LIMIT_UNSUPPORTED reason=unlimited-or-invalid-controller'); raise SystemExit(4)",
        "if limit != 16:",
        " print(f'ROOTFUL_DOCKER_PIDS_LIMIT_UNSUPPORTED reason=controller-limit-not-applied limit={limit}'); raise SystemExit(4)",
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
        "print(f'ROOTFUL_DOCKER_PIDS_LIMIT_OBSERVED requested=16 effective={limit} spawned={len(children)} current={current}', flush=True)",
        "for child in children:",
        " try: os.kill(child, signal.SIGKILL)",
        " except ProcessLookupError: pass",
        "for child in children: os.waitpid(child, 0)",
        "if len(children) >= 40 or current != limit: raise SystemExit(3)",
    ))

    try:
        created = _docker(
            "create",
            "--network=none",
            "--restart=no",
            "--pids-limit=16",
            "--label", f"{APP_LABEL}=true",
            "--label", f"{NAMESPACE_LABEL}={APP_NAMESPACE}",
            "--label", f"{EXECUTION_LABEL}={execution_id}",
            image,
            "python3", "-c", pids_probe,
        )
        container_id = created.stdout.strip()
        if len(container_id) != 64 or any(ch not in "0123456789abcdef" for ch in container_id):
            raise RuntimeError("Rootful PID-limit test did not return a canonical full container ID.")

        before = _inspect(container_id)
        _assert_ownership(before, container_id, execution_id)
        host_config = before.get("HostConfig")
        if not isinstance(host_config, dict) or host_config.get("PidsLimit") != 16:
            raise RuntimeError("Rootful Docker did not preserve HostConfig.PidsLimit=16.")

        started = _docker("start", "--attach", container_id, timeout=90, check=False)
        output = started.stdout + started.stderr
        if started.returncode != 0:
            raise RuntimeError(
                f"Rootful PID-limit workload exited {started.returncode}: {output[-2000:]!r}"
            )
        if "ROOTFUL_DOCKER_PIDS_LIMIT_OBSERVED" not in output:
            raise RuntimeError(
                "Rootful Docker did not demonstrate actual cgroup PID enforcement: "
                + repr(output[-2000:])
            )

        if _daemon_info().get("ID") != daemon_id:
            raise RuntimeError("Rootful Docker daemon identity changed during the test.")
        after = _inspect(container_id)
        _assert_ownership(after, container_id, execution_id)
        print(
            "ROOTFUL_DOCKER_PIDS_LIMIT_PASS "
            f"engine={engine_version} pids.max=16 fork_eagain=true network=none"
        )
    finally:
        if container_id is not None:
            current_info = _daemon_info()
            if current_info.get("ID") != daemon_id:
                raise RuntimeError("Refusing rootful test cleanup: daemon identity changed.")
            current = _inspect(container_id)
            _assert_ownership(current, container_id, execution_id)
            _docker("rm", "--force", container_id)
            missing = _docker("inspect", container_id, check=False)
            if missing.returncode == 0:
                raise RuntimeError("Rootful test-owned container remained after exact-ID cleanup.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
