"""Disposable rootless Docker daemon-restart recovery integration.

The test owns one fresh rootless daemon process group, two exact labelled
containers, and two SQLite journal files. It restarts only that daemon and
never enumerates or mutates unrelated containers.
"""
from __future__ import annotations

import os
import signal
import subprocess
import sys
import tempfile
import time
import uuid
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from orchestrator.docker_create_intent_journal import SQLiteDockerCreateIntentJournal
from orchestrator.docker_create_intent_reconciliation import reconcile_docker_create_intent
from orchestrator.docker_engine_probe import DockerEngineAPIProbe
from orchestrator.docker_orphan_reconciliation import (
    APP_LABEL, APP_NAMESPACE, EXECUTION_LABEL, NAMESPACE_LABEL,
)
from orchestrator.execution_recovery_journal import SQLiteDockerRecoveryJournal
from orchestrator.worker_fleet_recovery_scan import inspect_worker_fleet_recovery

_DAEMON_ARGS = (
    "dockerd-rootless.sh",
    "--experimental",
    "--storage-driver=vfs",
    "--iptables=false",
    "--bridge=none",
    "--ip-forward=false",
    "--ip-masq=false",
)


def _docker(*args: str, timeout: int = 60) -> str:
    completed = subprocess.run(
        ["docker", *args], check=True, capture_output=True, text=True, timeout=timeout,
    )
    return completed.stdout.strip()


class RootlessDaemon:
    def __init__(self, log_path: Path) -> None:
        self.log_path = log_path
        self.process: subprocess.Popen[bytes] | None = None
        self.log_handle = None

    def start(self, probe: DockerEngineAPIProbe) -> dict[str, object]:
        if self.process is not None and self.process.poll() is None:
            raise RuntimeError("Refusing to start a second rootless daemon over a live process.")
        self.log_handle = self.log_path.open("ab")
        self.process = subprocess.Popen(
            list(_DAEMON_ARGS),
            stdin=subprocess.DEVNULL,
            stdout=self.log_handle,
            stderr=subprocess.STDOUT,
            close_fds=True,
            start_new_session=True,
        )
        last_error: Exception | None = None
        for _ in range(60):
            try:
                if probe.ping() == "OK":
                    info = probe.daemon_info()
                    daemon_id = info.get("ID")
                    security_options = info.get("SecurityOptions", [])
                    if not isinstance(daemon_id, str) or not daemon_id:
                        raise RuntimeError("Rootless daemon did not provide a stable ID.")
                    if not isinstance(security_options, list) or not any(
                        "rootless" in str(item).lower() for item in security_options
                    ):
                        raise RuntimeError("The restarted daemon is not rootless.")
                    return dict(info)
            except Exception as exc:
                last_error = exc
            if self.process.poll() is not None:
                break
            time.sleep(1)
        log_tail = self.log_path.read_text(encoding="utf-8", errors="replace")[-5000:]
        raise RuntimeError(
            f"Rootless daemon failed to become ready: {last_error!r}; log_tail={log_tail!r}"
        )

    def stop(self, probe: DockerEngineAPIProbe) -> None:
        process = self.process
        if process is None:
            return
        try:
            os.killpg(process.pid, signal.SIGTERM)
        except ProcessLookupError:
            pass
        try:
            process.wait(timeout=20)
        except subprocess.TimeoutExpired:
            pass

        def api_is_down() -> bool:
            try:
                probe.ping()
                return False
            except Exception:
                return True

        for _ in range(20):
            if api_is_down():
                break
            time.sleep(0.25)
        else:
            # The rootless wrapper may exit before a child in the same process
            # group. Escalate against the exact session/process group we own.
            try:
                os.killpg(process.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            try:
                process.wait(timeout=10)
            except subprocess.TimeoutExpired:
                pass
            for _ in range(20):
                if api_is_down():
                    break
                time.sleep(0.25)
            else:
                raise RuntimeError(
                    "Rootless daemon API remained available after exact process-group escalation."
                )

        # Ensure no wrapper/child in the exact daemon process group was
        # left behind even if the API socket disappeared before the wrapper.
        try:
            os.killpg(process.pid, 0)
        except ProcessLookupError:
            pass
        else:
            try:
                os.killpg(process.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
        try:
            process.wait(timeout=10)
        except subprocess.TimeoutExpired as exc:
            raise RuntimeError("Rootless daemon process group did not terminate.") from exc

        self.process = None
        if self.log_handle is not None:
            self.log_handle.close()
            self.log_handle = None


def _crash_worker(mode: str, db_path: str, daemon_id: str, execution_id: str, image: str) -> str:
    worker_script = Path(__file__).with_name("run_rootless_docker_integration.py")
    if mode == "create":
        argv = [
            sys.executable, str(worker_script), "create",
            db_path, daemon_id, execution_id, image,
        ]
        expected_exit = 73
    elif mode == "start":
        raise ValueError("Use _start_crash_worker for the start mode.")
    else:
        raise ValueError("Unsupported crash-worker mode.")
    completed = subprocess.run(argv, capture_output=True, text=True, timeout=90)
    if completed.returncode != expected_exit:
        raise RuntimeError(
            f"Create crash worker returned {completed.returncode}, expected {expected_exit}; "
            f"stdout={completed.stdout[-1000:]!r}, stderr={completed.stderr[-2000:]!r}"
        )
    candidate = completed.stdout.strip().splitlines()[-1] if completed.stdout.strip() else ""
    if len(candidate) != 64 or any(ch not in "0123456789abcdef" for ch in candidate):
        raise RuntimeError("Create crash worker did not return a canonical full container ID.")
    return candidate


def _start_crash_worker(container_id: str) -> None:
    worker_script = Path(__file__).with_name("run_rootless_docker_integration.py")
    completed = subprocess.run(
        [sys.executable, str(worker_script), "start", container_id],
        capture_output=True, text=True, timeout=90,
    )
    if completed.returncode != 74:
        raise RuntimeError(
            f"Start crash worker returned {completed.returncode}, expected 74; "
            f"stdout={completed.stdout[-1000:]!r}, stderr={completed.stderr[-2000:]!r}"
        )


def _assert_owned(probe: DockerEngineAPIProbe, container_id: str, execution_id: str) -> dict[str, object]:
    payload = probe.inspect_container_if_present(container_id)
    if not isinstance(payload, dict) or payload.get("Id") != container_id:
        raise RuntimeError("Exact test-owned container is missing after daemon restart.")
    config = payload.get("Config")
    labels = config.get("Labels") if isinstance(config, dict) else None
    expected = {
        APP_LABEL: "true",
        NAMESPACE_LABEL: APP_NAMESPACE,
        EXECUTION_LABEL: execution_id,
    }
    if not isinstance(labels, dict) or any(labels.get(key) != value for key, value in expected.items()):
        raise RuntimeError("Container ownership labels changed across daemon restart.")
    state = payload.get("State")
    if not isinstance(state, dict) or state.get("Status") not in {"created", "running", "paused", "restarting", "removing", "exited", "dead"}:
        raise RuntimeError(f"Container state after daemon restart is not recognized: {state!r}")
    return payload


def main() -> int:
    if os.name != "posix" or not hasattr(os, "getuid") or os.getuid() == 0:
        raise SystemExit("Daemon restart integration requires a non-root POSIX runner.")
    endpoint = os.environ.get("DOCKER_HOST", "")
    if not endpoint.startswith("unix:///"):
        raise SystemExit("DOCKER_HOST must identify the isolated rootless Unix socket.")
    socket_path = endpoint[len("unix://"):]
    probe = DockerEngineAPIProbe(socket_path, timeout=3.0)
    owned: list[tuple[str, str]] = []
    daemon = RootlessDaemon(Path(tempfile.gettempdir()) / f"worker-fleet-rootless-restart-{os.getpid()}.log")
    initial_daemon_id: str | None = None

    try:
        initial_info = daemon.start(probe)
        initial_daemon_id = str(initial_info["ID"])
        image = "busybox:1.36"
        _docker("pull", image, timeout=180)

        with tempfile.TemporaryDirectory(prefix="worker-fleet-restart-") as temp_dir:
            root = Path(temp_dir)
            create_path = root / "create-intents.sqlite"
            recovery_path = root / "recovery.sqlite"
            with SQLiteDockerRecoveryJournal(recovery_path):
                pass

            execution_ids = ["ci-" + uuid.uuid4().hex for _ in range(2)]
            first_id = _crash_worker(
                "create", str(create_path), initial_daemon_id, execution_ids[0], image,
            )
            owned.append((first_id, execution_ids[0]))
            second_id = _crash_worker(
                "create", str(create_path), initial_daemon_id, execution_ids[1], image,
            )
            owned.append((second_id, execution_ids[1]))
            _start_crash_worker(second_id)

            with SQLiteDockerCreateIntentJournal(create_path) as journal:
                for execution_id in execution_ids:
                    intent = journal.get(execution_id)
                    if intent.state != "pending" or intent.container_id is not None:
                        raise RuntimeError("Pre-restart journal did not retain the expected pending intents.")

            daemon.stop(probe)
            restarted_info = daemon.start(probe)
            restarted_daemon_id = restarted_info.get("ID")
            if restarted_daemon_id != initial_daemon_id:
                raise RuntimeError("Docker daemon identity changed across a restart of the same data root.")

            first_payload = _assert_owned(probe, first_id, execution_ids[0])
            second_payload = _assert_owned(probe, second_id, execution_ids[1])
            first_state = first_payload["State"]["Status"]
            second_state = second_payload["State"]["Status"]

            with SQLiteDockerCreateIntentJournal(create_path) as journal:
                for execution_id, expected_id in zip(execution_ids, (first_id, second_id)):
                    result = reconcile_docker_create_intent(
                        probe, journal, execution_id, now_epoch=int(time.time()),
                    )
                    if result.status != "bound" or result.bound_container_id != expected_id:
                        raise RuntimeError(
                            f"Post-restart exact-label reconciliation failed for {execution_id}: {result!r}"
                        )
                    bound = journal.get(execution_id)
                    if bound.state != "bound" or bound.container_id != expected_id:
                        raise RuntimeError("Post-restart reconciliation was not durably persisted.")

            report = inspect_worker_fleet_recovery(
                probe,
                create_intent_journal_path=str(create_path),
                recovery_journal_path=str(recovery_path),
                expected_daemon_id=initial_daemon_id,
                now_epoch=int(time.time()),
            )
            if report.get("ok") is not True or report.get("read_only") is not True:
                raise RuntimeError(f"Post-restart read-only recovery scan failed: {report!r}")
            classifications = {
                item.get("execution_id"): item.get("classification")
                for item in report.get("intents", [])
                if isinstance(item, dict)
            }
            if any(classifications.get(item) != "bound_container_present" for item in execution_ids):
                raise RuntimeError(f"Post-restart recovery scan did not confirm both exact containers: {classifications!r}")

            print(
                "ROOTLESS_DOCKER_DAEMON_RESTART_RECOVERY_PASS "
                f"engine={probe.daemon_version().get('Version')} "
                f"daemon_id_stable=true intents=2 "
                f"create_before_bind=bound start_before_restart_state={second_state} "
                f"first_state={first_state} recovery_scan=bound_container_present"
            )
    finally:
        try:
            for container_id, execution_id in reversed(owned):
                current_info = probe.daemon_info()
                if current_info.get("ID") != initial_daemon_id:
                    raise RuntimeError("Refusing restart-test cleanup: daemon identity changed.")
                current = probe.inspect_container_if_present(container_id)
                if current is not None:
                    config = current.get("Config")
                    labels = config.get("Labels") if isinstance(config, dict) else None
                    expected = {
                        APP_LABEL: "true",
                        NAMESPACE_LABEL: APP_NAMESPACE,
                        EXECUTION_LABEL: execution_id,
                    }
                    if (
                        current.get("Id") != container_id
                        or not isinstance(labels, dict)
                        or any(labels.get(key) != value for key, value in expected.items())
                    ):
                        raise RuntimeError("Refusing restart-test cleanup: exact container ownership was not proven.")
                    _docker("rm", "--force", container_id)
                    if probe.inspect_container_if_present(container_id) is not None:
                        raise RuntimeError("Test-owned container remained after exact-ID cleanup.")
        finally:
            daemon.stop(probe)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
