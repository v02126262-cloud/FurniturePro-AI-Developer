"""Read-only integration check against an isolated rootless Docker daemon.

The CI job starts and owns the daemon. This script never creates, starts, stops,
or removes containers; it only calls GET /_ping, /version, and /info.
"""
from __future__ import annotations

import os
import sys
import time
from pathlib import Path

# Running a file from tests/ puts that directory, not the repository root,
# at sys.path[0]. Add the checkout root so the orchestrator package is importable.
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from orchestrator.docker_engine_probe import DockerEngineAPIProbe, DockerEngineProbeError


def main() -> int:
    if os.name != "posix" or not hasattr(os, "getuid"):
        raise SystemExit("Rootless Docker integration requires a Unix-like host.")
    if os.getuid() == 0:
        raise SystemExit("Refusing to run the rootless daemon probe as UID 0.")

    endpoint = os.environ.get("DOCKER_HOST", "")
    if not endpoint.startswith("unix:///"):
        raise SystemExit("DOCKER_HOST must point to the isolated rootless Unix socket.")
    socket_path = endpoint[len("unix://"):]
    probe = DockerEngineAPIProbe(socket_path, timeout=3.0)

    last_error: Exception | None = None
    for _ in range(30):
        try:
            if probe.ping() == "OK":
                break
        except DockerEngineProbeError as exc:
            last_error = exc
            time.sleep(1)
    else:
        cause = last_error
        cause_chain: list[str] = []
        while cause is not None:
            cause_chain.append(f"{type(cause).__name__}: {cause}")
            cause = cause.__cause__
        detail = " <- ".join(cause_chain) if cause_chain else "no chained cause"
        raise SystemExit(
            f"Rootless Docker did not become ready: {last_error}; diagnostics: {detail}"
        )

    version = probe.daemon_version()
    info = probe.daemon_info()
    security_options = info.get("SecurityOptions", [])
    if not isinstance(security_options, list) or not any(
        "rootless" in str(option).lower() for option in security_options
    ):
        raise SystemExit("Connected Docker daemon did not report rootless mode.")
    if not version.get("Version"):
        raise SystemExit("Docker Engine /version response omitted Version.")
    if not info.get("ID"):
        raise SystemExit("Docker Engine /info response omitted daemon ID.")

    print(
        "ROOTLESS_DOCKER_INTEGRATION_PASS "
        f"engine={version['Version']} daemon_uid={os.getuid()} "
        "checks=GET:/_ping,GET:/version,GET:/info peer=SO_PEERCRED"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
