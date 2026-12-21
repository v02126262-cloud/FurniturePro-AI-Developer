"""Read-only Docker daemon and preloaded-image preflight.

This module never starts containers, pulls images, or invokes a shell. A trusted
adapter must provide data obtained from the Docker Engine API.
"""
from __future__ import annotations

from dataclasses import dataclass
import re
from typing import Mapping, Protocol, Sequence


_IMAGE_DIGEST = re.compile(r"^[A-Za-z0-9._/-]+@sha256:[0-9a-f]{64}$")


class DockerPreflightError(RuntimeError):
    """Raised when the Docker host cannot be proven safe for sandbox use."""


class DockerReadOnlyProbe(Protocol):
    """Minimal read-only Docker Engine adapter; implementations must not mutate state."""

    docker_host: str

    def daemon_info(self) -> Mapping[str, object]: ...
    def inspect_image(self, immutable_reference: str) -> Mapping[str, object]: ...


@dataclass(frozen=True)
class DockerPreflightReport:
    daemon_id: str
    server_version: str
    image_digest: str
    rootless: bool
    image_preloaded: bool


def _required_text(value: object, field: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise DockerPreflightError(f"Docker daemon field '{field}' is missing.")
    return value.strip()


def verify_docker_host(
    probe: DockerReadOnlyProbe,
    *,
    expected_daemon_id: str,
    image_digest: str,
    expected_docker_host: str | None = None,
) -> DockerPreflightReport:
    """Require the configured rootless daemon and exact locally cached image.

    The expected daemon ID is an operator-pinned trust anchor. Merely finding
    some rootless Docker daemon is insufficient: a different socket/daemon
    could otherwise be substituted between configuration and execution.
    """
    if not isinstance(expected_daemon_id, str) or not expected_daemon_id.strip():
        raise DockerPreflightError("An operator-pinned expected daemon ID is required.")
    if not isinstance(image_digest, str) or not _IMAGE_DIGEST.fullmatch(image_digest):
        raise DockerPreflightError("The image must be identified by an immutable sha256 digest.")
    if expected_docker_host is not None:
        if (not isinstance(expected_docker_host, str)
                or not expected_docker_host.startswith("unix:///")
                or "," in expected_docker_host or "\\x00" in expected_docker_host
                or any(part in {"", ".", ".."} for part in expected_docker_host[8:].split("/"))
                or getattr(probe, "docker_host", None) != expected_docker_host):
            raise DockerPreflightError(
                "Read-only preflight and Docker CLI must use the same pinned local Unix socket."
            )
    if not callable(getattr(probe, "daemon_info", None)) or not callable(
        getattr(probe, "inspect_image", None)
    ):
        raise DockerPreflightError("A read-only Docker Engine probe is required.")

    try:
        info = probe.daemon_info()
    except Exception as exc:
        raise DockerPreflightError("Docker daemon information is unavailable.") from exc
    if not isinstance(info, Mapping):
        raise DockerPreflightError("Docker daemon information has an invalid shape.")

    daemon_id = _required_text(info.get("ID"), "ID")
    server_version = _required_text(info.get("ServerVersion"), "ServerVersion")
    security_options = info.get("SecurityOptions")
    if not isinstance(security_options, Sequence) or isinstance(security_options, (str, bytes)):
        raise DockerPreflightError("Docker daemon security options are unavailable.")
    normalized_options = [item.lower() for item in security_options if isinstance(item, str)]
    rootless = any("rootless" in item for item in normalized_options)
    if not rootless:
        raise DockerPreflightError("The configured Docker daemon is not verified as rootless.")
    if daemon_id != expected_daemon_id.strip():
        raise DockerPreflightError("Docker daemon identity does not match the operator-pinned ID.")

    try:
        image = probe.inspect_image(image_digest)
    except Exception as exc:
        raise DockerPreflightError(
            "The exact sandbox image is not available locally; image pulls are forbidden."
        ) from exc
    if not isinstance(image, Mapping):
        raise DockerPreflightError("Docker image inspection returned an invalid shape.")
    repo_digests = image.get("RepoDigests")
    if not isinstance(repo_digests, Sequence) or isinstance(repo_digests, (str, bytes)):
        raise DockerPreflightError("Docker did not report immutable repository digests.")
    if image_digest not in repo_digests:
        raise DockerPreflightError(
            "The locally cached image does not contain the exact approved repository digest."
        )

    # Re-read the trust anchor after image inspection. If the configured socket
    # or daemon changes between API calls, do not combine evidence from two hosts.
    try:
        final_info = probe.daemon_info()
    except Exception as exc:
        raise DockerPreflightError("Docker daemon identity could not be revalidated.") from exc
    if not isinstance(final_info, Mapping):
        raise DockerPreflightError("Docker daemon revalidation returned an invalid shape.")
    final_daemon_id = _required_text(final_info.get("ID"), "ID")
    final_version = _required_text(final_info.get("ServerVersion"), "ServerVersion")
    final_options = final_info.get("SecurityOptions")
    if not isinstance(final_options, Sequence) or isinstance(final_options, (str, bytes)):
        raise DockerPreflightError("Docker daemon security options could not be revalidated.")
    final_rootless = any(
        isinstance(item, str) and "rootless" in item.lower()
        for item in final_options
    )
    if final_daemon_id != daemon_id or final_version != server_version or not final_rootless:
        raise DockerPreflightError("Docker daemon trust anchor changed during preflight.")

    return DockerPreflightReport(
        daemon_id=daemon_id,
        server_version=server_version,
        image_digest=image_digest,
        rootless=True,
        image_preloaded=True,
    )
