"""Canonical local Docker daemon endpoint shared by read and mutation adapters."""
from __future__ import annotations

from dataclasses import dataclass
import os
from pathlib import PurePosixPath


class DockerDaemonEndpointError(ValueError):
    """Raised when a Docker daemon endpoint is not a canonical local socket."""


@dataclass(frozen=True)
class DockerDaemonEndpoint:
    """Immutable identity for one local Unix-domain Docker Engine socket.

    The path is validated without requiring the daemon to be running. Existing
    symlink aliases and non-normalized paths are rejected.
    """

    socket_path: str

    def __post_init__(self) -> None:
        path = self.socket_path
        if os.name != "posix":
            raise DockerDaemonEndpointError("Docker Unix-socket endpoints require a POSIX host.")
        if not isinstance(path, str) or not path.startswith("/") or path.startswith("//") or "\x00" in path:
            raise DockerDaemonEndpointError("Docker socket path must be an absolute valid path.")
        pure = PurePosixPath(path)
        if str(pure) != path or not pure.name or ".." in pure.parts or "." in pure.parts:
            raise DockerDaemonEndpointError("Docker socket path must be normalized and contain no dot segments.")
        if os.path.realpath(path) != path:
            raise DockerDaemonEndpointError("Docker socket path must not use symlink aliases.")

    @property
    def docker_host(self) -> str:
        """Return the exact DOCKER_HOST value for this Unix socket."""
        return "unix://" + self.socket_path
