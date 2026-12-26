"""Read-only Docker Engine API probe over a pinned Unix socket.

Only GET endpoints are exposed: daemon info, immutable image inspection,
bounded container listing, and full-ID container inspection. No mutations.
"""
from __future__ import annotations

import http.client
import json
import re
import socket
from typing import Callable, Mapping

from .docker_socket_security import (
    DockerSocketSecurityError,
    validate_docker_socket_path,
    verify_unix_socket_peer,
)
from urllib.parse import quote

_API_VERSION = re.compile(r"^v[0-9]+[.][0-9]+$")
_MAX_RESPONSE_BYTES = 1024 * 1024
_CONTAINER_ID = re.compile(r"^[0-9a-f]{64}$")


class DockerEngineProbeError(RuntimeError):
    """Raised when a read-only Docker Engine request cannot be trusted."""


class _UnixHTTPConnection(http.client.HTTPConnection):
    def __init__(self, socket_path: str, timeout: float) -> None:
        super().__init__("localhost", timeout=timeout)
        self._socket_path = socket_path

    def connect(self) -> None:
        connection = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        connection.settimeout(self.timeout)
        try:
            # Protect against cross-UID socket replacement and bind this actual
            # connection to the expected rootless daemon user.
            before = validate_docker_socket_path(self._socket_path)
            connection.connect(self._socket_path)
            verify_unix_socket_peer(connection)
            after = validate_docker_socket_path(self._socket_path)
            if before != after:
                raise DockerSocketSecurityError(
                    "Docker socket identity changed while the connection was established."
                )
        except Exception as exc:
            connection.close()
            if isinstance(exc, DockerEngineProbeError):
                raise
            raise DockerEngineProbeError(
                "Docker Unix socket path or peer identity could not be verified."
            ) from exc
        self.sock = connection


ConnectionFactory = Callable[[str, float], http.client.HTTPConnection]


class DockerEngineAPIProbe:
    """Minimal read-only adapter compatible with DockerPreflight's probe protocol."""

    def __init__(
        self, socket_path: str, *, api_version: str = "v1.41",
        timeout: float = 2.0, connection_factory: ConnectionFactory = _UnixHTTPConnection,
    ) -> None:
        if not isinstance(socket_path, str) or not socket_path.startswith("/"):
            raise ValueError("Docker socket path must be absolute.")
        if chr(0) in socket_path or "/../" in socket_path or socket_path.endswith("/.."):
            raise ValueError("Docker socket path contains an invalid component.")
        if not isinstance(api_version, str) or not _API_VERSION.fullmatch(api_version):
            raise ValueError("Docker API version must have the form vMAJOR.MINOR.")
        if isinstance(timeout, bool) or not isinstance(timeout, (int, float)) or not 0 < timeout <= 10:
            raise ValueError("Docker API timeout must be greater than zero and at most 10 seconds.")
        if not callable(connection_factory):
            raise ValueError("A connection factory is required.")
        self._socket_path = socket_path
        self._api_version = api_version
        self._timeout = float(timeout)
        self._connection_factory = connection_factory

    @property
    def docker_endpoint(self) -> str:
        """The exact local Unix socket endpoint used by this read-only probe."""
        return "unix://" + self._socket_path

    def ping(self) -> str:
        """Verify the Engine API is responsive using the read-only GET /_ping endpoint."""
        connection = self._connection_factory(self._socket_path, self._timeout)
        try:
            connection.request("GET", "/_ping", headers={"Accept": "text/plain"})
            response = connection.getresponse()
            if response.status != 200:
                raise DockerEngineProbeError(
                    f"Docker Engine ping returned unexpected HTTP status {response.status}."
                )
            raw = response.read(64)
            if raw.strip() != b"OK":
                raise DockerEngineProbeError("Docker Engine returned an invalid ping response.")
            return "OK"
        except DockerEngineProbeError:
            raise
        except (OSError, http.client.HTTPException, TimeoutError) as exc:
            raise DockerEngineProbeError("Docker Engine ping failed.") from exc
        finally:
            connection.close()

    def daemon_version(self) -> Mapping[str, object]:
        """Return Docker Engine version metadata through the read-only GET /version endpoint."""
        return self._get_object("/version")

    def daemon_info(self) -> Mapping[str, object]:
        return self._get_object(f"/{self._api_version}/info")

    def inspect_image(self, immutable_reference: str) -> Mapping[str, object]:
        if not isinstance(immutable_reference, str) or not immutable_reference:
            raise DockerEngineProbeError("An immutable image reference is required.")
        path = f"/{self._api_version}/images/{quote(immutable_reference, safe='')}/json"
        return self._get_object(path)

    def list_containers(self, *, all_containers: bool = True, limit: int = 100) -> tuple[Mapping[str, object], ...]:
        """Return at most ``limit`` container summaries; this endpoint is GET-only."""
        if not isinstance(all_containers, bool):
            raise ValueError("all_containers must be a boolean.")
        if isinstance(limit, bool) or not isinstance(limit, int) or not 1 <= limit <= 101:
            raise ValueError("Container inventory limit must be an integer from 1 to 101.")
        path = f"/{self._api_version}/containers/json?all={1 if all_containers else 0}&limit={limit}"
        payload = self._get_payload(path)
        if not isinstance(payload, list) or len(payload) > limit:
            raise DockerEngineProbeError("Docker Engine returned an invalid or oversized container inventory.")
        if any(not isinstance(item, dict) for item in payload):
            raise DockerEngineProbeError("Docker Engine container inventory contains an invalid record.")
        return tuple(payload)

    def inspect_container(self, container_id: str) -> Mapping[str, object]:
        """Inspect one exact full container ID; names and short IDs are rejected."""
        if not isinstance(container_id, str) or not _CONTAINER_ID.fullmatch(container_id):
            raise DockerEngineProbeError("A canonical full container ID is required.")
        return self._get_object(
            f"/{self._api_version}/containers/{quote(container_id, safe='')}/json"
        )

    def inspect_container_if_present(self, container_id: str) -> Mapping[str, object] | None:
        """Inspect one exact full ID and return None only for an Engine 404."""
        if not isinstance(container_id, str) or not _CONTAINER_ID.fullmatch(container_id):
            raise DockerEngineProbeError("A canonical full container ID is required.")
        payload = self._get_payload(
            f"/{self._api_version}/containers/{quote(container_id, safe='')}/json",
            allow_not_found=True,
        )
        if payload is None:
            return None
        if not isinstance(payload, dict):
            raise DockerEngineProbeError("Docker Engine JSON response must be an object.")
        return payload

    def _get_object(self, path: str) -> Mapping[str, object]:
        payload = self._get_payload(path)
        if not isinstance(payload, dict):
            raise DockerEngineProbeError("Docker Engine JSON response must be an object.")
        return payload

    def _get_payload(self, path: str, *, allow_not_found: bool = False) -> object | None:
        connection = self._connection_factory(self._socket_path, self._timeout)
        try:
            connection.request("GET", path, headers={"Accept": "application/json"})
            response = connection.getresponse()
            if response.status == 404 and allow_not_found:
                return None
            if response.status != 200:
                raise DockerEngineProbeError(
                    f"Docker Engine returned unexpected HTTP status {response.status}."
                )
            raw = response.read(_MAX_RESPONSE_BYTES + 1)
            if len(raw) > _MAX_RESPONSE_BYTES:
                raise DockerEngineProbeError("Docker Engine response exceeded the size limit.")
            try:
                return json.loads(raw.decode("utf-8"))
            except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                raise DockerEngineProbeError("Docker Engine returned invalid JSON.") from exc
        except DockerEngineProbeError:
            raise
        except (OSError, http.client.HTTPException, TimeoutError) as exc:
            raise DockerEngineProbeError("Docker Engine read-only request failed.") from exc
        finally:
            connection.close()
