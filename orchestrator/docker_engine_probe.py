"""Read-only Docker Engine API probe over a pinned Unix socket.

Only GET /info and GET /images/{reference}/json are exposed. This adapter
never creates containers, pulls images, executes commands, or follows redirects.
"""
from __future__ import annotations

import http.client
import json
import re
import socket
from typing import Callable, Mapping
from urllib.parse import quote


_API_VERSION = re.compile(r"^v[0-9]+\\.[0-9]+$")
_MAX_RESPONSE_BYTES = 1024 * 1024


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
            connection.connect(self._socket_path)
        except Exception:
            connection.close()
            raise
        self.sock = connection


ConnectionFactory = Callable[[str, float], http.client.HTTPConnection]


class DockerEngineAPIProbe:
    """Minimal read-only adapter compatible with DockerPreflight's probe protocol."""

    def __init__(
        self,
        socket_path: str,
        *,
        api_version: str = "v1.41",
        timeout: float = 2.0,
        connection_factory: ConnectionFactory = _UnixHTTPConnection,
    ) -> None:
        if not isinstance(socket_path, str) or not socket_path.startswith("/"):
            raise ValueError("Docker socket path must be absolute.")
        if "\\x00" in socket_path or "/../" in socket_path or socket_path.endswith("/.."):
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

    def daemon_info(self) -> Mapping[str, object]:
        return self._get_json(f"/{self._api_version}/info")

    def inspect_image(self, immutable_reference: str) -> Mapping[str, object]:
        if not isinstance(immutable_reference, str) or not immutable_reference:
            raise DockerEngineProbeError("An immutable image reference is required.")
        path = f"/{self._api_version}/images/{quote(immutable_reference, safe='')}/json"
        return self._get_json(path)

    def _get_json(self, path: str) -> Mapping[str, object]:
        connection = self._connection_factory(self._socket_path, self._timeout)
        try:
            connection.request("GET", path, headers={"Accept": "application/json"})
            response = connection.getresponse()
            if response.status != 200:
                # Do not follow redirects or expose response bodies in errors.
                raise DockerEngineProbeError(
                    f"Docker Engine returned unexpected HTTP status {response.status}."
                )
            raw = response.read(_MAX_RESPONSE_BYTES + 1)
            if len(raw) > _MAX_RESPONSE_BYTES:
                raise DockerEngineProbeError("Docker Engine response exceeded the size limit.")
            try:
                payload = json.loads(raw.decode("utf-8"))
            except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                raise DockerEngineProbeError("Docker Engine returned invalid JSON.") from exc
            if not isinstance(payload, dict):
                raise DockerEngineProbeError("Docker Engine JSON response must be an object.")
            return payload
        except DockerEngineProbeError:
            raise
        except (OSError, http.client.HTTPException, TimeoutError) as exc:
            raise DockerEngineProbeError("Docker Engine read-only request failed.") from exc
        finally:
            connection.close()
