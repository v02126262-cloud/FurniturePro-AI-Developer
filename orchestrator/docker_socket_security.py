"""Filesystem and peer checks for a trusted local Docker Unix socket.

The path check requires every directory component to be non-symlinked and not
writable by group/other users. A group-writable socket is accepted only when
its immediate parent is owned by the expected user and has no group/other
permissions, making the socket inaccessible to those groups through the path.
Same-UID processes remain inside the host user's trust boundary; SO_PEERCRED
additionally verifies the connected daemon UID.
"""
from __future__ import annotations

import os
import socket
import stat
import struct


class DockerSocketSecurityError(RuntimeError):
    """Raised when a Docker Unix socket cannot be bound to the expected host peer."""


def validate_docker_socket_path(
    socket_path: str, *, expected_uid: int | None = None,
) -> tuple[int, int, int, int, int]:
    """Validate path components and return the final socket's stable stat identity."""
    if expected_uid is None:
        expected_uid = os.getuid()
    if (not isinstance(socket_path, str) or not socket_path.startswith("/") or socket_path.startswith("//")
            or "\x00" in socket_path or ".." in socket_path.split("/")
            or os.path.normpath(socket_path) != socket_path):
        raise DockerSocketSecurityError("Docker socket path must be canonical and absolute.")

    components = [part for part in socket_path.split("/") if part]
    if not components:
        raise DockerSocketSecurityError("Docker socket path is empty.")
    current = ""
    parent_stat = None
    for index, component in enumerate(components):
        current += "/" + component
        try:
            item = os.lstat(current)
        except OSError as exc:
            raise DockerSocketSecurityError("Docker socket path is unavailable.") from exc
        if stat.S_ISLNK(item.st_mode):
            raise DockerSocketSecurityError("Symlink components are forbidden in the Docker socket path.")
        final = index == len(components) - 1
        if final:
            if not stat.S_ISSOCK(item.st_mode):
                raise DockerSocketSecurityError("The configured Docker endpoint is not a Unix socket.")
            if item.st_uid != expected_uid:
                raise DockerSocketSecurityError("Docker socket owner does not match the expected user.")
            if item.st_mode & stat.S_IWOTH:
                raise DockerSocketSecurityError("World-writable Docker sockets are forbidden.")
            if item.st_mode & stat.S_IWGRP:
                # Rootless Docker may create a 0660 socket with a system group
                # (often GID 0). That is safe only when the containing runtime
                # directory is private to the expected UID (typically 0700).
                private_parent = (
                    parent_stat is not None
                    and parent_stat.st_uid == expected_uid
                    and stat.S_IMODE(parent_stat.st_mode) & 0o077 == 0
                )
                # Membership in a shared supplementary group does not prove
                # that every group member is trusted to access the Docker API.
                # Require the path itself to be private regardless of GID.
                if not private_parent:
                    raise DockerSocketSecurityError("Group-writable Docker socket requires a private parent directory.")
        else:
            if not stat.S_ISDIR(item.st_mode):
                raise DockerSocketSecurityError("Every Docker socket parent component must be a directory.")
            if item.st_uid not in (0, expected_uid):
                raise DockerSocketSecurityError("Docker socket parent directory has an untrusted owner.")
            sticky_root_directory = item.st_uid == 0 and bool(item.st_mode & stat.S_ISVTX)
            if item.st_mode & 0o022 and not sticky_root_directory:
                raise DockerSocketSecurityError("Docker socket parent directory is writable by group or others.")
            parent_stat = item

    return (item.st_dev, item.st_ino, item.st_uid, item.st_gid, stat.S_IMODE(item.st_mode))


def verify_unix_socket_peer(connection: socket.socket, *, expected_uid: int | None = None) -> None:
    """Require Linux SO_PEERCRED to identify the expected rootless daemon user."""
    if expected_uid is None:
        expected_uid = os.getuid()
    option = getattr(socket, "SO_PEERCRED", None)
    if option is None:
        raise DockerSocketSecurityError("This platform cannot verify Unix socket peer credentials.")
    try:
        credentials = connection.getsockopt(
            socket.SOL_SOCKET, option, struct.calcsize("3i")
        )
        _pid, peer_uid, _peer_gid = struct.unpack("3i", credentials)
    except (OSError, struct.error) as exc:
        raise DockerSocketSecurityError("Docker Unix socket peer credentials are unavailable.") from exc
    if peer_uid != expected_uid:
        raise DockerSocketSecurityError("Connected Docker daemon UID does not match the expected user.")
