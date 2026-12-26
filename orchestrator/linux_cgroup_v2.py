"""Read-only capability inspection for an optional delegated Linux cgroup v2 backend.

This module never creates cgroups, writes controller files, moves processes, or
signals tasks. A positive result is only a preflight candidate; callers must
still create and verify an owned child cgroup before claiming containment.
"""
from __future__ import annotations

import os
from pathlib import Path, PurePosixPath


class CgroupV2InspectionError(RuntimeError):
    """Raised when cgroup metadata cannot be interpreted safely."""


def _unescape_mount_field(value: str) -> str:
    """Decode the octal escapes used by /proc/*/mountinfo."""
    output = bytearray()
    index = 0
    raw = value.encode("utf-8")
    while index < len(raw):
        if raw[index] == 92 and index + 3 < len(raw):
            digits = raw[index + 1:index + 4]
            if all(48 <= item <= 55 for item in digits):
                output.append(int(digits, 8))
                index += 4
                continue
        output.append(raw[index])
        index += 1
    return output.decode("utf-8", errors="strict")


def _find_cgroup2_mount(mountinfo: str) -> tuple[str, str, bool]:
    matches: list[tuple[str, str, bool]] = []
    for line in mountinfo.splitlines():
        fields = line.split(" - ", 1)
        if len(fields) != 2:
            continue
        before, after = fields
        post = after.split()
        pre = before.split()
        # mountinfo requires six pre-separator fields; in particular, field 6
        # contains mount options. Reject truncated cgroup2 records before
        # indexing it so malformed proc metadata fails closed.
        if not post or post[0] != "cgroup2":
            continue
        if len(post) < 3 or len(pre) < 6:
            raise CgroupV2InspectionError("Malformed cgroup v2 mountinfo record.")
        mount_options = set(pre[5].split(","))
        super_options = set(post[2].split(","))
        read_only = "ro" in mount_options or "ro" in super_options
        matches.append((
            _unescape_mount_field(pre[3]),
            _unescape_mount_field(pre[4]),
            read_only,
        ))
    if len(matches) != 1:
        raise CgroupV2InspectionError("Expected exactly one visible cgroup v2 mount.")
    return matches[0]


def inspect_delegated_cgroup_v2(
    *,
    mountinfo_path: str = "/proc/self/mountinfo",
    cgroup_path: str = "/proc/self/cgroup",
) -> dict[str, object]:
    """Inspect whether the current cgroup looks delegated and cgroup.kill-capable.

    This is deliberately conservative and read-only. In particular, it does
    not infer delegation from running as root, from a cgroup2 mount alone, or
    from Docker's --pids-limit setting.
    """
    try:
        mountinfo = Path(mountinfo_path).read_text(encoding="utf-8")
        memberships = Path(cgroup_path).read_text(encoding="utf-8")
        mount_root, mount_point, mount_read_only = _find_cgroup2_mount(mountinfo)
        unified = [
            line[3:] for line in memberships.splitlines()
            if line.startswith("0::")
        ]
        if len(unified) != 1:
            raise CgroupV2InspectionError("Expected exactly one unified cgroup membership.")
        member = PurePosixPath(unified[0])
        root = PurePosixPath(mount_root)
        try:
            relative = member.relative_to(root)
        except ValueError as exc:
            raise CgroupV2InspectionError(
                "Process cgroup membership is outside the visible cgroup2 mount root."
            ) from exc
        mount = Path(mount_point).resolve(strict=True)
        candidate = (mount / str(relative)).resolve(strict=True)
        if candidate != mount and mount not in candidate.parents:
            raise CgroupV2InspectionError("Resolved process cgroup escapes the cgroup2 mount.")
        controllers_file = candidate / "cgroup.controllers"
        subtree_file = candidate / "cgroup.subtree_control"
        procs_file = candidate / "cgroup.procs"
        kill_file = candidate / "cgroup.kill"
        controllers = set(controllers_file.read_text(encoding="ascii").split())
        enabled = set(subtree_file.read_text(encoding="ascii").split())
        pids_available = "pids" in controllers
        pids_enabled = "+pids" in enabled or "pids" in enabled
        writable = {
            "directory": os.access(candidate, os.W_OK | os.X_OK),
            "subtree_control": os.access(subtree_file, os.W_OK),
            "cgroup_procs": os.access(procs_file, os.W_OK),
            "cgroup_kill": kill_file.is_file() and os.access(kill_file, os.W_OK),
        }
        delegated_candidate = (
            pids_available
            and all(writable.values())
            and kill_file.is_file()
            and not mount_read_only
        )
        return {
            "supported": True,
            "read_only": True,
            "mount_point": str(mount),
            "mount_read_only": mount_read_only,
            "process_cgroup": str(candidate),
            "controllers": sorted(controllers),
            "enabled_controllers": sorted(enabled),
            "pids_controller_available": pids_available,
            "pids_controller_enabled_for_children": pids_enabled,
            "cgroup_kill_available": kill_file.is_file(),
            "writable": writable,
            "delegated_candidate": delegated_candidate,
            "containment_established": False,
            "reason": (
                "delegation_candidate"
                if delegated_candidate
                else "missing_controller_or_delegated_write_permissions"
            ),
        }
    except CgroupV2InspectionError:
        raise
    except (OSError, UnicodeError, ValueError) as exc:
        raise CgroupV2InspectionError(
            "Linux cgroup v2 capability metadata could not be inspected safely."
        ) from exc
