import os
import tempfile
import unittest
from pathlib import Path

from orchestrator.linux_cgroup_v2 import (
    CgroupV2InspectionError,
    inspect_delegated_cgroup_v2,
)


class LinuxCgroupV2PreflightTests(unittest.TestCase):
    def _fixture(self, root: Path, *, membership: str = "/delegated") -> tuple[str, str, Path]:
        mount = root / "sys" / "fs" / "cgroup"
        group = mount / "delegated"
        group.mkdir(parents=True)
        (group / "cgroup.controllers").write_text("cpu memory pids\n", encoding="ascii")
        (group / "cgroup.subtree_control").write_text("cpu memory\n", encoding="ascii")
        (group / "cgroup.procs").write_text(f"{os.getpid()}\n", encoding="ascii")
        (group / "cgroup.kill").write_text("0\n", encoding="ascii")
        mountinfo = root / "mountinfo"
        mountinfo.write_text(
            f"29 23 0:26 / {mount} rw,nosuid,nodev,noexec,relatime - cgroup2 cgroup rw\n",
            encoding="utf-8",
        )
        cgroup = root / "cgroup"
        cgroup.write_text(f"0::{membership}\n", encoding="utf-8")
        return str(mountinfo), str(cgroup), group

    def test_reports_read_only_delegation_candidate_without_claiming_containment(self):
        with tempfile.TemporaryDirectory() as temp:
            mountinfo, cgroup, group = self._fixture(Path(temp))
            before = {p.name: p.read_bytes() for p in group.iterdir()}
            report = inspect_delegated_cgroup_v2(
                mountinfo_path=mountinfo, cgroup_path=cgroup,
            )
            after = {p.name: p.read_bytes() for p in group.iterdir()}
        self.assertTrue(report["supported"])
        self.assertTrue(report["read_only"])
        self.assertTrue(report["pids_controller_available"])
        self.assertTrue(report["cgroup_kill_available"])
        self.assertTrue(report["delegated_candidate"])
        self.assertFalse(report["containment_established"])
        self.assertEqual(before, after)

    def test_does_not_confuse_available_pids_controller_with_delegation(self):
        with tempfile.TemporaryDirectory() as temp:
            mountinfo, cgroup, group = self._fixture(Path(temp))
            (group / "cgroup.kill").unlink()
            report = inspect_delegated_cgroup_v2(
                mountinfo_path=mountinfo, cgroup_path=cgroup,
            )
        self.assertTrue(report["pids_controller_available"])
        self.assertFalse(report["cgroup_kill_available"])
        self.assertFalse(report["delegated_candidate"])
        self.assertFalse(report["containment_established"])

    def test_read_only_mount_is_not_reported_as_delegated(self):
        with tempfile.TemporaryDirectory() as temp:
            mountinfo, cgroup, _ = self._fixture(Path(temp))
            path = Path(mountinfo)
            path.write_text(
                path.read_text(encoding="utf-8").replace(" rw,nosuid", " ro,nosuid"),
                encoding="utf-8",
            )
            report = inspect_delegated_cgroup_v2(
                mountinfo_path=mountinfo, cgroup_path=cgroup,
            )
        self.assertTrue(report["mount_read_only"])
        self.assertFalse(report["delegated_candidate"])
        self.assertFalse(report["containment_established"])

    def test_rejects_membership_outside_visible_mount_root(self):
        with tempfile.TemporaryDirectory() as temp:
            mountinfo, cgroup, _ = self._fixture(Path(temp), membership="/outside")
            mountinfo_file = Path(mountinfo)
            mountinfo_file.write_text(
                mountinfo_file.read_text(encoding="utf-8").replace(" 0:26 / ", " 0:26 /delegated "),
                encoding="utf-8",
            )
            with self.assertRaisesRegex(CgroupV2InspectionError, "outside"):
                inspect_delegated_cgroup_v2(
                    mountinfo_path=mountinfo, cgroup_path=cgroup,
                )

    def test_rejects_truncated_cgroup2_mountinfo_without_leaking_index_error(self):
        with tempfile.TemporaryDirectory() as temp:
            mountinfo, cgroup, _ = self._fixture(Path(temp))
            path = Path(mountinfo)
            path.write_text(
                "29 23 0:26 / /sys/fs/cgroup - cgroup2 cgroup rw\n",
                encoding="utf-8",
            )
            with self.assertRaisesRegex(CgroupV2InspectionError, "Malformed cgroup v2 mountinfo"):
                inspect_delegated_cgroup_v2(
                    mountinfo_path=mountinfo, cgroup_path=cgroup,
                )

    def test_rejects_multiple_cgroup2_mounts_as_ambiguous(self):
        with tempfile.TemporaryDirectory() as temp:
            mountinfo, cgroup, _ = self._fixture(Path(temp))
            path = Path(mountinfo)
            path.write_text(
                path.read_text(encoding="utf-8")
                + path.read_text(encoding="utf-8"),
                encoding="utf-8",
            )
            with self.assertRaisesRegex(CgroupV2InspectionError, "exactly one"):
                inspect_delegated_cgroup_v2(
                    mountinfo_path=mountinfo, cgroup_path=cgroup,
                )

    def test_missing_metadata_fails_closed(self):
        with tempfile.TemporaryDirectory() as temp:
            with self.assertRaises(CgroupV2InspectionError):
                inspect_delegated_cgroup_v2(
                    mountinfo_path=str(Path(temp) / "missing-mountinfo"),
                    cgroup_path=str(Path(temp) / "missing-cgroup"),
                )


if __name__ == "__main__":
    unittest.main()
