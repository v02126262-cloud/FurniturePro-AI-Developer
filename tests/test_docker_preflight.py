import unittest

from orchestrator.docker_preflight import (
    DockerPreflightError,
    verify_docker_host,
)


IMAGE = "registry.example/ai-sandbox@sha256:" + "a" * 64
DAEMON_ID = "ROOTLESS-DAEMON-001"


class FakeDockerProbe:
    def __init__(self, *, info=None, image=None, image_error=None):
        self.info = info or {
            "ID": DAEMON_ID,
            "ServerVersion": "27.5.1",
            "SecurityOptions": ["name=seccomp,profile=builtin", "name=rootless"],
        }
        self.image = image or {"RepoDigests": [IMAGE]}
        self.image_error = image_error
        self.calls = []

    def daemon_info(self):
        self.calls.append("info")
        return self.info

    def inspect_image(self, immutable_reference):
        self.calls.append(("inspect_image", immutable_reference))
        if self.image_error:
            raise self.image_error
        return self.image


class DockerPreflightTests(unittest.TestCase):
    def test_accepts_pinned_rootless_daemon_and_exact_preloaded_image(self):
        probe = FakeDockerProbe()
        report = verify_docker_host(
            probe, expected_daemon_id=DAEMON_ID, image_digest=IMAGE,
        )
        self.assertEqual(report.daemon_id, DAEMON_ID)
        self.assertEqual(report.image_digest, IMAGE)
        self.assertTrue(report.rootless)
        self.assertTrue(report.image_preloaded)
        self.assertEqual(probe.calls, ["info", ("inspect_image", IMAGE), "info"])

    def test_rejects_daemon_identity_change_during_image_inspection(self):
        class SwitchingProbe(FakeDockerProbe):
            def __init__(self):
                super().__init__()
                self.info_calls = 0

            def daemon_info(self):
                self.info_calls += 1
                self.calls.append("info")
                if self.info_calls == 2:
                    return {
                        "ID": "SWITCHED-DAEMON",
                        "ServerVersion": "27.5.1",
                        "SecurityOptions": ["name=rootless"],
                    }
                return self.info

        probe = SwitchingProbe()
        with self.assertRaises(DockerPreflightError):
            verify_docker_host(
                probe, expected_daemon_id=DAEMON_ID, image_digest=IMAGE,
            )
        self.assertEqual(probe.calls, ["info", ("inspect_image", IMAGE), "info"])

    def test_rejects_rootless_mode_change_during_image_inspection(self):
        class SwitchingProbe(FakeDockerProbe):
            def __init__(self):
                super().__init__()
                self.info_calls = 0

            def daemon_info(self):
                self.info_calls += 1
                self.calls.append("info")
                if self.info_calls == 2:
                    return {
                        "ID": DAEMON_ID,
                        "ServerVersion": "27.5.1",
                        "SecurityOptions": ["name=seccomp"],
                    }
                return self.info

        with self.assertRaises(DockerPreflightError):
            verify_docker_host(
                SwitchingProbe(), expected_daemon_id=DAEMON_ID, image_digest=IMAGE,
            )

    def test_rejects_rootful_daemon_before_inspecting_image(self):
        probe = FakeDockerProbe(info={
            "ID": DAEMON_ID,
            "ServerVersion": "27.5.1",
            "SecurityOptions": ["name=seccomp,profile=builtin"],
        })
        with self.assertRaises(DockerPreflightError):
            verify_docker_host(
                probe, expected_daemon_id=DAEMON_ID, image_digest=IMAGE,
            )
        self.assertEqual(probe.calls, ["info"])

    def test_rejects_unexpected_daemon_identity(self):
        probe = FakeDockerProbe(info={
            "ID": "OTHER-DAEMON",
            "ServerVersion": "27.5.1",
            "SecurityOptions": ["name=rootless"],
        })
        with self.assertRaises(DockerPreflightError):
            verify_docker_host(
                probe, expected_daemon_id=DAEMON_ID, image_digest=IMAGE,
            )
        self.assertEqual(probe.calls, ["info"])

    def test_rejects_image_that_is_not_preloaded(self):
        probe = FakeDockerProbe(image_error=FileNotFoundError("missing"))
        with self.assertRaises(DockerPreflightError):
            verify_docker_host(
                probe, expected_daemon_id=DAEMON_ID, image_digest=IMAGE,
            )
        self.assertEqual(probe.calls[-1], ("inspect_image", IMAGE))

    def test_rejects_tag_or_malformed_digest(self):
        probe = FakeDockerProbe()
        for reference in ("latest", "registry.example/image:latest", "image@sha256:xyz"):
            with self.subTest(reference=reference):
                with self.assertRaises(DockerPreflightError):
                    verify_docker_host(
                        probe, expected_daemon_id=DAEMON_ID, image_digest=reference,
                    )
        self.assertEqual(probe.calls, [])

    def test_rejects_digest_mismatch_even_when_an_image_exists(self):
        probe = FakeDockerProbe(image={"RepoDigests": [
            "registry.example/ai-sandbox@sha256:" + "b" * 64
        ]})
        with self.assertRaises(DockerPreflightError):
            verify_docker_host(
                probe, expected_daemon_id=DAEMON_ID, image_digest=IMAGE,
            )

    def test_never_accepts_non_mapping_probe_data(self):
        class InvalidProbe(FakeDockerProbe):
            def daemon_info(self):
                return []
        with self.assertRaises(DockerPreflightError):
            verify_docker_host(
                InvalidProbe(), expected_daemon_id=DAEMON_ID, image_digest=IMAGE,
            )


if __name__ == "__main__":
    unittest.main()
