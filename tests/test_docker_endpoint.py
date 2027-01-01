import os
import tempfile
import unittest

from orchestrator.docker_endpoint import (
    DockerDaemonEndpoint,
    DockerDaemonEndpointError,
)


@unittest.skipUnless(os.name == "posix", "Docker daemon endpoint uses POSIX Unix sockets")
class DockerDaemonEndpointTests(unittest.TestCase):
    def test_endpoint_is_immutable_and_derives_exact_docker_host(self):
        endpoint = DockerDaemonEndpoint("/run/user/1000/docker.sock")
        self.assertEqual(endpoint.socket_path, "/run/user/1000/docker.sock")
        self.assertEqual(endpoint.docker_host, "unix:///run/user/1000/docker.sock")
        with self.assertRaises((AttributeError, TypeError)):
            endpoint.socket_path = "/tmp/other.sock"

    def test_rejects_relative_and_non_normalized_paths(self):
        for path in ("docker.sock", "/run/../docker.sock", "/run/./docker.sock", "/run//docker.sock"):
            with self.subTest(path=path), self.assertRaises(DockerDaemonEndpointError):
                DockerDaemonEndpoint(path)

    def test_rejects_symlink_alias(self):
        with tempfile.TemporaryDirectory() as temp:
            target = os.path.join(temp, "docker.sock")
            alias = os.path.join(temp, "alias.sock")
            with open(target, "wb"):
                pass
            os.symlink(target, alias)
            with self.assertRaises(DockerDaemonEndpointError):
                DockerDaemonEndpoint(alias)


if __name__ == "__main__":
    unittest.main()
