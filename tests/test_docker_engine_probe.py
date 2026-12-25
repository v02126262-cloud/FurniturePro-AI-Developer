import os
import socket
import tempfile
import unittest
from unittest.mock import patch

from orchestrator.docker_engine_probe import (
    DockerEngineAPIProbe,
    DockerEngineProbeError,
    _UnixHTTPConnection,
)


class FakeResponse:
    def __init__(self, status=200, body=b'{"ID":"daemon"}'):
        self.status = status
        self.body = body
        self.read_limit = None

    def read(self, limit):
        self.read_limit = limit
        return self.body[:limit]


class FakeConnection:
    def __init__(self, response):
        self.response = response
        self.request_args = None
        self.closed = False

    def request(self, method, path, headers=None):
        self.request_args = (method, path, headers)

    def getresponse(self):
        return self.response

    def close(self):
        self.closed = True


class DockerEngineAPIProbeTests(unittest.TestCase):
    def make_probe(self, response):
        connection = FakeConnection(response)
        probe = DockerEngineAPIProbe(
            "/run/user/1000/docker.sock",
            connection_factory=lambda path, timeout: connection,
        )
        return probe, connection

    def test_daemon_info_uses_only_get_and_closes_connection(self):
        probe, connection = self.make_probe(FakeResponse())
        self.assertEqual(probe.daemon_info(), {"ID": "daemon"})
        self.assertEqual(connection.request_args[0], "GET")
        self.assertEqual(connection.request_args[1], "/v1.41/info")
        self.assertEqual(connection.request_args[2], {"Accept": "application/json"})
        self.assertTrue(connection.closed)

    def test_ping_uses_read_only_endpoint_and_validates_response(self):
        probe, connection = self.make_probe(FakeResponse(body=b"OK"))
        self.assertEqual(probe.ping(), "OK")
        self.assertEqual(connection.request_args[0], "GET")
        self.assertEqual(connection.request_args[1], "/_ping")
        self.assertEqual(connection.request_args[2], {"Accept": "text/plain"})
        self.assertTrue(connection.closed)

        probe, _ = self.make_probe(FakeResponse(body=b"NOT OK"))
        with self.assertRaises(DockerEngineProbeError):
            probe.ping()

    def test_daemon_version_uses_read_only_unversioned_endpoint(self):
        probe, connection = self.make_probe(FakeResponse(body=b'{"Version":"29.0"}'))
        self.assertEqual(probe.daemon_version(), {"Version": "29.0"})
        self.assertEqual(connection.request_args[0], "GET")
        self.assertEqual(connection.request_args[1], "/version")
        self.assertTrue(connection.closed)

    def test_image_reference_is_encoded_as_one_path_segment(self):
        probe, connection = self.make_probe(FakeResponse(body=b'{"RepoDigests":[]}'))
        probe.inspect_image("registry.example/team/image@sha256:" + "a" * 64)
        self.assertIn("%2F", connection.request_args[1])
        self.assertIn("%40sha256%3A", connection.request_args[1])
        self.assertTrue(connection.request_args[1].endswith("/json"))


    def test_list_containers_uses_bounded_read_only_get(self):
        body = b'[{"Id":"' + b'a' * 64 + b'","State":"exited"}]'
        probe, connection = self.make_probe(FakeResponse(body=body))
        result = probe.list_containers(limit=10)
        self.assertEqual(len(result), 1)
        self.assertEqual(connection.request_args[0], "GET")
        self.assertEqual(connection.request_args[1], "/v1.41/containers/json?all=1&limit=10")
        self.assertTrue(connection.closed)

    def test_list_containers_rejects_bad_shape(self):
        for body in (b'{}', b'[null]'):
            probe, _ = self.make_probe(FakeResponse(body=body))
            with self.assertRaises(DockerEngineProbeError):
                probe.list_containers()

    def test_inspect_container_requires_full_id_and_uses_get(self):
        container_id = "a" * 64
        body = b'{"Id":"' + container_id.encode() + b'"}'
        probe, connection = self.make_probe(FakeResponse(body=body))
        self.assertEqual(probe.inspect_container(container_id)["Id"], container_id)
        self.assertEqual(connection.request_args[0], "GET")
        self.assertTrue(connection.request_args[1].endswith("/containers/" + container_id + "/json"))
        self.assertTrue(connection.closed)
        probe, connection = self.make_probe(FakeResponse())
        with self.assertRaises(DockerEngineProbeError):
            probe.inspect_container("short-id")
        self.assertIsNone(connection.request_args)

    def test_docker_endpoint_exposes_exact_unix_socket(self):
        probe, _ = self.make_probe(FakeResponse())
        self.assertEqual(probe.docker_endpoint, "unix:///run/user/1000/docker.sock")

    def test_inspect_container_if_present_returns_none_only_for_404(self):
        container_id = "a" * 64
        probe, connection = self.make_probe(FakeResponse(status=404, body=b""))
        self.assertIsNone(probe.inspect_container_if_present(container_id))
        self.assertEqual(connection.request_args[0], "GET")
        self.assertTrue(connection.closed)

        probe, _ = self.make_probe(FakeResponse(status=500, body=b""))
        with self.assertRaises(DockerEngineProbeError):
            probe.inspect_container_if_present(container_id)

    def test_container_inventory_limit_validation(self):
        probe, connection = self.make_probe(FakeResponse(body=b'[]'))
        self.assertEqual(probe.list_containers(limit=101), ())
        self.assertIn("limit=101", connection.request_args[1])
        for limit in (0, 102, True, 1.5):
            with self.subTest(limit=limit), self.assertRaises(ValueError):
                probe.list_containers(limit=limit)
        self.assertIsNotNone(connection.request_args)

    def test_rejects_redirect_and_other_non_200_status(self):
        probe, connection = self.make_probe(FakeResponse(status=301, body=b""))
        with self.assertRaises(DockerEngineProbeError):
            probe.daemon_info()
        self.assertTrue(connection.closed)

    def test_rejects_invalid_json_and_non_object_json(self):
        for body in (b"not-json", b"[]"):
            probe, _ = self.make_probe(FakeResponse(body=body))
            with self.subTest(body=body), self.assertRaises(DockerEngineProbeError):
                probe.daemon_info()

    def test_rejects_oversized_response(self):
        probe, _ = self.make_probe(FakeResponse(body=b"x" * (1024 * 1024 + 1)))
        with self.assertRaises(DockerEngineProbeError):
            probe.daemon_info()

    def test_rejects_invalid_socket_api_version_and_timeout(self):
        for kwargs in (
            {"socket_path": "relative.sock"},
            {"socket_path": "/run/docker.sock", "api_version": "latest"},
            {"socket_path": "/run/docker.sock", "timeout": 0},
            {"socket_path": "/run/docker.sock", "timeout": 11},
        ):
            with self.subTest(kwargs=kwargs), self.assertRaises(ValueError):
                DockerEngineAPIProbe(**kwargs)

    def test_empty_image_reference_is_rejected(self):
        probe, connection = self.make_probe(FakeResponse())
        with self.assertRaises(DockerEngineProbeError):
            probe.inspect_image("")
        self.assertIsNone(connection.request_args)
        self.assertFalse(connection.closed)


class UnixHTTPConnectionSecurityTests(unittest.TestCase):
    def test_connect_checks_real_socket_and_peer_uid(self):
        with tempfile.TemporaryDirectory() as directory:
            path = os.path.join(directory, "docker.sock")
            server = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            server.bind(path)
            server.listen(1)
            connection = _UnixHTTPConnection(path, 1.0)
            try:
                connection.connect()
                self.assertIsNotNone(connection.sock)
                accepted, _ = server.accept()
                accepted.close()
            finally:
                connection.close()
                server.close()

    def test_connect_rejects_socket_identity_change_during_connect(self):
        with tempfile.TemporaryDirectory() as directory:
            path = os.path.join(directory, "docker.sock")
            server = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            server.bind(path)
            server.listen(1)
            connection = _UnixHTTPConnection(path, 1.0)
            identities = [(1, 2, os.getuid(), os.getgid(), 0o600),
                          (1, 3, os.getuid(), os.getgid(), 0o600)]
            try:
                with patch(
                    "orchestrator.docker_engine_probe.validate_docker_socket_path",
                    side_effect=identities,
                ), self.assertRaises(DockerEngineProbeError):
                    connection.connect()
            finally:
                connection.close()
                server.close()


if __name__ == "__main__":
    unittest.main()
