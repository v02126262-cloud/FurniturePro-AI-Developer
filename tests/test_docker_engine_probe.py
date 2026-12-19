import unittest

from orchestrator.docker_engine_probe import (
    DockerEngineAPIProbe,
    DockerEngineProbeError,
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

    def test_image_reference_is_encoded_as_one_path_segment(self):
        probe, connection = self.make_probe(FakeResponse(body=b'{"RepoDigests":[]}'))
        probe.inspect_image("registry.example/team/image@sha256:" + "a" * 64)
        self.assertIn("%2F", connection.request_args[1])
        self.assertIn("%40sha256%3A", connection.request_args[1])
        self.assertTrue(connection.request_args[1].endswith("/json"))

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


if __name__ == "__main__":
    unittest.main()
