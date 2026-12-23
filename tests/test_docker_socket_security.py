import os
import socket
import stat
import tempfile
import unittest
from unittest import mock

from orchestrator.docker_socket_security import (
    DockerSocketSecurityError,
    validate_docker_socket_path,
    verify_unix_socket_peer,
)


@unittest.skipUnless(hasattr(socket, "SO_PEERCRED"), "Linux Unix peer credentials required")
class DockerSocketSecurityTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.path = os.path.join(self.temp.name, "docker.sock")
        self.listener = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.listener.bind(self.path)
        self.listener.listen(1)

    def tearDown(self):
        self.listener.close()
        self.temp.cleanup()

    def test_validates_socket_type_owner_and_returns_identity(self):
        identity = validate_docker_socket_path(self.path)
        self.assertEqual(identity[2], os.getuid())
        self.assertEqual(identity[0:2], (
            os.lstat(self.path).st_dev,
            os.lstat(self.path).st_ino,
        ))

    def test_accepts_group_writable_socket_inside_private_runtime_directory(self):
        os.chmod(self.path, 0o660)
        identity = validate_docker_socket_path(self.path)
        self.assertEqual(identity[4], 0o660)

    def test_rejects_group_writable_socket_when_parent_is_not_private(self):
        os.chmod(self.path, 0o660)
        os.chmod(self.temp.name, 0o750)
        try:
            socket_gid = os.lstat(self.path).st_gid
            # Even a GID present in the process's groups may contain other,
            # untrusted users. Group membership is not a private trust boundary.
            with mock.patch("orchestrator.docker_socket_security.os.getgroups", return_value=[socket_gid]), \
                 mock.patch("orchestrator.docker_socket_security.os.getgid", return_value=socket_gid):
                with self.assertRaisesRegex(DockerSocketSecurityError, "private parent"):
                    validate_docker_socket_path(self.path)
        finally:
            os.chmod(self.temp.name, 0o700)

    def test_rejects_symlink_socket_path(self):
        link = os.path.join(self.temp.name, "linked.sock")
        os.symlink(self.path, link)
        with self.assertRaises(DockerSocketSecurityError):
            validate_docker_socket_path(link)

    def test_rejects_nul_and_parent_traversal_paths(self):
        for invalid in (self.path + "\x00suffix", self.temp.name + "/../docker.sock"):
            with self.subTest(path=invalid), self.assertRaises(DockerSocketSecurityError):
                validate_docker_socket_path(invalid)

    def test_rejects_regular_file_instead_of_socket(self):
        regular = os.path.join(self.temp.name, "regular")
        with open(regular, "w", encoding="utf-8") as handle:
            handle.write("not a socket")
        with self.assertRaises(DockerSocketSecurityError):
            validate_docker_socket_path(regular)

    def test_peer_credentials_match_current_rootless_user(self):
        client = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        try:
            client.connect(self.path)
            accepted, _ = self.listener.accept()
            try:
                verify_unix_socket_peer(client, expected_uid=os.getuid())
            finally:
                accepted.close()
        finally:
            client.close()

    def test_peer_credentials_reject_different_expected_uid(self):
        client = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        try:
            client.connect(self.path)
            accepted, _ = self.listener.accept()
            try:
                with self.assertRaises(DockerSocketSecurityError):
                    verify_unix_socket_peer(client, expected_uid=os.getuid() + 1)
            finally:
                accepted.close()
        finally:
            client.close()


if __name__ == "__main__":
    unittest.main()
