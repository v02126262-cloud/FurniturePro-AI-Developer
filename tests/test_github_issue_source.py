import json
import os
import unittest
from unittest.mock import patch

from orchestrator.github_issue_source import (
    GitHubIssueSource, GitHubIssueSourceError,
)

ACK = "I understand that submitting this issue does not execute code, connect to private repositories, or authorize automatic merges."
BODY = f"""### Project label
AI Developer

### Task
Prepare a safe implementation plan

### Allowed paths
orchestrator/example.py
tests/test_example.py

### Safety acknowledgement
- [x] {ACK}
"""


class FakeResponse:
    status = 200

    def __init__(self, payload):
        self.payload = json.dumps(payload).encode("utf-8")

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False

    def read(self, size=-1):
        return self.payload[:size]


class GitHubIssueSourceTests(unittest.TestCase):
    def source(self, payload):
        captured = {}

        def opener(request, timeout):
            captured["url"] = request.full_url
            captured["headers"] = dict(request.header_items())
            captured["timeout"] = timeout
            return FakeResponse(payload)

        return GitHubIssueSource(
            "example/ai-developer", opener=opener
        ), captured

    def test_reads_only_valid_task_issues_and_skips_pull_requests(self):
        source, _ = self.source([
            {"number": 7, "title": "AI task: plan feature", "body": BODY,
             "html_url": "https://github.com/example/ai-developer/issues/7"},
            {"number": 8, "title": "AI task: invalid form", "body": "bad",
             "html_url": "https://github.com/example/ai-developer/issues/8"},
            {"number": 9, "title": "AI task: a PR", "pull_request": {},
             "body": BODY, "html_url": "https://github.com/example/ai-developer/pull/9"},
            {"number": 10, "title": "ordinary issue", "body": BODY,
             "html_url": "https://github.com/example/ai-developer/issues/10"},
        ])
        batch = source.fetch_open_tasks()
        self.assertEqual([item.issue_number for item in batch.accepted], [7])
        self.assertEqual(batch.accepted[0].task.project, "AI Developer")
        self.assertEqual([item.issue_number for item in batch.rejected], [8])

    def test_request_is_read_only_bounded_and_uses_optional_env_token(self):
        source, captured = self.source([])
        with patch.dict(os.environ, {"TEST_GITHUB_TOKEN": "test-secret"}):
            source = GitHubIssueSource(
                "example/ai-developer", token_env="TEST_GITHUB_TOKEN",
                opener=lambda request, timeout: (
                    captured.update(url=request.full_url, method=request.get_method(),
                                    headers=dict(request.header_items()), timeout=timeout)
                    or FakeResponse([])
                ),
            )
            source.fetch_open_tasks()
        self.assertEqual(captured["method"], "GET")
        self.assertIn("per_page=50", captured["url"])
        self.assertEqual(captured["timeout"], 15)
        self.assertEqual(captured["headers"]["Authorization"], "Bearer test-secret")

    def test_rejects_mismatched_issue_url(self):
        source, _ = self.source([{
            "number": 3, "title": "AI task: plan", "body": BODY,
            "html_url": "https://github.com/other/repo/issues/3",
        }])
        batch = source.fetch_open_tasks()
        self.assertEqual(len(batch.accepted), 0)
        self.assertIn("URL", batch.rejected[0].reason)

    def test_rejects_oversized_response(self):
        source = GitHubIssueSource(
            "example/ai-developer",
            opener=lambda request, timeout: FakeResponse([]),
        )
        source._opener = lambda request, timeout: type(
            "LargeResponse", (), {
                "status": 200, "__enter__": lambda self: self,
                "__exit__": lambda self, *args: False,
                "read": lambda self, size: b"x" * (size + 1),
            }
        )()
        with self.assertRaises(GitHubIssueSourceError):
            source.fetch_open_tasks()

    def test_rejects_bad_repository_and_token_env(self):
        with self.assertRaises(GitHubIssueSourceError):
            GitHubIssueSource("../private/repo")
        with self.assertRaises(GitHubIssueSourceError):
            GitHubIssueSource("owner/repo", token_env="token-name")

    def test_rejects_non_list_payload(self):
        source = GitHubIssueSource(
            "example/ai-developer",
            opener=lambda request, timeout: type(
                "BadResponse", (), {
                    "status": 200, "__enter__": lambda self: self,
                    "__exit__": lambda self, *args: False,
                    "read": lambda self, size: b'{"message":"bad"}',
                }
            )(),
        )
        with self.assertRaises(GitHubIssueSourceError):
            source.fetch_open_tasks()


if __name__ == "__main__":
    unittest.main()
