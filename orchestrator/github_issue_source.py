"""Read-only GitHub Issues intake for the standalone AI Developer.

This adapter reads task issues from the configured repository only. It never claims, edits,
closes, assigns, comments on, or executes an issue.
"""
from __future__ import annotations

from dataclasses import dataclass
import json
import os
import re
from typing import Callable
from urllib.error import URLError
from urllib.request import Request, urlopen

from .issue_intake import IssueIntakeError, parse_issue_body
from .task_contract import TaskSpec

_REPOSITORY = re.compile(r"^[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+$")
_TASK_TITLE = re.compile(r"^AI task:\s*.+$", re.IGNORECASE)
_MAX_RESPONSE_BYTES = 1_000_000
_MAX_ISSUES = 50


class GitHubIssueSourceError(RuntimeError):
    """Raised when the read-only GitHub issue source cannot be read safely."""


@dataclass(frozen=True)
class IssueTask:
    issue_number: int
    title: str
    html_url: str
    task: TaskSpec


@dataclass(frozen=True)
class RejectedIssue:
    issue_number: int
    title: str
    reason: str


@dataclass(frozen=True)
class IssueBatch:
    accepted: tuple[IssueTask, ...]
    rejected: tuple[RejectedIssue, ...]


class GitHubIssueSource:
    """Fetch at most 50 open AI task issues using a read-only GitHub token."""

    def __init__(
        self,
        repository: str,
        *,
        token_env: str = "GITHUB_TOKEN",
        timeout: int = 15,
        opener: Callable = urlopen,
    ):
        if not isinstance(repository, str) or not _REPOSITORY.fullmatch(repository):
            raise GitHubIssueSourceError("Repository must be a plain owner/name identifier.")
        if not isinstance(token_env, str) or not re.fullmatch(r"[A-Z][A-Z0-9_]{0,63}", token_env):
            raise GitHubIssueSourceError("Invalid token environment variable name.")
        if not isinstance(timeout, int) or isinstance(timeout, bool) or not 1 <= timeout <= 60:
            raise GitHubIssueSourceError("Timeout must be between 1 and 60 seconds.")
        self.repository = repository
        self.token_env = token_env
        self.timeout = timeout
        self._opener = opener

    def fetch_open_tasks(self) -> IssueBatch:
        url = f"https://api.github.com/repos/{self.repository}/issues?state=open&per_page={_MAX_ISSUES}&sort=created&direction=asc"
        headers = {
            "Accept": "application/vnd.github+json",
            "X-GitHub-Api-Version": "2022-11-28",
            "User-Agent": "FurniturePro-AI-Developer",
        }
        token = os.environ.get(self.token_env)
        if token:
            headers["Authorization"] = f"Bearer {token}"
        request = Request(url, headers=headers, method="GET")
        try:
            with self._opener(request, timeout=self.timeout) as response:
                status = getattr(response, "status", 200)
                if status != 200:
                    raise GitHubIssueSourceError(f"GitHub Issues API returned HTTP {status}.")
                raw = response.read(_MAX_RESPONSE_BYTES + 1)
        except GitHubIssueSourceError:
            raise
        except (URLError, TimeoutError, OSError, ValueError) as exc:
            raise GitHubIssueSourceError(f"Could not read GitHub Issues: {type(exc).__name__}.") from exc

        if len(raw) > _MAX_RESPONSE_BYTES:
            raise GitHubIssueSourceError("GitHub Issues response exceeded the size limit.")
        try:
            payload = json.loads(raw.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise GitHubIssueSourceError("GitHub Issues response was not valid UTF-8 JSON.") from exc
        if not isinstance(payload, list) or len(payload) > _MAX_ISSUES:
            raise GitHubIssueSourceError("GitHub Issues response had an unexpected shape or size.")

        accepted: list[IssueTask] = []
        rejected: list[RejectedIssue] = []
        for item in payload:
            if not isinstance(item, dict) or "pull_request" in item:
                continue
            title = item.get("title")
            if not isinstance(title, str) or not _TASK_TITLE.fullmatch(title.strip()):
                continue
            number = item.get("number")
            if not isinstance(number, int) or isinstance(number, bool) or number < 1:
                rejected.append(RejectedIssue(0, title[:200], "Invalid issue number."))
                continue
            body = item.get("body")
            html_url = item.get("html_url")
            if not isinstance(html_url, str) or html_url != (
                f"https://github.com/{self.repository}/issues/{number}"
            ):
                rejected.append(RejectedIssue(number, title[:200], "Issue URL did not match the configured repository."))
                continue
            try:
                spec = parse_issue_body(body)
            except IssueIntakeError as exc:
                rejected.append(RejectedIssue(number, title[:200], str(exc)))
                continue
            accepted.append(IssueTask(number, title[:200], html_url, spec))
        return IssueBatch(tuple(accepted), tuple(rejected))
