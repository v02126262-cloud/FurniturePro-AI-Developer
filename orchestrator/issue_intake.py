"""Parse GitHub AI task issue-form bodies into validated task contracts.

This module only parses text. It does not call GitHub, claim issues, or execute work.
"""
from __future__ import annotations

import re

from .task_contract import TaskContractError, TaskSpec, parse_task


_REQUIRED_HEADINGS = (
    "Project label",
    "Task",
    "Allowed paths",
    "Safety acknowledgement",
)
_ACK_TEXT = "I understand that submitting this issue does not execute code, connect to private repositories, or authorize automatic merges."


class IssueIntakeError(ValueError):
    """Raised when an issue body is not a valid AI task intake submission."""


def parse_issue_body(body: str) -> TaskSpec:
    """Extract issue-form fields and validate them with the shared task contract."""
    if not isinstance(body, str) or not body.strip() or len(body) > 12_000:
        raise IssueIntakeError("Issue body must be non-empty text within 12000 characters.")

    matches = list(re.finditer(r"(?m)^###\s+(.+?)\s*$", body))
    if len(matches) != len(_REQUIRED_HEADINGS):
        raise IssueIntakeError("Issue body must contain exactly the four required form sections.")

    sections: dict[str, str] = {}
    for index, match in enumerate(matches):
        heading = match.group(1).strip()
        if heading not in _REQUIRED_HEADINGS or heading in sections:
            raise IssueIntakeError("Issue body contains an unknown or duplicate form section.")
        end = matches[index + 1].start() if index + 1 < len(matches) else len(body)
        sections[heading] = body[match.end():end].strip()

    if tuple(sections.keys()) != _REQUIRED_HEADINGS:
        raise IssueIntakeError("Issue form sections are missing or out of order.")

    acknowledgement = sections["Safety acknowledgement"]
    if not re.search(r"(?im)^\s*-\s*\[x\]\s*" + re.escape(_ACK_TEXT) + r"\s*$", acknowledgement):
        raise IssueIntakeError("The required safety acknowledgement is not checked.")

    paths = []
    for line in sections["Allowed paths"].splitlines():
        candidate = line.strip()
        if not candidate:
            continue
        if candidate.startswith("- "):
            candidate = candidate[2:].strip()
        paths.append(candidate)

    payload = {
        "project": sections["Project label"],
        "task": sections["Task"],
        "allowed_paths": paths,
    }
    try:
        return parse_task(payload)
    except TaskContractError as exc:
        raise IssueIntakeError(f"Issue task contract is invalid: {exc}") from exc
