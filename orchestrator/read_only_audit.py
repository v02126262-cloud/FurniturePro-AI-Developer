"""Bounded, offline preprocessing for future read-only repository audits.

This module accepts file records supplied by a trusted reader. It performs no
network access, Git operations, model calls, or filesystem writes.
"""
from __future__ import annotations

from dataclasses import dataclass
import re
from typing import Iterable

MAX_FILES = 80
MAX_FILE_BYTES = 128 * 1024
MAX_TOTAL_BYTES = 2 * 1024 * 1024
ALLOWED_SUFFIXES = {
    ".kt", ".kts", ".sq", ".sqm", ".xml", ".toml", ".yml", ".yaml",
    ".md", ".properties", ".json", ".txt",
}
DENIED_NAMES = {
    "local.properties", "gradle.properties", ".env", ".npmrc",
    "credentials", "secrets",
}
DENIED_PARTS = {
    ".git", ".gradle", "build", ".idea", ".kotlin", "keystore",
    "signing", "credentials", "secrets",
}
SECRET_PATTERNS = (
    re.compile(r"(?i)(api[_-]?key|access[_-]?token|password|passwd|secret)(\s*[:=]\s*)([^\s,;]+)"),
    re.compile(r"\bgh[pousr]_[A-Za-z0-9]{20,}\b"),
    re.compile(r"\bgithub_pat_[A-Za-z0-9_]{20,}\b"),
    re.compile(r"\bAKIA[0-9A-Z]{16}\b"),
    re.compile(r"-----BEGIN (?:RSA |EC |OPENSSH )?PRIVATE KEY-----[\\s\\S]*?-----END (?:RSA |EC |OPENSSH )?PRIVATE KEY-----"),
)


class AuditInputError(ValueError):
    """Raised when an input file is outside the read-only audit policy."""


@dataclass(frozen=True)
class AuditFile:
    path: str
    content: str


@dataclass(frozen=True)
class PreparedFile:
    path: str
    content: str
    original_bytes: int
    redactions: int


def _validate_path(path: str) -> str:
    if not isinstance(path, str) or not path or "\x00" in path:
        raise AuditInputError("Invalid repository path.")
    normalized = path.replace("\\", "/")
    parts = normalized.split("/")
    if normalized.startswith("/") or any(p in {"", ".", ".."} for p in parts):
        raise AuditInputError("Absolute and traversal paths are forbidden.")
    lowered = [p.lower() for p in parts]
    if any(p in DENIED_PARTS for p in lowered):
        raise AuditInputError("Path belongs to a denied directory.")
    name = lowered[-1]
    if name in DENIED_NAMES or name.endswith((".jks", ".keystore", ".p12", ".pfx", ".db", ".sqlite")):
        raise AuditInputError("Sensitive or binary file is denied.")
    suffix = "." + name.rsplit(".", 1)[-1] if "." in name else ""
    if suffix not in ALLOWED_SUFFIXES:
        raise AuditInputError("File extension is not on the text audit allowlist.")
    return normalized


def redact_secrets(text: str) -> tuple[str, int]:
    """Redact common credential-shaped values; this is defense-in-depth, not DLP."""
    count = 0
    result = text
    for pattern in SECRET_PATTERNS:
        result, n = pattern.subn(lambda m: (m.group(1) + m.group(2) + "[REDACTED]") if m.lastindex and m.lastindex >= 3 else "[REDACTED]", result)
        count += n
    return result, count


def prepare_files(files: Iterable[AuditFile]) -> tuple[PreparedFile, ...]:
    records = list(files)
    if len(records) > MAX_FILES:
        raise AuditInputError("Too many files in one audit batch.")
    seen: set[str] = set()
    prepared: list[PreparedFile] = []
    total = 0

    for record in records:
        if not isinstance(record, AuditFile):
            raise AuditInputError("Each item must be an AuditFile.")
        path = _validate_path(record.path)
        if path in seen:
            raise AuditInputError("Duplicate file paths are not accepted.")
        seen.add(path)
        if not isinstance(record.content, str):
            raise AuditInputError("Only decoded text files are accepted.")
        encoded = record.content.encode("utf-8")
        size = len(encoded)
        if size > MAX_FILE_BYTES:
            raise AuditInputError("A file exceeds the per-file byte limit.")
        total += size
        if total > MAX_TOTAL_BYTES:
            raise AuditInputError("Audit batch exceeds the total byte limit.")
        cleaned, count = redact_secrets(record.content)
        prepared.append(PreparedFile(path, cleaned, size, count))

    return tuple(prepared)
