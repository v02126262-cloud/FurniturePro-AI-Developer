"""Deterministic worker capability matching; no queue or provider side effects."""
from __future__ import annotations
from dataclasses import dataclass
from typing import Iterable

class CapabilityError(ValueError):
    """Invalid capability profile or task requirement."""

MAX_CAPABILITIES = 64
MAX_LABEL_CHARS = 64

def _labels(values: Iterable[str], field: str) -> frozenset[str]:
    if isinstance(values, (str, bytes)):
        raise CapabilityError(f"{field} must be a collection of labels, not text.")
    try:
        items = tuple(values)
    except TypeError as exc:
        raise CapabilityError(f"{field} must be iterable.") from exc
    if len(items) > MAX_CAPABILITIES:
        raise CapabilityError(f"{field} exceeds {MAX_CAPABILITIES} labels.")
    result = set()
    for value in items:
        if (not isinstance(value, str) or not value or len(value) > MAX_LABEL_CHARS
                or value != value.strip()
                or any(not (ch.islower() or ch.isdigit() or ch in "-_.") for ch in value)):
            raise CapabilityError(f"{field} labels must be lowercase ASCII tokens.")
        result.add(value)
    return frozenset(result)

@dataclass(frozen=True)
class WorkerCapabilityProfile:
    worker_id: str
    capabilities: frozenset[str]
    roles: frozenset[str] = frozenset()
    priority: int = 0

    def __post_init__(self):
        if (not isinstance(self.worker_id, str) or not self.worker_id.strip()
                or len(self.worker_id) > 100
                or any(ord(ch) < 33 or ord(ch) > 126 for ch in self.worker_id)):
            raise CapabilityError("worker_id must be 1-100 printable non-space ASCII characters.")
        object.__setattr__(self, "capabilities", _labels(self.capabilities, "capabilities"))
        object.__setattr__(self, "roles", _labels(self.roles, "roles"))
        if (not isinstance(self.priority, int) or isinstance(self.priority, bool)
                or not -1000 <= self.priority <= 1000):
            raise CapabilityError("priority must be an integer between -1000 and 1000.")

@dataclass(frozen=True)
class WorkerMatch:
    worker_id: str
    priority: int
    matched_capabilities: tuple[str, ...]
    matched_roles: tuple[str, ...]

def rank_workers_for_task(profiles: Iterable[WorkerCapabilityProfile], *,
                          required_capabilities: Iterable[str] = (),
                          required_roles: Iterable[str] = ()) -> tuple[WorkerMatch, ...]:
    """Filter to full matches; rank by descending priority then worker ID."""
    capabilities = _labels(required_capabilities, "required_capabilities")
    roles = _labels(required_roles, "required_roles")
    if isinstance(profiles, (str, bytes)):
        raise CapabilityError("profiles must be a collection of worker profiles.")
    try:
        candidates = tuple(profiles)
    except TypeError as exc:
        raise CapabilityError("profiles must be iterable.") from exc
    seen, matches = set(), []
    for profile in candidates:
        if not isinstance(profile, WorkerCapabilityProfile):
            raise CapabilityError("Every profile must be a WorkerCapabilityProfile.")
        if profile.worker_id in seen:
            raise CapabilityError("Worker profile IDs must be unique.")
        seen.add(profile.worker_id)
        if capabilities.issubset(profile.capabilities) and roles.issubset(profile.roles):
            matches.append(WorkerMatch(profile.worker_id, profile.priority,
                                       tuple(sorted(capabilities)), tuple(sorted(roles))))
    matches.sort(key=lambda item: (-item.priority, item.worker_id))
    return tuple(matches)
