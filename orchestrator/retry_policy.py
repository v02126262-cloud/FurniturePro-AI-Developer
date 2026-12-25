"""Deterministic, bounded retry decisions; this module never schedules work."""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import hashlib
import math
import re

_TASK_ID = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")
_RETRYABLE = {"transient_provider", "rate_limited", "worker_lost", "timeout"}
_MANUAL = {"unknown", "validation", "security", "approval_rejected", "budget_exhausted"}


@dataclass(frozen=True)
class RetryPolicy:
    max_attempts: int = 5
    initial_delay_seconds: int = 15
    multiplier: float = 2.0
    max_delay_seconds: int = 900
    jitter_fraction: float = 0.2

    def __post_init__(self):
        if isinstance(self.max_attempts, bool) or not isinstance(self.max_attempts, int) or not 1 <= self.max_attempts <= 20:
            raise ValueError("max_attempts must be between 1 and 20")
        if isinstance(self.initial_delay_seconds, bool) or not isinstance(self.initial_delay_seconds, int) or not 1 <= self.initial_delay_seconds <= 3600:
            raise ValueError("initial_delay_seconds must be between 1 and 3600")
        if isinstance(self.max_delay_seconds, bool) or not isinstance(self.max_delay_seconds, int) or not self.initial_delay_seconds <= self.max_delay_seconds <= 86400:
            raise ValueError("max_delay_seconds must be between initial delay and 86400")
        if isinstance(self.multiplier, bool) or not isinstance(self.multiplier, (int, float)) or not math.isfinite(self.multiplier) or not 1 <= self.multiplier <= 5:
            raise ValueError("multiplier must be finite and between 1 and 5")
        if isinstance(self.jitter_fraction, bool) or not isinstance(self.jitter_fraction, (int, float)) or not math.isfinite(self.jitter_fraction) or not 0 <= self.jitter_fraction <= 0.5:
            raise ValueError("jitter_fraction must be between 0 and 0.5")


@dataclass(frozen=True)
class RetryDecision:
    action: str
    retryable: bool
    attempt: int
    delay_seconds: int | None
    next_attempt_at: str | None
    reason: str


def decide_retry(
    task_id: str, *, attempts: int, failure_class: str,
    now: datetime, policy: RetryPolicy | None = None,
    minimum_delay_seconds: int = 0,
) -> RetryDecision:
    """Return a stable retry recommendation for a known failure class."""
    if not isinstance(task_id, str) or not _TASK_ID.fullmatch(task_id):
        raise ValueError("task_id must be a safe 1-64 character identifier")
    if isinstance(attempts, bool) or not isinstance(attempts, int) or attempts < 0:
        raise ValueError("attempts must be a non-negative integer")
    if not isinstance(failure_class, str) or failure_class not in _RETRYABLE | _MANUAL:
        raise ValueError("failure_class is not in the explicit retry taxonomy")
    if not isinstance(now, datetime) or now.tzinfo is None:
        raise ValueError("now must be timezone-aware")
    if (not isinstance(minimum_delay_seconds, int) or isinstance(minimum_delay_seconds, bool)
            or not 0 <= minimum_delay_seconds <= 86400):
        raise ValueError("minimum_delay_seconds must be between 0 and 86400")
    policy = policy or RetryPolicy()
    if failure_class in _MANUAL:
        return RetryDecision("manual_review", False, attempts, None, None, failure_class)
    if attempts >= policy.max_attempts:
        return RetryDecision("exhausted", True, attempts, None, None, "attempt_limit_reached")
    if minimum_delay_seconds > policy.max_delay_seconds:
        return RetryDecision(
            "manual_review", False, attempts, None, None,
            "provider_retry_after_exceeds_policy_cap",
        )

    base = min(
        policy.max_delay_seconds,
        policy.initial_delay_seconds * (policy.multiplier ** max(0, attempts - 1)),
    )
    digest = hashlib.sha256(f"{task_id}:{attempts}:{failure_class}".encode("utf-8")).digest()
    unit = int.from_bytes(digest[:8], "big") / ((1 << 64) - 1)
    jitter = (unit * 2.0 - 1.0) * policy.jitter_fraction
    delay = max(
        minimum_delay_seconds,
        max(1, min(policy.max_delay_seconds, int(round(base * (1.0 + jitter))))),
    )
    next_at = now.astimezone(timezone.utc) + timedelta(seconds=delay)
    return RetryDecision(
        "retry_recommended", True, attempts, delay,
        next_at.isoformat(), failure_class,
    )
