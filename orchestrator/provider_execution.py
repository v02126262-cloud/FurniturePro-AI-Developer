"""Cooperative deadline and cancellation contract for provider adapters.

This context never spawns a thread or pretends to kill a blocked call. A bounded
adapter must check it during connect/read/retry waits and configure its own
transport timeout from remaining_seconds().
"""
from __future__ import annotations

from dataclasses import dataclass
import threading
import time


class ProviderExecutionCancelled(TimeoutError):
    """The provider deadline elapsed or its caller requested cancellation."""


@dataclass(frozen=True)
class ProviderExecutionContext:
    deadline_monotonic: float | None
    cancel_event: object | None = None

    @classmethod
    def start(
        cls, timeout_seconds: float | None, cancel_event: object | None = None,
    ) -> "ProviderExecutionContext":
        if timeout_seconds is None:
            if cancel_event is None:
                raise ValueError("A deadline or cancellation event is required.")
            deadline = None
        else:
            if (isinstance(timeout_seconds, bool)
                    or not isinstance(timeout_seconds, (int, float))
                    or not 0 < timeout_seconds <= 86_400):
                raise ValueError("timeout_seconds must be between 0 and 86400 seconds.")
            deadline = time.monotonic() + float(timeout_seconds)
        if cancel_event is not None and not callable(getattr(cancel_event, "is_set", None)):
            raise ValueError("cancel_event must expose a callable is_set method.")
        return cls(deadline, cancel_event)

    def remaining_seconds(self) -> float:
        if self.deadline_monotonic is None:
            return float("inf")
        return max(0.0, self.deadline_monotonic - time.monotonic())

    def raise_if_cancelled(self) -> None:
        if self.cancel_event is not None and self.cancel_event.is_set():
            raise ProviderExecutionCancelled("Provider request was cancelled by its caller.")
        if self.remaining_seconds() <= 0:
            raise ProviderExecutionCancelled("Provider request exceeded its execution deadline.")

    def transport_timeout(self, *, connect_cap: float = 10.0) -> tuple[float, float]:
        """Return bounded (connect, read) timeouts for common HTTP clients."""
        if (isinstance(connect_cap, bool) or not isinstance(connect_cap, (int, float))
                or connect_cap <= 0):
            raise ValueError("connect_cap must be positive.")
        self.raise_if_cancelled()
        remaining = self.remaining_seconds()
        bounded_read = min(float(connect_cap), remaining)
        return min(float(connect_cap), remaining), bounded_read
