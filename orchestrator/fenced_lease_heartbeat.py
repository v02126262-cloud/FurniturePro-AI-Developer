"""Backend-neutral heartbeat for an exact generation-bearing queue claim."""
from __future__ import annotations

import threading
from typing import Any

from .task_queue import LeaseClaim, QueueError, SQLiteTaskQueue


class FencedLeaseHeartbeat:
    """Renew one exact claim independently while provider work is running.

    SQLite uses a dedicated connection owned by the heartbeat thread. Stateless
    server adapters (such as PostgreSQLTaskQueue) are reused; their operations
    open and close a fresh DB-API connection per call.
    """

    def __init__(
        self, queue: Any, claim: LeaseClaim, *, lease_seconds: int = 900,
        interval_seconds: float | None = None,
    ) -> None:
        if not isinstance(claim, LeaseClaim):
            raise QueueError("A generation-bearing LeaseClaim is required.")
        if not isinstance(lease_seconds, int) or isinstance(lease_seconds, bool) or not 30 <= lease_seconds <= 86_400:
            raise QueueError("lease_seconds must be between 30 and 86400.")
        interval = interval_seconds if interval_seconds is not None else lease_seconds / 3
        if not isinstance(interval, (int, float)) or isinstance(interval, bool) or interval <= 0 or interval >= lease_seconds:
            raise QueueError("heartbeat interval must be positive and shorter than the lease.")
        if not callable(getattr(queue, "renew_claim", None)):
            raise QueueError("Queue must implement renew_claim().")
        self.queue = queue
        self.claim = claim
        self.lease_seconds = lease_seconds
        self.interval_seconds = float(interval)
        self._stop = threading.Event()
        self._ready = threading.Event()
        self._lost = threading.Event()
        self._error: Exception | None = None
        self._thread: threading.Thread | None = None
        self._claim_lock = threading.Lock()

    def start(self) -> "FencedLeaseHeartbeat":
        if self._thread is not None:
            raise QueueError("Lease heartbeat has already been started.")
        self._thread = threading.Thread(
            target=self._run, name="fenced-lease-heartbeat", daemon=True,
        )
        self._thread.start()
        if not self._ready.wait(timeout=5.0):
            self._stop.set()
            self._lost.set()
            self._error = QueueError("Lease heartbeat did not initialize in time.")
            self._thread.join(timeout=5.0)
        self.require_live()
        return self

    def _run(self) -> None:
        owned_queue = None
        queue = self.queue
        try:
            if isinstance(queue, SQLiteTaskQueue):
                owned_queue = SQLiteTaskQueue(queue.db_path)
                queue = owned_queue
            self._ready.set()
            while not self._stop.wait(self.interval_seconds):
                with self._claim_lock:
                    current = self.claim
                renewed = queue.renew_claim(
                    current, lease_seconds=self.lease_seconds,
                )
                if (renewed.task_id != current.task_id
                        or renewed.worker_id != current.worker_id
                        or renewed.lease_generation != current.lease_generation):
                    raise QueueError("Heartbeat renewal changed the claim identity.")
                with self._claim_lock:
                    self.claim = renewed
        except Exception as exc:
            self._error = exc
            self._lost.set()
            self._ready.set()
        finally:
            if owned_queue is not None:
                try:
                    owned_queue.close()
                except Exception as close_error:
                    # A heartbeat thread that cannot release its DB connection
                    # is no longer trustworthy. Surface the failure as lease
                    # loss rather than silently leaving the caller optimistic.
                    if self._error is None:
                        self._error = close_error
                    elif hasattr(self._error, "add_note"):
                        self._error.add_note(
                            "Heartbeat SQLite connection close also failed: "
                            f"{type(close_error).__name__}"
                        )
                    self._lost.set()

    @property
    def current_claim(self) -> LeaseClaim:
        """Return the most recently renewed claim under the heartbeat lock."""
        with self._claim_lock:
            return self.claim

    @property
    def cancel_event(self) -> threading.Event:
        """Signal cooperative provider cancellation when this lease is lost."""
        return self._lost

    def require_live(self) -> None:
        if self._lost.is_set():
            raise QueueError(
                "The fenced lease heartbeat failed; this worker must stop."
            ) from self._error

    def stop(self) -> None:
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=max(5.0, self.interval_seconds + 1.0))
            if self._thread.is_alive():
                self._lost.set()
                self._error = QueueError("Lease heartbeat thread did not stop cleanly.")
        self.require_live()

    def __enter__(self) -> "FencedLeaseHeartbeat":
        return self.start()

    def __exit__(self, exc_type, exc, traceback) -> None:
        if exc is None:
            self.stop()
            return
        try:
            self.stop()
        except Exception as stop_error:
            # Preserve the provider/work exception as the primary failure while
            # retaining heartbeat failure context for diagnosis.
            if hasattr(exc, "add_note"):
                exc.add_note(
                    "Lease heartbeat also failed while unwinding: "
                    f"{type(stop_error).__name__}: {stop_error}"
                )
