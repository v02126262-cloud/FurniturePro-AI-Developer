"""Record operator reconciliation for an ambiguous provider attempt.

Only an explicit confirmed_not_received attestation may requeue a blocked task.
No provider request is issued by this command.
"""
from __future__ import annotations

import argparse
import json
import sys

from .provider_usage import SQLiteProviderUsageLedger
from .task_queue import QueueError, QueueStatus, SQLiteTaskQueue


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Reconcile an ambiguous provider request using provider-side evidence."
    )
    parser.add_argument("--provider-database", "--provider-db", "--db", dest="provider_database", required=True)
    parser.add_argument("--queue-database", dest="queue_database", help="Explicit queue database; defaults to the provider database for legacy single-file setups.")
    parser.add_argument("--attempt-id", required=True)
    parser.add_argument("--actor-id", required=True)
    parser.add_argument(
        "--resolution", required=True,
        choices=("confirmed_received", "confirmed_not_received", "indeterminate"),
    )
    parser.add_argument("--evidence-ref", required=True)
    return parser


def reconcile_provider_attempt(
    provider_database: str,
    queue_database: str,
    attempt_id: str,
    actor_id: str,
    resolution: str,
    evidence_ref: str,
) -> dict[str, object]:
    with SQLiteProviderUsageLedger(provider_database) as ledger:
        events = ledger.request_attempt(attempt_id)
        if not events or events[0]["event_type"] != "started":
            raise ValueError("Unknown or invalid provider attempt.")
        started = events[0]
        event_types = [event["event_type"] for event in events]
        if (
            len(events) > 2
            or any(value not in (
                "started", "response_received", "transport_error_unknown", "provider_rejected"
            ) for value in event_types)
            or (len(event_types) == 2 and event_types[1] == "started")
        ):
            raise ValueError("Provider attempt has an invalid event history.")
        if resolution == "confirmed_not_received" and any(
            value in ("response_received", "provider_rejected") for value in event_types
        ):
            raise ValueError("A confirmed provider outcome contradicts confirmed_not_received.")
        latest_attempt_id = None
        if isinstance(started["task_id"], str) and isinstance(started["phase"], str):
            related_events = ledger.list_request_events(
                task_id=started["task_id"], phase=started["phase"],
            )
            latest_started = next(
                (event for event in reversed(related_events)
                 if event["event_type"] == "started"),
                None,
            )
            latest_attempt_id = latest_started["attempt_id"] if latest_started else None
        existing = next(
            (item for item in ledger.list_reconciliations()
             if item["attempt_id"] == attempt_id),
            None,
        )
        if existing is not None:
            if (
                existing["actor_id"] != actor_id
                or existing["resolution"] != resolution
                or existing["evidence_ref"] != evidence_ref
            ):
                raise ValueError("Provider attempt already has a different reconciliation attestation.")
            record = existing
        else:
            record = ledger.reconcile_request(
                attempt_id, actor_id=actor_id,
                resolution=resolution, evidence_ref=evidence_ref,
            )

    task_id = started["task_id"]
    requeued = False
    task_status = "unscoped" if task_id is None else "not_checked"
    if resolution == "confirmed_not_received" and isinstance(task_id, str):
        requeue_reason = "Provider attempt " + attempt_id + " was manually reconciled as not received."
        blocked_reason = "Provider request outcome requires manual reconciliation; no duplicate request was sent."
        try:
            with SQLiteTaskQueue(queue_database) as queue:
                task = queue.get(task_id)
                if task is None:
                    task_status = "missing"
                else:
                    events = queue.events_for(task_id)
                    already_requeued = any(
                        event.event_type == "requeued"
                        and event.actor_id == actor_id
                        and event.reason == requeue_reason
                        for event in events
                    )
                    if already_requeued:
                        requeued = True
                        task_status = task.status.value
                    elif latest_attempt_id != attempt_id:
                        task_status = "superseded_attempt"
                    elif (
                        task.status == QueueStatus.BLOCKED
                        and events
                        and events[-1].event_type == "blocked"
                        and events[-1].reason == blocked_reason
                    ):
                        try:
                            queue.requeue(task_id, actor_id, reason=requeue_reason)
                            requeued = True
                            task_status = "pending"
                        except QueueError:
                            # A concurrent identical reconciliation may have won
                            # the queue transition after our initial read.
                            refreshed_task = queue.get(task_id)
                            refreshed_events = queue.events_for(task_id)
                            if any(
                                event.event_type == "requeued"
                                and event.actor_id == actor_id
                                and event.reason == requeue_reason
                                for event in refreshed_events
                            ):
                                requeued = True
                                task_status = refreshed_task.status.value
                            else:
                                raise
                    else:
                        task_status = task.status.value
        except QueueError as exc:
            task_status = "requeue_failed:" + type(exc).__name__

    return {
        "attempt_id": record["attempt_id"],
        "actor_id": record["actor_id"],
        "resolution": record["resolution"],
        "task_id": task_id,
        "task_status": task_status,
        "task_requeued": requeued,
        "provider_call_issued": False,
    }


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        result = reconcile_provider_attempt(
            args.provider_database, args.queue_database or args.provider_database,
            args.attempt_id, args.actor_id, args.resolution, args.evidence_ref,
        )
    except (ValueError, OSError, RuntimeError) as exc:
        print(
            "Provider reconciliation failed: " + type(exc).__name__ + ": " + str(exc),
            file=sys.stderr,
        )
        return 2
    print(json.dumps({"ok": True, **result}, ensure_ascii=False, sort_keys=True))
    return 0


if __name__ == "__main__":
    sys.exit(main())
