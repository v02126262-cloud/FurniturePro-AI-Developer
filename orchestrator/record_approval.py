"""Record an explicit human approval decision for a queued task.

Example:
  python -m orchestrator.record_approval --queue-database ./queue.sqlite \
      --approval-database ./approvals.sqlite --task-id gh-42 \
      --stage intake --actor-id local-reviewer --decision approve

This CLI records a decision; actor authentication must be provided by the trusted
local environment. It does not execute tasks or call a model.
"""
from __future__ import annotations

import argparse
import json
import sys

from .approvals import ApprovalError, ApprovalStage, SQLiteApprovalLedger, scope_fingerprint
from .task_queue import QueueError, SQLiteTaskQueue


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Record an append-only, task-scope-bound human approval decision."
    )
    parser.add_argument("--queue-database", required=True, help="Explicit SQLite task-queue path.")
    parser.add_argument("--approval-database", required=True, help="Explicit SQLite approval-ledger path.")
    parser.add_argument("--task-id", required=True)
    parser.add_argument("--stage", required=True, choices=[item.value for item in ApprovalStage])
    parser.add_argument("--actor-id", required=True, help="Trusted local reviewer identity.")
    parser.add_argument("--decision", required=True, choices=("approve", "reject"))
    return parser


def record_approval(
    queue_database: str,
    approval_database: str,
    task_id: str,
    stage: str,
    actor_id: str,
    decision: str,
) -> dict[str, object]:
    try:
        approval_stage = ApprovalStage(stage)
    except ValueError as exc:
        raise ApprovalError("Unknown approval stage.") from exc
    if decision not in ("approve", "reject"):
        raise ApprovalError("Decision must be approve or reject.")

    with SQLiteTaskQueue(queue_database) as queue:
        queued = queue.get(task_id)
        if queued is None:
            raise ApprovalError("Task does not exist in the explicit queue database.")
        digest = scope_fingerprint(queued.spec)
        with SQLiteApprovalLedger(approval_database) as ledger:
            record = ledger.record_decision(
                task_id, approval_stage, actor_id, digest, decision == "approve"
            )
    return {
        "task_id": record.task_id,
        "stage": record.stage.value,
        "actor_id": record.actor_id,
        "decision": "approved" if record.approved else "rejected",
        "scope_digest": record.scope_digest,
        "approval_id": record.approval_id,
        "execution_started": False,
    }


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        result = record_approval(
            args.queue_database, args.approval_database, args.task_id,
            args.stage, args.actor_id, args.decision,
        )
    except (ApprovalError, QueueError, OSError, ValueError) as exc:
        print(f"Approval recording failed: {type(exc).__name__}: {exc}", file=sys.stderr)
        return 2
    print(json.dumps(result, ensure_ascii=False, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
