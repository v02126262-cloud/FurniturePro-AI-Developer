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
from pathlib import Path

from .approvals import ApprovalError, ApprovalStage, SQLiteApprovalLedger, scope_fingerprint
from .sandbox import SandboxPolicyError, build_sandbox_plan
from .docker_sandbox import DockerSandboxError, build_docker_invocation, docker_sandbox_fingerprint
from .sandbox_workspace import WorkspaceValidationError, workspace_content_fingerprint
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
    parser.add_argument("--sandbox-plan-file", help="JSON file describing the exact command, Docker image, workspace and limits; required for sandbox_execution.")
    return parser


def record_approval(
    queue_database: str,
    approval_database: str,
    task_id: str,
    stage: str,
    actor_id: str,
    decision: str,
    sandbox_plan_data: dict[str, object] | None = None,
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
        if approval_stage == ApprovalStage.SANDBOX_EXECUTION:
            required_runtime_fields = {
                "argv", "write_paths", "timeout_seconds", "memory_mb",
                "image_digest", "workspace_root", "cpu_count", "pids_limit",
            }
            if not isinstance(sandbox_plan_data, dict) or set(sandbox_plan_data) != required_runtime_fields:
                raise ApprovalError(
                    "sandbox_execution approval requires the exact plan plus image_digest, workspace_root, cpu_count, and pids_limit."
                )
            argv = sandbox_plan_data["argv"]
            write_paths = sandbox_plan_data["write_paths"]
            if not isinstance(argv, list) or not isinstance(write_paths, list):
                raise ApprovalError("Sandbox plan argv and write_paths must be JSON arrays.")
            try:
                plan = build_sandbox_plan(
                    queued.spec, task_id, tuple(argv), tuple(write_paths),
                    timeout_seconds=sandbox_plan_data["timeout_seconds"],
                    memory_mb=sandbox_plan_data["memory_mb"],
                )
                invocation = build_docker_invocation(
                    queued.spec, plan, sandbox_plan_data["workspace_root"],
                    sandbox_plan_data["image_digest"],
                    cpu_count=sandbox_plan_data["cpu_count"],
                    pids_limit=sandbox_plan_data["pids_limit"],
                )
                content_digest = workspace_content_fingerprint(
                    queued.spec, plan, sandbox_plan_data["workspace_root"]
                )
                digest = docker_sandbox_fingerprint(
                    queued.spec, plan, invocation, content_digest
                )
            except (SandboxPolicyError, DockerSandboxError, WorkspaceValidationError, OSError, TypeError) as exc:
                raise ApprovalError(f"Sandbox runtime plan is not approvable: {exc}") from exc
        else:
            if sandbox_plan_data is not None:
                raise ApprovalError("A sandbox plan may only accompany sandbox_execution approval.")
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
        "approval_fingerprint_kind": "docker_runtime" if approval_stage == ApprovalStage.SANDBOX_EXECUTION else "task_scope",
    }


def _unique_json_object(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError(f"Duplicate JSON key: {key}")
        result[key] = value
    return result


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        plan_data = None
        if args.sandbox_plan_file:
            plan_path = Path(args.sandbox_plan_file)
            if plan_path.stat().st_size > 16_384:
                raise ApprovalError("Sandbox plan file exceeds 16 KiB.")
            plan_data = json.loads(
                plan_path.read_text(encoding="utf-8"),
                object_pairs_hook=_unique_json_object,
            )
        if args.stage == ApprovalStage.SANDBOX_EXECUTION.value and plan_data is None:
            raise ApprovalError("--sandbox-plan-file is required for sandbox_execution approval.")
        result = record_approval(
            args.queue_database, args.approval_database, args.task_id,
            args.stage, args.actor_id, args.decision, plan_data,
        )
    except (ApprovalError, QueueError, OSError, ValueError) as exc:
        print(f"Approval recording failed: {type(exc).__name__}: {exc}", file=sys.stderr)
        return 2
    print(json.dumps(result, ensure_ascii=False, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
