"""Human-acceptance gate between workflow completion and queue completion.

A worker cannot mark a task complete merely because its model run ended. The
workflow must have passed every explicit human and quality gate first.
"""
from __future__ import annotations

from .agents import Phase, WorkflowState
from .task_queue import QueueError, QueuedTask, SQLiteTaskQueue


class AcceptanceError(ValueError):
    """Raised when a task has not satisfied the complete acceptance contract."""


def complete_accepted_task(
    queue: SQLiteTaskQueue,
    task_id: str,
    worker_id: str,
    workflow: WorkflowState,
) -> QueuedTask:
    """Complete a claimed queue item only after final human acceptance."""
    if not isinstance(queue, SQLiteTaskQueue):
        raise TypeError("queue must be an SQLiteTaskQueue.")
    if not isinstance(workflow, WorkflowState):
        raise TypeError("workflow must be a WorkflowState.")
    expected_history = (
        Phase.INTAKE.value,
        Phase.PLANNING.value,
        Phase.SPECIALIST_WORK.value,
        Phase.QA.value,
        Phase.INDEPENDENT_REVIEW.value,
        Phase.HUMAN_ACCEPTANCE.value,
        Phase.COMPLETE.value,
    )
    required = (
        workflow.phase is Phase.COMPLETE,
        workflow.history == expected_history,
        workflow.human_plan_approved,
        workflow.human_implementation_approved,
        workflow.qa_passed,
        workflow.independent_review_passed,
        workflow.human_final_accepted,
    )
    if not all(required):
        raise AcceptanceError(
            "Queue completion requires COMPLETE phase, plan approval, "
            "implementation approval, passing QA, passing independent review, "
            "and final human acceptance."
        )
    try:
        return queue.complete(task_id, worker_id)
    except QueueError:
        raise
