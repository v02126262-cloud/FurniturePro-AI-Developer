from __future__ import annotations

import unittest
from types import SimpleNamespace

from orchestrator.providers import GenerationRequest


class LeaseContextTests(unittest.TestCase):
    class LeaseContext:
        def __init__(self, claim):
            self.current_claim = claim
            self.checked = False

        def require_live(self):
            self.checked = True

    @staticmethod
    def claim(task_id="task-1", worker_id="worker-1", generation=7):
        return SimpleNamespace(
            task_id=task_id, worker_id=worker_id, lease_generation=generation,
        )

    def test_accepts_matching_live_lease_context(self):
        claim = self.claim()
        context = self.LeaseContext(claim)
        request = GenerationRequest(
            "engineer", "bounded prompt", task_id="task-1",
            phase="implementation", lease_claim=claim, lease_context=context,
        )
        self.assertIs(request.lease_context, context)
        self.assertIs(request.lease_context.current_claim, claim)

    def test_rejects_lease_context_for_another_task(self):
        context = self.LeaseContext(self.claim(task_id="other-task"))
        with self.assertRaisesRegex(ValueError, "exact task_id"):
            GenerationRequest(
                "engineer", "bounded prompt", task_id="task-1",
                phase="implementation", lease_context=context,
            )

    def test_rejects_lease_context_with_different_generation(self):
        original = self.claim(generation=7)
        context = self.LeaseContext(self.claim(generation=8))
        with self.assertRaisesRegex(ValueError, "exact lease_claim generation"):
            GenerationRequest(
                "engineer", "bounded prompt", task_id="task-1",
                phase="implementation", lease_claim=original,
                lease_context=context,
            )

    def test_requires_live_check_interface(self):
        context = SimpleNamespace(current_claim=self.claim())
        with self.assertRaisesRegex(ValueError, "require_live"):
            GenerationRequest(
                "engineer", "bounded prompt", task_id="task-1",
                phase="implementation", lease_context=context,
            )

    def test_legacy_request_without_lease_context_remains_valid(self):
        request = GenerationRequest(
            "engineer", "bounded prompt", task_id="task-1",
            phase="implementation",
        )
        self.assertIsNone(request.lease_context)


if __name__ == "__main__":
    unittest.main()
