import unittest
from orchestrator.worker_capabilities import CapabilityError, WorkerCapabilityProfile, rank_workers_for_task

class WorkerCapabilityTests(unittest.TestCase):
    def setUp(self):
        self.profiles = [
            WorkerCapabilityProfile("qa-low", frozenset({"python", "testing"}), frozenset({"qa"}), 1),
            WorkerCapabilityProfile("engineer", frozenset({"python", "kotlin"}), frozenset({"engineer"}), 5),
            WorkerCapabilityProfile("qa-high", frozenset({"python", "testing", "security"}), frozenset({"qa", "reviewer"}), 8),
        ]

    def test_requires_all_capabilities_and_roles(self):
        matches = rank_workers_for_task(self.profiles, required_capabilities={"python", "testing"}, required_roles={"qa"})
        self.assertEqual([x.worker_id for x in matches], ["qa-high", "qa-low"])
        self.assertEqual(matches[0].matched_capabilities, ("python", "testing"))

    def test_priority_ties_are_deterministic(self):
        profiles = [WorkerCapabilityProfile("z", frozenset({"python"}), priority=2),
                    WorkerCapabilityProfile("a", frozenset({"python"}), priority=2)]
        self.assertEqual([x.worker_id for x in rank_workers_for_task(profiles, required_capabilities={"python"})], ["a", "z"])

    def test_no_match_is_empty(self):
        self.assertEqual(rank_workers_for_task(self.profiles, required_capabilities={"rust"}), ())

    def test_duplicate_ids_rejected(self):
        profile = WorkerCapabilityProfile("same", frozenset({"python"}))
        with self.assertRaises(CapabilityError):
            rank_workers_for_task([profile, profile])

    def test_invalid_labels_and_priority_rejected(self):
        with self.assertRaises(CapabilityError):
            WorkerCapabilityProfile("worker", frozenset({"Python"}))
        with self.assertRaises(CapabilityError):
            WorkerCapabilityProfile("worker", frozenset(), priority=True)

    def test_empty_requirements_match_all_in_priority_order(self):
        matches = rank_workers_for_task(self.profiles)
        self.assertEqual([x.worker_id for x in matches], ["qa-high", "engineer", "qa-low"])

if __name__ == "__main__":
    unittest.main()
