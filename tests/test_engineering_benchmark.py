import json
import unittest

from orchestrator.engineering_benchmark import (
    BENCHMARK_TASKS, BENCHMARK_VERSION, suite_to_json, validate_benchmark_suite,
)


class EngineeringBenchmarkTests(unittest.TestCase):
    def test_suite_has_unique_versioned_tasks_and_valid_rubrics(self):
        validate_benchmark_suite()
        self.assertEqual(len(BENCHMARK_TASKS), 6)
        self.assertEqual(len({task.task_id for task in BENCHMARK_TASKS}), 6)
        for task in BENCHMARK_TASKS:
            self.assertEqual(sum(item.weight for item in task.rubric), 100)
            self.assertEqual(len(task.task_digest), 64)
            self.assertTrue(task.prompt)

    def test_suite_json_is_deterministic_and_contains_no_executable_payload(self):
        first = suite_to_json()
        self.assertEqual(first, suite_to_json())
        payload = json.loads(first)
        self.assertEqual(payload["version"], BENCHMARK_VERSION)
        self.assertEqual(len(payload["tasks"]), 6)
        self.assertNotIn("command", first)
        self.assertNotIn("shell", first)

    def test_tasks_cover_core_furniture_engineering_domains(self):
        categories = {task.category for task in BENCHMARK_TASKS}
        self.assertTrue({
            "dimensional_reasoning", "cutlist_logic", "optimization",
            "database_reliability", "sync_architecture", "security_review",
        }.issubset(categories))

    def test_every_task_is_ready_for_same_input_model_comparison(self):
        from orchestrator.model_comparison import digest_benchmark_task
        for task in BENCHMARK_TASKS:
            self.assertEqual(task.task_digest, digest_benchmark_task(task.prompt))


if __name__ == "__main__":
    unittest.main()
