import unittest

from src.agent_runner import DEFAULT_MODEL, MAX_TASK_CHARS, ROLES


class AgentRunnerTests(unittest.TestCase):
    def test_default_model_is_groq_gpt_oss_120b(self):
        self.assertEqual(DEFAULT_MODEL, "openai/gpt-oss-120b")

    def test_pipeline_has_three_separate_review_roles(self):
        self.assertEqual(
            [role["name"] for role in ROLES],
            ["technical_lead", "specialist_engineer", "independent_reviewer"],
        )

    def test_task_limit_is_bounded(self):
        self.assertEqual(MAX_TASK_CHARS, 12_000)


if __name__ == "__main__":
    unittest.main()
