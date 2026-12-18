"""Static security regression tests for the manual read-only workflow."""
from pathlib import Path
import unittest


WORKFLOW = Path(__file__).parents[1] / ".github" / "workflows" / "private-readonly-check.yml"


class ReadOnlyWorkflowTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.source = WORKFLOW.read_text(encoding="utf-8")

    def test_manual_dispatch_only(self):
        self.assertIn("workflow_dispatch:", self.source)
        self.assertNotIn("pull_request_target:", self.source)
        self.assertNotIn("schedule:", self.source)

    def test_minimal_github_token_permissions(self):
        self.assertIn("permissions:\n  contents: read", self.source)
        self.assertNotIn("contents: write", self.source)
        self.assertNotIn("pull-requests: write", self.source)

    def test_fixed_repository_and_branch(self):
        self.assertIn("v02126262-cloud/FurniturePro", self.source)
        self.assertIn("feature/database-migrations", self.source)
        self.assertIn("refs/heads/main", self.source)

    def test_secret_is_not_written_or_echoed(self):
        self.assertIn("secrets.FURNITUREPRO_READ_TOKEN", self.source)
        self.assertNotIn("echo $GH_READ_TOKEN", self.source)
        self.assertNotIn("print(token)", self.source)
        self.assertNotIn("set -x", self.source)

    def test_only_read_api_requests_are_used(self):
        self.assertIn('method="GET"', self.source)
        self.assertNotIn("git push", self.source.lower())
        self.assertNotIn("git commit", self.source.lower())
        self.assertNotIn("POST ", self.source)
        self.assertNotIn("PATCH ", self.source)
        self.assertNotIn("DELETE ", self.source)

    def test_no_model_provider_or_source_checkout(self):
        self.assertNotIn("actions/checkout", self.source)
        self.assertNotIn("OPENAI_API_KEY", self.source)
        self.assertNotIn("GEMINI_API_KEY", self.source)
        self.assertNotIn("GROQ_API_KEY", self.source)


if __name__ == "__main__":
    unittest.main()
