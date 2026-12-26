import unittest

from orchestrator.issue_intake import IssueIntakeError, parse_issue_body


ACK = "I understand that submitting this issue does not execute code, connect to private repositories, or authorize automatic merges."


def issue_body(*, ack=True, task="Add a safe feature", paths="orchestrator/feature.py\ntests/test_feature.py"):
    check = "x" if ack else " "
    return f"""### Project label
AI Developer

### Task
{task}

### Allowed paths
{paths}

### Safety acknowledgement
- [{check}] {ACK}
"""


class IssueIntakeTests(unittest.TestCase):
    def test_parses_valid_issue_form(self):
        spec = parse_issue_body(issue_body())
        self.assertEqual(spec.project, "AI Developer")
        self.assertEqual(spec.task, "Add a safe feature")
        self.assertEqual(spec.allowed_paths, ("orchestrator/feature.py", "tests/test_feature.py"))

    def test_rejects_missing_acknowledgement(self):
        with self.assertRaises(IssueIntakeError):
            parse_issue_body(issue_body(ack=False))

    def test_rejects_path_traversal(self):
        with self.assertRaises(IssueIntakeError):
            parse_issue_body(issue_body(paths="../private/file.py"))

    def test_rejects_missing_or_duplicate_sections(self):
        body = issue_body().replace("### Task", "### Project label\nDuplicate\n\n### Task")
        with self.assertRaises(IssueIntakeError):
            parse_issue_body(body)
        with self.assertRaises(IssueIntakeError):
            parse_issue_body("### Project label\nAI Developer")

    def test_rejects_unknown_section_and_oversized_body(self):
        with self.assertRaises(IssueIntakeError):
            parse_issue_body(issue_body() + "\n### Extra\nignored")
        with self.assertRaises(IssueIntakeError):
            parse_issue_body("x" * 12_001)

    def test_rejects_empty_allowed_paths(self):
        with self.assertRaises(IssueIntakeError):
            parse_issue_body(issue_body(paths=""))


if __name__ == "__main__":
    unittest.main()
