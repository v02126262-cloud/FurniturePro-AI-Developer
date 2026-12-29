import unittest

from orchestrator.provider_request_revision import compute_request_revision, is_request_revision


class ProviderRequestRevisionTests(unittest.TestCase):
    def fields(self):
        return {
            "execution_id": "execution-001",
            "task_id": "task-001",
            "phase": "intake",
            "role": "technical_lead",
            "provider_id": "openrouter",
            "model_id": "free-model",
            "prompt": "Review the schema ✓",
            "max_output_chars": 8000,
        }

    def test_same_semantic_request_has_stable_revision(self):
        fields = self.fields()
        first = compute_request_revision(**fields)
        second = compute_request_revision(**dict(reversed(list(fields.items()))))
        self.assertEqual(first, second)
        self.assertTrue(is_request_revision(first))

    def test_each_semantic_field_changes_revision(self):
        baseline = compute_request_revision(**self.fields())
        for name, value in self.fields().items():
            changed = self.fields()
            changed[name] = value + "-changed" if isinstance(value, str) else value + 1
            with self.subTest(field=name):
                self.assertNotEqual(baseline, compute_request_revision(**changed))

    def test_invalid_revision_inputs_fail_closed(self):
        fields = self.fields()
        fields["execution_id"] = ""
        with self.assertRaises(ValueError):
            compute_request_revision(**fields)
        self.assertFalse(is_request_revision("A" * 64))
        self.assertFalse(is_request_revision(None))


if __name__ == "__main__":
    unittest.main()
