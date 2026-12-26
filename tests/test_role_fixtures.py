import json
import unittest
from pathlib import Path

from orchestrator.agents import ROLE_CATALOG, Role, validate_outputs


FIXTURE_PATH = Path(__file__).parent / "fixtures" / "role_output_contracts.json"


class RoleOutputFixtureTests(unittest.TestCase):
    def test_fixture_covers_every_role_and_exact_required_output_contract(self):
        fixtures = json.loads(FIXTURE_PATH.read_text(encoding="utf-8"))
        expected_roles = {role.value for role in Role}
        self.assertEqual(set(fixtures), expected_roles)
        for catalog in ROLE_CATALOG:
            with self.subTest(role=catalog.role.value):
                outputs = fixtures[catalog.role.value]
                self.assertEqual(set(outputs), set(catalog.required_outputs))
                self.assertEqual(
                    validate_outputs(catalog.role, outputs.keys()),
                    catalog.required_outputs,
                )
                self.assertTrue(all(
                    isinstance(value, str) and value.strip()
                    for value in outputs.values()
                ))

    def test_fixture_does_not_claim_tests_were_executed(self):
        fixtures = json.loads(FIXTURE_PATH.read_text(encoding="utf-8"))
        qa_evidence = fixtures[Role.QA_ENGINEER.value]["test_evidence"]
        self.assertIn("NOT RUN", qa_evidence)


if __name__ == "__main__":
    unittest.main()
