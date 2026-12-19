import contextlib
import io
import json
import tempfile
import unittest
from pathlib import Path

from orchestrator.provider_usage import SQLiteProviderUsageLedger
from orchestrator.reconcile_provider_request import main


class ProviderRequestReconciliationCliTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.path = Path(self.temp.name) / "provider.sqlite"

    def tearDown(self):
        self.temp.cleanup()

    def test_cli_records_operator_attestation_without_provider_call(self):
        with SQLiteProviderUsageLedger(self.path) as ledger:
            attempt_id = ledger.begin_request(
                provider_id="offline", model_id="fixture", role="QA_ENGINEER"
            )
            ledger.finish_request(attempt_id, "transport_error_unknown")
        output = io.StringIO()
        with contextlib.redirect_stdout(output):
            code = main([
                "--db", str(self.path), "--attempt-id", attempt_id,
                "--actor-id", "local-reviewer",
                "--resolution", "confirmed_not_received",
                "--evidence-ref", "provider-case-123",
            ])
        self.assertEqual(code, 0)
        record = json.loads(output.getvalue())
        self.assertEqual(record["attempt_id"], attempt_id)
        self.assertEqual(record["resolution"], "confirmed_not_received")
        with SQLiteProviderUsageLedger(self.path) as ledger:
            self.assertEqual(ledger.unresolved_requests(), ())

    def test_cli_rejects_unsafe_evidence_reference(self):
        with SQLiteProviderUsageLedger(self.path) as ledger:
            attempt_id = ledger.begin_request(
                provider_id="offline", model_id="fixture", role="QA_ENGINEER"
            )
        errors = io.StringIO()
        with contextlib.redirect_stderr(errors):
            code = main([
                "--db", str(self.path), "--attempt-id", attempt_id,
                "--actor-id", "local-reviewer",
                "--resolution", "indeterminate",
                "--evidence-ref", "https://provider.example/?token=secret",
            ])
        self.assertEqual(code, 2)
        self.assertIn("evidence_ref", errors.getvalue())
        with SQLiteProviderUsageLedger(self.path) as ledger:
            self.assertEqual(len(ledger.unresolved_requests()), 1)


if __name__ == "__main__":
    unittest.main()
